"""Value-first tests for Trend Magic indicator, Tier 1 RuleSpec, MCP replay, and Tier 2 parity."""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import math
import sys
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from argon2 import PasswordHasher

from app.agent.context_service import (
    ChartContextService,
    _filter_outputs_at_cursor,
    _resample_source_bars_with_issues,
    assemble_custom_forming_bar,
)
from app.agent.sandbox import SandboxValidationError, validate_and_normalize_sandbox_output
from app.config import Settings
from app.engine.bar_aggregator import NormalizedTick
from app.engine.indicators import (
    CANONICAL_405M_WARMUP,
    TrendMagicDetectionRule,
    TrendMagicMtfTimeframeInput,
    TrendMagicPoint,
    TrendMagicState,
    compute_canonical_405m_gate_from_bars,
    compute_trend_magic_mtf_table,
    evaluate_rule_spec,
    normalize_canonical_405m_gate_input,
    step_trend_magic,
    trend_magic,
    validate_rule_spec,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    HolidaySpec,
    bucket_bounds,
    bucket_open_utc,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    latest_tradable_closed_bucket_end_utc,
    resolve_live_stream_timeframe,
)
from app.main import create_app
from app.storage.sqlite_store import RevisionConflictError

BASE_TS = 1735776000  # 2025-01-02T00:00:00Z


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


def _regime_bars() -> list[OHLCVBar]:
    """Synthetic 9-bar sequence covering warmup, bull/bear ratchets, and flips both ways."""
    specs = [
        (100.0, 103.0, 99.0, 100.0),   # 0: warmup
        (100.0, 105.0, 100.0, 102.0),  # 1: warmup
        (102.0, 107.0, 102.0, 104.0),  # 2: first valid (bull, cci=+100)
        (104.0, 106.0, 101.0, 105.0),  # 3: bull ratchet hold (up_t dips < prev_trend)
        (105.0, 108.0, 104.0, 107.0),  # 4: bull ratchet step up (up_t > prev_trend)
        (107.0, 107.0, 98.0, 99.0),    # 5: flip bull -> bear (down_t > prev_trend)
        (99.0, 109.0, 98.0, 99.0),     # 6: bear ratchet hold (down_t rises > prev_trend)
        (99.0, 101.0, 94.0, 95.0),     # 7: bear ratchet step down (down_t < prev_trend)
        (95.0, 103.0, 95.0, 102.0),    # 8: flip bear -> bull (up_t < prev_trend)
    ]
    return [
        _make_bar(BASE_TS + idx * 300, op, hi, lo, cl)
        for idx, (op, hi, lo, cl) in enumerate(specs)
    ]


def test_trend_magic_sma_close_hand_computed_ratchet_and_flip_parity() -> None:
    """Contract: trend_magic(..., reset_on_flip=True) matches SMA ATR, CCI, and jump flips.

    Defect caught: Wrong TR/ATR SMA or CCI scaling, missing ratchet clamp in same regime,
    or ignoring opt-in reset_on_flip=True jump-on-flip behavior.
    """
    bars = _regime_bars()
    pts = trend_magic(
        bars,
        cci_period=3,
        atr_period=3,
        atr_multiplier=1.0,
        use_typical_price=False,
        atr_smoothing="sma",
        reset_on_flip=True,
    )

    assert len(pts) == 7  # starts at max(3, 3) - 1 = index 2
    expected = [
        # (bar_idx, value, is_bull, cci, atr, up_t, down_t, flipped)
        (2, 292.0 / 3.0, True, 100.0, 14.0 / 3.0, 292.0 / 3.0, 335.0 / 3.0, False),
        (3, 292.0 / 3.0, True, 80.0, 5.0, 96.0, 111.0, False),
        (4, 298.0 / 3.0, True, 100.0, 14.0 / 3.0, 298.0 / 3.0, 338.0 / 3.0, False),
        (5, 113.0, False, -100.0, 6.0, 92.0, 113.0, True),
        (6, 113.0, False, -50.0, 8.0, 90.0, 117.0, False),
        (7, 110.0, False, -100.0, 9.0, 85.0, 110.0, False),
        (8, 259.0 / 3.0, True, 1000.0 / 11.0, 26.0 / 3.0, 259.0 / 3.0, 335.0 / 3.0, True),
    ]
    for pt, (bidx, val, bull, cci_exp, atr_exp, up_exp, dn_exp, flip_exp) in zip(
        pts, expected, strict=True
    ):
        assert isinstance(pt, TrendMagicPoint)
        assert pt.time == bars[bidx].time
        assert pt.is_bull is bull
        assert pt.flipped is flip_exp
        assert pt.atr == pytest.approx(atr_exp, rel=1e-12, abs=1e-12)
        assert pt.cci == pytest.approx(cci_exp, rel=1e-12, abs=1e-12)
        assert pt.up_t == pytest.approx(up_exp, rel=1e-12, abs=1e-12)
        assert pt.down_t == pytest.approx(dn_exp, rel=1e-12, abs=1e-12)
        assert pt.value == pytest.approx(val, rel=1e-12, abs=1e-12)
        as_dict = pt.to_dict()
        assert as_dict["time"] == pt.time
        assert as_dict["is_bull"] is bull
        assert as_dict["flipped"] is flip_exp


def test_trend_magic_rma_typical_price_zero_md_and_param_validation() -> None:
    """Contract: RMA ATR + typical_price (H+L+C)/3 + zero-MD guard + empty-bars param validation.

    Defect caught: Wrong Wilder RMA seeding/update, using close instead of HLC3, ZeroDivisionError
    when MD == 0 on flat bars, or skipping parameter validation when bars is empty.
    """
    bars = _regime_bars()[:5]
    pts = trend_magic(
        bars,
        cci_period=3,
        atr_period=3,
        atr_multiplier=1.5,
        use_typical_price=True,
        atr_smoothing="rma",
    )
    assert len(pts) == 3
    # Bar 2: RMA seed = 14/3, HLC3 = [302/3, 307/3, 313/3] -> CCI = +100, up_2 = 102 - 7 = 95
    assert pts[0].atr == pytest.approx(14.0 / 3.0, rel=1e-12)
    assert pts[0].cci == pytest.approx(100.0, rel=1e-12)
    assert pts[0].value == pytest.approx(95.0, rel=1e-12)
    # Bar 3 (2nd valid bar): RMA = ((14/3)*2 + 5)/3 = 43/9
    # Typical price (HLC3) CCI = 400/11 must differ from close CCI = 80.0
    close_pts = trend_magic(
        bars,
        cci_period=3,
        atr_period=3,
        atr_multiplier=1.5,
        use_typical_price=False,
        atr_smoothing="rma",
    )
    assert pts[1].atr == pytest.approx(43.0 / 9.0, rel=1e-12)
    assert pts[1].cci == pytest.approx(400.0 / 11.0, rel=1e-12)
    assert close_pts[1].cci == pytest.approx(80.0, rel=1e-12)
    assert pts[1].cci != pytest.approx(close_pts[1].cci, abs=1.0)
    # Bar 4: RMA = ((43/9)*2 + 4)/3 = 122/27
    assert pts[2].atr == pytest.approx(122.0 / 27.0, rel=1e-12)

    # Gap-up (low > prev_close) and gap-down (high < prev_close) bars where TR > (high - low)
    gap_bars = [
        _make_bar(BASE_TS, 100.0, 102.0, 99.0, 100.0),  # tr=3.0
        # Gap up: H-L=2.0, |H-prevC|=8.0 -> tr=8.0
        _make_bar(BASE_TS + 300, 106.0, 108.0, 106.0, 107.0),
        # Gap down: H-L=3.0, |L-prevC|=12.0 -> tr=12.0
        _make_bar(BASE_TS + 600, 97.0, 98.0, 95.0, 96.0),
    ]
    gap_sma = trend_magic(gap_bars, cci_period=2, atr_period=2, atr_smoothing="sma")
    gap_rma = trend_magic(gap_bars, cci_period=2, atr_period=2, atr_smoothing="rma")
    assert gap_sma[0].atr == pytest.approx(5.5, rel=1e-12)   # (3.0 + 8.0) / 2 > (3.0 + 2.0) / 2
    assert gap_sma[1].atr == pytest.approx(10.0, rel=1e-12)  # (8.0 + 12.0) / 2 > (2.0 + 3.0) / 2
    assert gap_rma[0].atr == pytest.approx(5.5, rel=1e-12)
    assert gap_rma[1].atr == pytest.approx(8.75, rel=1e-12)  # (5.5 * 1 + 12.0) / 2

    # Zero-MD flat bars must yield cci=0.0, is_bull=True without ZeroDivisionError
    flat_bars = [
        _make_bar(BASE_TS + i * 300, 5000.0, 5000.0, 5000.0, 5000.0)
        for i in range(5)
    ]
    flat_pts = trend_magic(flat_bars, cci_period=3, atr_period=2, atr_multiplier=1.0)
    assert len(flat_pts) == 3
    assert all(p.cci == 0.0 and p.is_bull is True and p.value == 5000.0 for p in flat_pts)

    # Invalid parameters must still raise on empty bars
    with pytest.raises(ValueError):
        trend_magic([], cci_period=0)
    with pytest.raises(ValueError):
        trend_magic([], atr_period=0)
    with pytest.raises(ValueError):
        trend_magic([], atr_multiplier=0.0)
    with pytest.raises(ValueError):
        trend_magic([], atr_multiplier=float("nan"))
    bad_smoothing: Any = "ema"
    with pytest.raises(ValueError):
        trend_magic([], atr_smoothing=bad_smoothing)
    bad_reset: Any = "false"
    with pytest.raises(ValueError):
        trend_magic([], reset_on_flip=bad_reset)


def test_step_trend_magic_forming_bar_purity_and_timestamp_guard() -> None:
    """Contract: step_trend_magic leaves committed state immutable across forming ticks.

    Defect caught: Intrabar spike mutating committed state and locking false ratchet levels,
    or accepting non-increasing bar timestamps.
    """
    bars = _regime_bars()[:6]
    committed_state: TrendMagicState | None = None
    for bar in bars[:4]:
        committed_state, _ = step_trend_magic(
            committed_state,
            bar,
            cci_period=3,
            atr_period=3,
            atr_multiplier=1.0,
        )
    assert committed_state is not None
    snapshot_before = dataclasses.asdict(committed_state)
    deepcopy_before = copy.deepcopy(committed_state)

    # Non-increasing timestamp must fail
    with pytest.raises(ValueError, match="strictly increasing"):
        step_trend_magic(
            committed_state,
            bars[3],
            cci_period=3,
            atr_period=3,
        )

    # Forming tick whose low rises enough to push up_t > prev_trend (temporarily lifting magic)
    # before retracing lower on close: committed_state stays unmutated without locking ratchet.
    assert committed_state.prev_trend == pytest.approx(292.0 / 3.0, rel=1e-12)
    forming_lift = _make_bar(
        bars[4].time,
        108.5,
        116.0,
        108.0,
        115.0,
        is_closed=False,
    )
    _, lift_pt = step_trend_magic(
        committed_state,
        forming_lift,
        cci_period=3,
        atr_period=3,
        atr_multiplier=1.0,
    )
    assert lift_pt is not None
    assert lift_pt.up_t == pytest.approx(101.0, rel=1e-12)
    assert lift_pt.value == pytest.approx(101.0, rel=1e-12)
    assert lift_pt.value > committed_state.prev_trend
    assert dataclasses.asdict(committed_state) == snapshot_before
    assert committed_state == deepcopy_before

    # Closed bar retraces lower (up_t = 100 - 20/3 = 280/3 < 292/3): must hold 292/3, not 103.0
    retrace_close = _make_bar(
        bars[4].time,
        105.0,
        110.0,
        100.0,
        104.5,
        is_closed=True,
    )
    next_state, final_pt = step_trend_magic(
        committed_state,
        retrace_close,
        cci_period=3,
        atr_period=3,
        atr_multiplier=1.0,
    )
    batch_pts = trend_magic(
        [*bars[:4], retrace_close],
        cci_period=3,
        atr_period=3,
        atr_multiplier=1.0,
    )
    assert final_pt is not None
    assert final_pt == batch_pts[-1]
    assert final_pt.value == pytest.approx(292.0 / 3.0, rel=1e-12)
    assert next_state.last_bar_time == retrace_close.time


def test_trend_magic_rule_spec_validation_aliases_and_both_lwc_modes() -> None:
    """Contract: RuleSpec normalizes camelCase aliases, rejects dual keys, and emits 1- or 2-series.

    Defect caught: Missing camelCase normalization, silent dual-key ambiguity, missing per-point
    color in single-series mode, or missing null WhitespaceData gaps in disconnect_on_flip=True.
    """
    camel_spec = validate_rule_spec(
        {
            "indicator_id": "tm-custom",
            "name": "Trend Magic Custom",
            "detection_rule": {
                "kind": "trend_magic",
                "cciPeriod": 3,
                "atrPeriod": 3,
                "atrMultiplier": 1.0,
                "useTypicalPrice": False,
                "atrSmoothing": "sma",
                "disconnectOnFlip": False,
                "resetOnFlip": True,
                "bullColor": " #00aa88 ",
                "bearColor": " #ff3355 ",
            },
        }
    )
    dumped = camel_spec.to_dict()["detection_rule"]
    assert dumped["cci_period"] == 3
    assert dumped["atr_period"] == 3
    assert dumped["reset_on_flip"] is True
    assert dumped["bull_color"] == "#00aa88"
    assert dumped["bear_color"] == "#ff3355"

    # Reject ambiguous dual camelCase + snake_case keys (including reset_on_flip / resetOnFlip)
    with pytest.raises(ValueError, match="Ambiguous"):
        validate_rule_spec(
            {
                "name": "Ambiguous",
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "cciPeriod": 14,
                },
            }
        )
    with pytest.raises(ValueError, match="Ambiguous"):
        validate_rule_spec(
            {
                "name": "Ambiguous reset",
                "detection_rule": {
                    "kind": "trend_magic",
                    "reset_on_flip": False,
                    "resetOnFlip": True,
                },
            }
        )

    with pytest.raises(ValueError):
        validate_rule_spec(
            {
                "name": "Bad mult",
                "detection_rule": {"kind": "trend_magic", "atr_multiplier": 0.0},
            }
        )

    bars = _regime_bars()
    single_out = evaluate_rule_spec(camel_spec, bars)
    assert len(single_out["lines"]) == 1
    line = single_out["lines"][0]
    assert line["id"] == "tm-custom"
    assert line["kind"] == "trend_magic"
    assert line["pane"] == "main"
    assert line["color"] == "#00aa88"
    assert [p["value"] for p in line["points"]] == pytest.approx(
        [292.0 / 3.0, 292.0 / 3.0, 298.0 / 3.0, 113.0, 113.0, 110.0, 259.0 / 3.0],
        rel=1e-12,
    )
    assert [p["color"] for p in line["points"]] == [
        "#00aa88",
        "#00aa88",
        "#00aa88",
        "#ff3355",
        "#ff3355",
        "#ff3355",
        "#00aa88",
    ]

    # Disconnect on flip emits 2 main-pane lines with explicit None whitespace gaps
    split_out = evaluate_rule_spec(
        {
            "indicator_id": "tm-split",
            "name": "TM Split",
            "detection_rule": {
                "kind": "trend_magic",
                "cci_period": 3,
                "atr_period": 3,
                "disconnect_on_flip": True,
                "bull_color": "#2962ff",
                "bear_color": "#ef5350",
            },
        },
        bars,
    )
    assert len(split_out["lines"]) == 2
    bull_line, bear_line = split_out["lines"]
    assert bull_line["id"] == "tm-split-bull"
    assert bull_line["name"] == "TM Split (Bull)"
    assert bear_line["id"] == "tm-split-bear"
    assert bear_line["name"] == "TM Split (Bear)"
    assert [p["value"] is not None for p in bull_line["points"]] == [
        True,
        True,
        True,
        False,
        False,
        False,
        True,
    ]
    assert [p["value"] is not None for p in bear_line["points"]] == [
        False,
        False,
        False,
        True,
        True,
        True,
        False,
    ]


async def test_trend_magic_mcp_workflow_respects_bar_replay_causality(tmp_path: Path) -> None:
    """Contract: McpServer validate -> preview -> apply for trend_magic enforces F08 replay cursor.

    Defect caught: Trend Magic points past replay_cursor_time leaking into preview/active outputs
    or losing per-point color / WhitespaceData null gaps through ChartContextService.
    """
    settings = Settings(
        app_password_hash=PasswordHasher().hash("trend-magic-mcp-test-password-123"),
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
            bars = _regime_bars()
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, "CON.F.US.MES.H26", "5m"),
                bars,
                root_symbol="MES",
            )
            cursor_time = bars[6].time  # Allow bars[0..6], forbid bars[7..8]
            ctx_svc = app.state.chart_context_service
            await ctx_svc.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": "CON.F.US.MES.H26",
                        "timeframe": "5m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_time,
                    }
                ],
            )
            mcp = app.state.mcp_server

            # 1. Single-series colored mode
            spec_single = {
                "spec_version": "1.0",
                "indicator_id": "tm-replay-single",
                "name": "TM Replay Single",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 3,
                    "atr_period": 3,
                    "disconnect_on_flip": False,
                },
            }
            val_res = await mcp.call_tool(
                "validate_indicator",
                {"tier": "rule_spec", "rule_spec": spec_single},
            )
            assert val_res["isError"] is False
            spec_digest = val_res["structuredContent"]["spec_digest"]

            prev_res = await mcp.call_tool(
                "run_indicator_preview",
                {
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec_single,
                    "spec_digest": spec_digest,
                },
            )
            assert prev_res["isError"] is False
            prev_pts = prev_res["structuredContent"]["lines"][0]["points"]
            assert [p["time"] for p in prev_pts] == [b.time for b in bars[2:7]]
            assert prev_pts[-1]["color"] == "#ef5350"

            app_res = await mcp.call_tool(
                "apply_indicator",
                {
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec_single,
                    "spec_digest": spec_digest,
                    "preview_token": prev_res["structuredContent"]["preview_token"],
                },
            )
            assert app_res["isError"] is False
            active_pts = app_res["structuredContent"]["outputs"]["lines"][0]["points"]
            assert all(p["time"] <= cursor_time for p in active_pts)
            assert len(active_pts) == 5

            # 2. Dual-series disconnect_on_flip=True mode
            spec_split = {
                **spec_single,
                "indicator_id": "tm-replay-split",
                "name": "TM Replay Split",
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 3,
                    "atr_period": 3,
                    "disconnect_on_flip": True,
                },
            }
            v2 = await mcp.call_tool(
                "validate_indicator",
                {"tier": "rule_spec", "rule_spec": spec_split},
            )
            p2 = await mcp.call_tool(
                "run_indicator_preview",
                {
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": spec_split,
                    "spec_digest": v2["structuredContent"]["spec_digest"],
                },
            )
            assert p2["isError"] is False
            split_lines = p2["structuredContent"]["lines"]
            assert len(split_lines) == 2
            assert split_lines[0]["points"][-1] == {"time": cursor_time, "value": None}
            assert split_lines[1]["points"][-1] == {
                "time": cursor_time,
                "value": pytest.approx(298.0 / 3.0, rel=1e-12),
            }
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_sandbox_output_parity_supports_whitespace_and_per_point_color() -> None:
    """Contract: validate_and_normalize_sandbox_output preserves null gaps & validated color.

    Defect caught: Tier 2 custom indicators failing on LWC WhitespaceData (value: None) or
    per-point color strings, or silently accepting invalid non-string/oversized color values.
    """
    payload = {
        "lines": [
            {
                "id": "custom-tm",
                "name": "Custom TM",
                "kind": "custom",
                "pane": "main",
                "color": "#2962ff",
                "points": [
                    {"time": BASE_TS, "value": 5001.25, "color": " #2962ff "},
                    {"time": BASE_TS + 300, "value": None},
                    {"time": BASE_TS + 600, "value": 4998.5, "color": "#ef5350"},
                ],
            }
        ],
        "markers": [],
        "boxes": [],
    }
    normalized = validate_and_normalize_sandbox_output(
        json.dumps(payload).encode("utf-8"),
        max_allowed_time=BASE_TS + 600,
    )
    assert normalized["lines"][0]["points"] == [
        {"time": BASE_TS, "value": 5001.25, "color": "#2962ff"},
        {"time": BASE_TS + 300, "value": None},
        {"time": BASE_TS + 600, "value": 4998.5, "color": "#ef5350"},
    ]

    # Invalid color types / lengths must fail closed
    for bad_color in (123, "   ", "x" * 65):
        bad_payload = {
            "lines": [
                {
                    "id": "custom-tm",
                    "points": [{"time": BASE_TS, "value": 5000.0, "color": bad_color}],
                }
            ],
            "markers": [],
            "boxes": [],
        }
        with pytest.raises(SandboxValidationError):
            validate_and_normalize_sandbox_output(
                json.dumps(bad_payload).encode("utf-8"),
                max_allowed_time=BASE_TS + 600,
            )

    # Whitespace point past max_allowed_time must still fail F08 causality
    future_ws = {
        "lines": [{"id": "custom-tm", "points": [{"time": BASE_TS + 900, "value": None}]}],
        "markers": [],
        "boxes": [],
    }
    with pytest.raises(SandboxValidationError, match="causality"):
        validate_and_normalize_sandbox_output(
            json.dumps(future_ws).encode("utf-8"),
            max_allowed_time=BASE_TS + 600,
        )


def test_trend_magic_topstepx_default_parity() -> None:
    """Contract: Default Trend Magic matches TopstepX hlc3 + unconditional ratchet + tail color.

    Defect caught: Defaulting use_typical_price=False, resetting magic to up_t/down_t on flip
    instead of holding prev_trend flat across bull<->bear transitions, or leaving single-series
    top-level line color stuck on bull_color when the terminal bar is bearish.
    """
    default_rule = TrendMagicDetectionRule(kind="trend_magic")
    assert default_rule.use_typical_price is True

    bars = [*_regime_bars(), _make_bar(BASE_TS + 9 * 300, 102.0, 102.0, 93.0, 94.0)]
    pts = trend_magic(bars, cci_period=3, atr_period=3)
    assert len(pts) == 8

    # Defaults to hlc3 Typical Price (bar 3 CCI is 400/11 under hlc3 vs 80.0 under close)
    assert pts[1].cci == pytest.approx(400.0 / 11.0, rel=1e-12)
    assert pts[6].cci == pytest.approx(200.0 / 13.0, rel=1e-12)

    # Bar 4 establishes prev_trend = 298/3; bars 5..9 flip bull->bear (down_t=113 > 298/3),
    # bear->bull (up_t=259/3 < 298/3), and bull->bear (down_t=110 > 298/3), holding flat at 298/3.
    expected_prev_trend = 298.0 / 3.0
    assert pts[2].value == pytest.approx(expected_prev_trend, rel=1e-12)
    assert pts[3].is_bull is False
    assert pts[3].flipped is True
    assert pts[3].down_t == pytest.approx(113.0, rel=1e-12)
    assert pts[3].value == pytest.approx(expected_prev_trend, rel=1e-12)

    assert pts[6].is_bull is True
    assert pts[6].flipped is True
    assert pts[6].up_t == pytest.approx(259.0 / 3.0, rel=1e-12)
    assert pts[6].value == pytest.approx(expected_prev_trend, rel=1e-12)

    assert pts[7].is_bull is False
    assert pts[7].flipped is True
    assert pts[7].down_t == pytest.approx(110.0, rel=1e-12)
    assert pts[7].value == pytest.approx(expected_prev_trend, rel=1e-12)

    evaluated = evaluate_rule_spec(
        {
            "name": "TopstepX Default Parity",
            "detection_rule": {
                "kind": "trend_magic",
                "cci_period": 3,
                "atr_period": 3,
            },
        },
        bars,
    )
    assert len(evaluated["lines"]) == 1
    assert evaluated["lines"][0]["color"] == "#ef5350"
    assert evaluated["lines"][0]["points"][-1]["color"] == "#ef5350"


def _ny_ts(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).timestamp())


def _build_session_bars(
    start_ts: int,
    count: int,
    tf: str,
    *,
    tf_sec: int,
    root_symbol: str = "MES",
    base_price: float = 5000.0,
) -> list[OHLCVBar]:
    """Generate consecutive open-session closed bars starting at start_ts."""
    bars: list[OHLCVBar] = []
    cur = start_ts
    idx = 0
    while len(bars) < count:
        b_open, b_end = bucket_bounds(cur, tf, root_symbol=root_symbol)
        if has_open_session_in_range(b_open, b_end, root_symbol=root_symbol):
            op = base_price + (idx % 7) * 0.5
            cl = op + (1.5 if idx % 3 != 0 else -2.0)
            hi = max(op, cl) + 1.25
            lo = min(op, cl) - 1.25
            bars.append(_make_bar(b_open, op, hi, lo, cl, volume=100.0 + idx))
            idx += 1
        cur = max(b_end, b_open + tf_sec)
        if bucket_open_utc(cur, tf) == b_open:
            _, cur = bucket_bounds(cur, tf, root_symbol=root_symbol)
    return bars


def _new_test_app(
    tmp_path: Path,
    *,
    clock: Callable[[], int] | None = None,
    agent_sandbox_runtime: str = "auto",
) -> tuple[Any, httpx.AsyncClient, httpx.AsyncClient]:
    settings = Settings(
        app_password_hash=PasswordHasher().hash("trend-magic-mtf-test-password-123"),
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        agent_enabled=True,
        agent_custom_code_enabled=False,
        agent_sandbox_runtime=agent_sandbox_runtime,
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
        clock=clock,
    )
    return app, upstream, tg_client


def test_trend_magic_mtf_rule_spec_aliases_and_duration_dedup() -> None:
    """Contract: TrendMagicDetectionRule normalizes MTF camelCase aliases & deduplicates durations.

    Defect caught: Missing camelCase normalization (showMtfTable/mtfTablePosition/mtfTimeframes),
    silent dual-key ambiguity, accepting equivalent-duration duplicates like ['60m', '1h'],
    or emitting tables when show_mtf_table=False.
    """
    default_rule = TrendMagicDetectionRule(kind="trend_magic")
    assert default_rule.show_mtf_table is True
    assert default_rule.mtf_table_position == "top_right"
    assert default_rule.mtf_timeframes == ["405m", "135m", "45m", "15m"]

    camel_spec = validate_rule_spec(
        {
            "indicator_id": "tm-mtf-camel",
            "name": "TM MTF Camel",
            "detection_rule": {
                "kind": "trend_magic",
                "showMtfTable": False,
                "mtfTablePosition": "bottom_right",
                "mtfTimeframes": [" D ", " 60m ", " 15M "],
            },
        }
    )
    dumped = camel_spec.to_dict()["detection_rule"]
    assert dumped["show_mtf_table"] is False
    assert dumped["mtf_table_position"] == "bottom_right"
    assert dumped["mtf_timeframes"] == ["1d", "60m", "15m"]

    # Reject ambiguous dual snake_case + camelCase keys
    for bad_pair in (
        {"show_mtf_table": True, "showMtfTable": False},
        {"mtf_table_position": "top_right", "mtfTablePosition": "bottom_right"},
        {"mtf_timeframes": ["15m"], "mtfTimeframes": ["45m"]},
    ):
        with pytest.raises(ValueError, match="Ambiguous"):
            validate_rule_spec(
                {
                    "name": "Dual MTF Key",
                    "detection_rule": {"kind": "trend_magic", **bad_pair},
                }
            )

    # Reject equivalent-duration duplicates and invalid lengths/types
    for bad_tfs in (
        ["60m", "1h"],
        ["1440m", "1d"],
        ["15m", "15m"],
        [],
        ["1m", "3m", "5m", "15m", "30m", "45m", "1h", "4h", "1d"],
        "15m",
        ["99x"],
    ):
        with pytest.raises(ValueError):
            validate_rule_spec(
                {
                    "name": "Invalid MTF TFs",
                    "detection_rule": {"kind": "trend_magic", "mtf_timeframes": bad_tfs},
                }
            )

    # show_mtf_table=False suppresses tables even if mtf_inputs are supplied
    bars = _regime_bars()
    out_hidden = evaluate_rule_spec(
        camel_spec,
        bars,
        mtf_inputs={"15m": TrendMagicMtfTimeframeInput(timeframe="15m", closed_bars=bars)},
    )
    assert "tables" not in out_hidden


def test_latest_tradable_closed_bucket_end_utc_session_reopen_and_holidays() -> None:
    """Contract: latest_tradable_closed_bucket_end_utc skips breaks/holidays & clamps closes.

    Defect caught: Marking healthy 18:01 ET session-reopen rows stale against unclamped 18:00 ET
    maintenance break, failing to skip weekends/full holidays, or ignoring early-close clamping.
    """
    # Normal MES session reopen at 18:01 ET on Wed 2025-01-08 (after 17:00-18:00 ET break)
    reopen_1801 = _ny_ts(2025, 1, 8, 18, 1)
    close_1700 = _ny_ts(2025, 1, 8, 17, 0)
    assert (
        latest_tradable_closed_bucket_end_utc(reopen_1801, "15m", root_symbol="MES") == close_1700
    )
    assert (
        latest_tradable_closed_bucket_end_utc(reopen_1801, "405m", root_symbol="MES") == close_1700
    )
    assert latest_tradable_closed_bucket_end_utc(reopen_1801, "1d", root_symbol="MES") == close_1700

    # At 18:16 ET, 15m has an in-session close at 18:15 ET while 405m still points to 17:00 ET
    at_1816 = _ny_ts(2025, 1, 8, 18, 16)
    assert latest_tradable_closed_bucket_end_utc(at_1816, "15m", root_symbol="MES") == _ny_ts(
        2025, 1, 8, 18, 15
    )
    assert latest_tradable_closed_bucket_end_utc(at_1816, "405m", root_symbol="MES") == close_1700

    # Sunday 18:01 ET reopen resolves back to Friday 17:00 ET
    sun_1801 = _ny_ts(2025, 1, 12, 18, 1)
    fri_1700 = _ny_ts(2025, 1, 10, 17, 0)
    assert latest_tradable_closed_bucket_end_utc(sun_1801, "15m", root_symbol="MES") == fri_1700
    assert latest_tradable_closed_bucket_end_utc(sun_1801, "405m", root_symbol="MES") == fri_1700

    # MLK Day 2025-01-20 early close: MES closes 13:00 ET, MGC closes 14:30 ET
    mlk_1500 = _ny_ts(2025, 1, 20, 15, 0)
    assert latest_tradable_closed_bucket_end_utc(mlk_1500, "405m", root_symbol="MES") == _ny_ts(
        2025, 1, 20, 13, 0
    )
    assert latest_tradable_closed_bucket_end_utc(mlk_1500, "405m", root_symbol="MGC") == _ny_ts(
        2025, 1, 20, 14, 30
    )

    # Full-holiday streak exceeding max_lookback_days returns None
    overrides = {
        date(2025, 1, 8) - timedelta(days=offset): HolidaySpec(
            name=f"Closed-{offset}", is_full_close=True
        )
        for offset in range(16)
    }
    assert (
        latest_tradable_closed_bucket_end_utc(
            reopen_1801,
            "15m",
            root_symbol="MES",
            holiday_overrides=overrides,
            max_lookback_days=14,
        )
        is None
    )


def test_compute_trend_magic_mtf_table_fold_forming_and_status_precedence() -> None:
    """Contract: compute_trend_magic_mtf_table matches step fold & orders 6 row states.

    Defect caught: Mutating committed state on forming bar, breaking row precedence
    (corrupted > no_data > warmup > stale > incomplete > ok), or omitting table on empty pane bars.
    """
    rule = TrendMagicDetectionRule(
        kind="trend_magic",
        cci_period=3,
        atr_period=3,
        mtf_table_position="bottom_right",
        mtf_timeframes=["405m", "135m", "45m", "30m", "15m", "5m"],
    )
    bars = _regime_bars()  # 9 bars at 5m starting BASE_TS
    closed_6 = bars[:6]
    forming_bar = _make_bar(
        bars[6].time,
        108.0,
        118.0,
        107.0,
        117.0,
        is_closed=False,
    )
    _, expected_5m_end = bucket_bounds(closed_6[-1].time, "5m", root_symbol="MES")
    _, expected_15m_end = bucket_bounds(closed_6[-1].time, "15m", root_symbol="MES")
    _, forming_end = bucket_bounds(forming_bar.time, "5m", root_symbol="MES")

    tf_inputs = {
        # 1. corrupted beats warmup & missing
        "405m": TrendMagicMtfTimeframeInput(
            timeframe="405m",
            closed_bars=bars[:2],
            missing_bucket_count=3,
            corrupted=True,
        ),
        # 2. no_data
        "135m": TrendMagicMtfTimeframeInput(timeframe="135m", closed_bars=[]),
        # 3. warmup beats stale & incomplete
        "45m": TrendMagicMtfTimeframeInput(
            timeframe="45m",
            closed_bars=bars[:2],
            expected_closed_end_utc=expected_15m_end + 2700,
            missing_bucket_count=2,
        ),
        # 4. stale beats incomplete (and even with forming_bar present, stale still wins)
        "30m": TrendMagicMtfTimeframeInput(
            timeframe="30m",
            closed_bars=closed_6,
            forming_bar=forming_bar,
            expected_closed_end_utc=forming_end + 1800,
            missing_bucket_count=1,
        ),
        # 5. incomplete when fresh but interior bucket missing
        "15m": TrendMagicMtfTimeframeInput(
            timeframe="15m",
            closed_bars=closed_6,
            expected_closed_end_utc=expected_15m_end,
            missing_bucket_count=2,
        ),
        # 6. ok (with closed_6 matching trend_magic(closed_6)[-1])
        "5m": TrendMagicMtfTimeframeInput(
            timeframe="5m",
            closed_bars=closed_6,
            expected_closed_end_utc=expected_5m_end,
            missing_bucket_count=0,
        ),
    }

    table = compute_trend_magic_mtf_table(
        rule,
        tf_inputs,
        indicator_id="tm-precedence",
        playback_mode="live",
        contract_id="CON.F.US.MES.H26",
        live_mode=False,
        pane_timeframe="5m",
        as_of_time=expected_5m_end,
        root_symbol="MES",
    )
    assert table["id"] == "tm-precedence-mtf-table"
    assert table["indicator_id"] == "tm-precedence"
    assert table["kind"] == "trend_magic_mtf"
    assert table["position"] == "bottom_right"
    assert table["playback_mode"] == "live"

    by_tf = {r["timeframe"]: r for r in table["rows"]}
    assert [r["timeframe"] for r in table["rows"]] == ["405m", "135m", "45m", "30m", "15m", "5m"]

    assert by_tf["405m"] == {
        "timeframe": "405m",
        "level": None,
        "is_bull": None,
        "direction": None,
        "bar_time": None,
        "bar_close_time": None,
        "is_forming": False,
        "status": "corrupted",
    }
    assert by_tf["135m"]["status"] == "no_data"
    assert by_tf["135m"]["level"] is None
    assert by_tf["135m"]["bar_time"] is None

    _, warmup_close = bucket_bounds(bars[1].time, "45m", root_symbol="MES")
    assert by_tf["45m"] == {
        "timeframe": "45m",
        "level": None,
        "is_bull": None,
        "direction": None,
        "bar_time": bars[1].time,
        "bar_close_time": warmup_close,
        "is_forming": False,
        "status": "warmup",
    }

    expected_forming_pt = trend_magic([*closed_6, forming_bar], cci_period=3, atr_period=3)[-1]
    assert by_tf["30m"]["status"] == "stale"
    assert by_tf["30m"]["is_forming"] is True
    assert by_tf["30m"]["level"] == pytest.approx(expected_forming_pt.value, rel=1e-12)
    assert by_tf["30m"]["bar_time"] == forming_bar.time

    expected_closed_pt = trend_magic(closed_6, cci_period=3, atr_period=3)[-1]
    assert by_tf["15m"]["status"] == "incomplete"
    assert by_tf["15m"]["is_forming"] is False
    assert by_tf["15m"]["level"] == pytest.approx(expected_closed_pt.value, rel=1e-12)

    assert by_tf["5m"]["status"] == "ok"
    assert by_tf["5m"]["is_forming"] is False
    assert by_tf["5m"]["level"] == pytest.approx(expected_closed_pt.value, rel=1e-12)
    assert by_tf["5m"]["direction"] == ("bull" if expected_closed_pt.is_bull else "bear")
    assert by_tf["5m"]["bar_close_time"] == expected_5m_end

    # Purity check: re-evaluating closed_6 + bars[6] produces batch parity (forming never leaked)
    table_after = compute_trend_magic_mtf_table(
        rule,
        {
            "5m": TrendMagicMtfTimeframeInput(
                timeframe="5m",
                closed_bars=[*closed_6, bars[6]],
                expected_closed_end_utc=forming_end,
            )
        },
        root_symbol="MES",
    )
    expected_after_pt = trend_magic([*closed_6, bars[6]], cci_period=3, atr_period=3)[-1]
    assert table_after["rows"][-1]["level"] == pytest.approx(expected_after_pt.value, rel=1e-12)

    # evaluate_rule_spec with empty pane bars still emits tables when mtf_inputs is provided
    spec = {
        "indicator_id": "tm-empty-pane",
        "name": "TM Empty Pane",
        "detection_rule": {
            "kind": "trend_magic",
            "cci_period": 3,
            "atr_period": 3,
            "mtf_timeframes": ["5m"],
        },
    }
    out_empty = evaluate_rule_spec(
        spec,
        [],
        mtf_inputs={"5m": tf_inputs["5m"]},
        contract_id="CON.F.US.MES.H26",
        pane_timeframe="5m",
        root_symbol="MES",
    )
    assert out_empty["lines"] == []
    assert len(out_empty["tables"]) == 1
    assert out_empty["tables"][0]["rows"][0]["level"] == pytest.approx(
        expected_closed_pt.value, rel=1e-12
    )


async def test_trend_magic_mtf_replay_causality_and_post_cutoff_perturbation(
    tmp_path: Path,
) -> None:
    """Contract: Replay MTF rows match across post-cutoff OHLC perturbations without 1m history.

    Defect caught: Leaking straddling/post-cutoff OHLC into native or derived MTF rows at exact
    opens, mid-bucket, exact closes, or early-close sessions, or omitting replay_cutoff_utc/spec.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            # Build 15m bars spanning normal session + MLK early-close day (2025-01-20 13:00 ET)
            # Start at 2025-01-16 18:00 ET so we have >= 4 full 405m buckets by 2025-01-20 13:00 ET.
            start_15m = _ny_ts(2025, 1, 16, 18, 0)
            bars_15m = _build_session_bars(start_15m, 300, "15m", tf_sec=900, root_symbol="MES")
            # Also store native 5m bars (NO 1m history stored!)
            bars_5m = _build_session_bars(start_15m, 800, "5m", tf_sec=300, root_symbol="MES")

            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "5m"),
                bars_5m,
                root_symbol="MES",
            )

            ctx = app.state.chart_context_service
            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-mtf-replay",
                "name": "TM MTF Replay",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 3,
                    "atr_period": 3,
                    "mtf_timeframes": ["405m", "135m", "45m", "15m", "5m"],
                },
            }
            val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            digest = val["spec_digest"]

            # Test four causal replay cursors:
            # 1) Exact 405m/135m/45m/15m open (07:30 ET on 2025-01-20) on 5m pane -> cutoff 07:35 ET
            # 2) Mid-45m bucket (07:50 ET on 2025-01-20) -> cutoff 07:55 ET
            # 3) Exact 45m bucket close (08:10 ET on 2025-01-20) -> cutoff 08:15 ET
            # 4) Early-close 13:00 ET (12:55 ET on MLK Day 2025-01-20) -> cutoff 13:00 ET
            cursors = [
                _ny_ts(2025, 1, 20, 7, 30),
                _ny_ts(2025, 1, 20, 7, 50),
                _ny_ts(2025, 1, 20, 8, 10),
                _ny_ts(2025, 1, 20, 12, 55),
            ]
            baseline_tables: dict[int, dict[str, Any]] = {}

            for idx, cursor in enumerate(cursors):
                expected_cutoff = bucket_bounds(cursor, "5m", root_symbol="MES")[1]
                await ctx.update_context(
                    workspace_id="default",
                    active_pane_id="pane-1",
                    panes=[
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": cid,
                            "timeframe": "5m",
                            "live_mode": False,
                            "playback_mode": "replay",
                            "replay_cursor_time": cursor,
                        }
                    ],
                )
                prev = await ctx.run_indicator_preview(
                    workspace_id="default",
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=spec,
                    spec_digest=digest,
                )
                assert prev["replay_cutoff_utc"] == expected_cutoff
                assert len(prev["tables"]) == 1
                if idx == 0:
                    app_res = await ctx.apply_indicator(
                        workspace_id="default",
                        pane_id="pane-1",
                        tier="rule_spec",
                        rule_spec=spec,
                        spec_digest=digest,
                        preview_token=prev["preview_token"],
                    )
                    assert app_res["replay_cutoff_utc"] == expected_cutoff
                    assert app_res["outputs"]["tables"] == prev["tables"]

                listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
                assert listed["replay_cutoff_utc"] == expected_cutoff
                ind = listed["indicators"][0]
                assert ind["mtf_table_spec"] == {
                    "eligible": True,
                    "default_position": "top_right",
                    "timeframes": ["405m", "135m", "45m", "15m", "5m"],
                }
                tbl = ind["outputs"]["tables"][0]
                assert tbl["replay_cutoff_utc"] == expected_cutoff
                assert tbl["as_of_time"] == expected_cutoff
                assert tbl["playback_mode"] == "replay"
                for row in tbl["rows"]:
                    assert row["is_forming"] is False
                    if row["bar_close_time"] is not None:
                        assert row["bar_close_time"] <= expected_cutoff
                # At early close 13:00 ET, 405m bucket [07:30, 13:00) is closed and status == "ok"
                if idx == 3:
                    by_tf = {r["timeframe"]: r for r in tbl["rows"]}
                    assert by_tf["405m"]["status"] == "ok"
                    assert by_tf["405m"]["bar_close_time"] == expected_cutoff
                baseline_tables[cursor] = tbl

            # Now add 1m history AND violently perturb all 15m & 5m bars after the earliest cutoff
            earliest_cutoff = bucket_bounds(cursors[0], "5m", root_symbol="MES")[1]
            perturbed_15m = [
                (
                    _make_bar(b.time, 9999.0, 10500.0, 9500.0, 9900.0)
                    if bucket_bounds(b.time, "15m", root_symbol="MES")[1] > earliest_cutoff
                    else b
                )
                for b in bars_15m
            ]
            perturbed_5m = [
                (
                    _make_bar(b.time, 9999.0, 10500.0, 9500.0, 9900.0)
                    if bucket_bounds(b.time, "5m", root_symbol="MES")[1] > earliest_cutoff
                    else b
                )
                for b in bars_5m
            ]
            bars_1m = _build_session_bars(start_15m, 100, "1m", tf_sec=60, root_symbol="MES")
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                perturbed_15m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "5m"),
                perturbed_5m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "1m"),
                bars_1m,
                root_symbol="MES",
            )

            # At cursors[0], rows must remain bit-identical after post-cutoff perturbation
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "5m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursors[0],
                    }
                ],
            )
            listed_after = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            assert listed_after["indicators"][0]["outputs"]["tables"][0] == baseline_tables[
                cursors[0]
            ]

            # Also verify mtf_table_spec is still emitted when show_mtf_table=False
            hidden_spec = {
                **spec,
                "indicator_id": "tm-mtf-hidden",
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 3,
                    "atr_period": 3,
                    "show_mtf_table": False,
                },
            }
            val_h = await ctx.validate_indicator(tier="rule_spec", rule_spec=hidden_spec)
            prev_h = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=hidden_spec,
                spec_digest=val_h["spec_digest"],
            )
            assert "tables" not in prev_h
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=hidden_spec,
                spec_digest=val_h["spec_digest"],
                preview_token=prev_h["preview_token"],
            )
            listed_h = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            by_id = {ind["indicator_id"]: ind for ind in listed_h["indicators"]}
            assert by_id["tm-mtf-hidden"]["mtf_table_spec"] == {
                "eligible": False,
                "default_position": "top_right",
                "timeframes": ["405m", "135m", "45m", "15m"],
            }
            assert "tables" not in by_id["tm-mtf-hidden"]["outputs"]
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_interior_missing_or_partial_derived_bucket_marks_incomplete(
    tmp_path: Path,
) -> None:
    """Contract: Interior missing/partial derived 45m bucket is excluded and flagged incomplete.

    Defect caught: Feeding partial 15m OHLC into recursive Trend Magic fold, or failing to flag
    missing interior buckets as 'incomplete' while keeping healthy 18:01 ET reopens 'ok'.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            # Build clean 15m bars spanning 2025-01-08 18:00 ET -> 2025-01-09 18:15 ET
            start_ts = _ny_ts(2025, 1, 8, 18, 0)
            full_15m = _build_session_bars(start_ts, 96, "15m", tf_sec=900, root_symbol="MES")
            # Cursor at 18:00 ET reopen (2025-01-09 18:00 ET) -> cutoff = 18:15 ET (healthy reopen!)
            cursor_reopen = _ny_ts(2025, 1, 9, 18, 0)
            cid = "CON.F.US.MES.H26"
            ctx = app.state.chart_context_service

            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                full_15m,
                root_symbol="MES",
            )
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_reopen,
                    }
                ],
            )
            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-gap-test",
                "name": "TM Gap Test",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 3,
                    "atr_period": 3,
                    "mtf_timeframes": ["45m", "15m"],
                },
            }
            val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            prev = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=val["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=val["spec_digest"],
                preview_token=prev["preview_token"],
            )

            # Healthy 18:01 ET reopen (no missing interior buckets, maintenance break skipped) -> ok
            healthy = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            healthy_rows = {
                r["timeframe"]: r for r in healthy["indicators"][0]["outputs"]["tables"][0]["rows"]
            }
            assert healthy_rows["45m"]["status"] == "ok"
            assert healthy_rows["15m"]["status"] == "ok"

            # Remove 1 of 3 15m bars from interior bucket; latest 16:15-17:00 ET is fresh
            # Choose cursor at 2025-01-09 16:45 ET (cutoff 17:00 ET) so 16:15-17:00 ET 45m is latest
            cursor_1645 = _ny_ts(2025, 1, 9, 16, 45)
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor_1645,
                    }
                ],
            )
            # Remove bar at index 4 (middle of 2nd 45m bucket)
            drop_open = bucket_bounds(full_15m[4].time, "45m", root_symbol="MES")[0]
            partial_15m = [b for i, b in enumerate(full_15m) if i != 4]
            data_dir = tmp_path / "data"
            for p_file in data_dir.rglob("*.parquet"):
                p_file.unlink()
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                partial_15m,
                root_symbol="MES",
            )
            partial_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            partial_rows = {
                r["timeframe"]: r
                for r in partial_listed["indicators"][0]["outputs"]["tables"][0]["rows"]
            }
            assert partial_rows["45m"]["status"] == "incomplete"
            assert partial_rows["15m"]["status"] == "incomplete"

            # Independently build complete 45m bars excluding the partial bucket to verify no leak
            complete_45m_bars: list[OHLCVBar] = []
            grouped: dict[int, list[OHLCVBar]] = {}
            cutoff_1645 = bucket_bounds(cursor_1645, "15m", root_symbol="MES")[1]
            for b in partial_15m:
                b_open, b_end = bucket_bounds(b.time, "45m", root_symbol="MES")
                if b_end <= cutoff_1645:
                    grouped.setdefault(b_open, []).append(b)
            for b_open in sorted(grouped):
                if b_open == drop_open:
                    continue
                grp = grouped[b_open]
                if len(grp) == 3:
                    complete_45m_bars.append(
                        _make_bar(
                            b_open,
                            grp[0].open,
                            max(x.high for x in grp),
                            min(x.low for x in grp),
                            grp[-1].close,
                            sum(x.volume for x in grp),
                        )
                    )
            expected_45m_pt = trend_magic(complete_45m_bars, cci_period=3, atr_period=3)[-1]
            assert partial_rows["45m"]["level"] == pytest.approx(expected_45m_pt.value, rel=1e-12)

            # Now completely delete all 3 15m bars of that interior 45m bucket -> still incomplete
            missing_15m = [
                b
                for b in full_15m
                if bucket_bounds(b.time, "45m", root_symbol="MES")[0] != drop_open
            ]
            for p_file in data_dir.rglob("*.parquet"):
                p_file.unlink()
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                missing_15m,
                root_symbol="MES",
            )
            missing_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            missing_rows = {
                r["timeframe"]: r
                for r in missing_listed["indicators"][0]["outputs"]["tables"][0]["rows"]
            }
            assert missing_rows["45m"]["status"] == "incomplete"
            assert missing_rows["45m"]["level"] == pytest.approx(expected_45m_pt.value, rel=1e-12)
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_filter_outputs_at_cursor_mtf_table_provenance_fail_closed() -> None:
    """Contract: _filter_outputs_at_cursor drops tables with wrong provenance or malformed fields.

    Defect caught: Returning mismatched-pane, post-cutoff, forming-in-replay, or malformed-type
    tables when replay_cursor_time happens to match.
    """
    cursor = BASE_TS + 300
    cutoff = bucket_bounds(cursor, "5m", root_symbol="MES")[1]
    pane_ctx = {
        "pane_id": "pane-1",
        "root_symbol": "MES",
        "contract_id": "CON.F.US.MES.H26",
        "timeframe": "5m",
        "live_mode": False,
    }
    valid_row = {
        "timeframe": "15m",
        "level": 5001.25,
        "is_bull": True,
        "direction": "bull",
        "bar_time": BASE_TS - 600,
        "bar_close_time": BASE_TS + 300,
        "is_forming": False,
        "status": "ok",
    }
    valid_table = {
        "id": "tm-1-mtf-table",
        "indicator_id": "tm-1",
        "kind": "trend_magic_mtf",
        "position": "top_right",
        "playback_mode": "replay",
        "contract_id": "CON.F.US.MES.H26",
        "live_mode": False,
        "pane_timeframe": "5m",
        "replay_cursor_time": cursor,
        "replay_cutoff_utc": cutoff,
        "as_of_time": cutoff,
        "rows": [valid_row],
    }
    line_item = {"id": "tm-1", "points": [{"time": cursor, "value": 5000.0}]}
    out_ok = _filter_outputs_at_cursor(
        {"lines": [line_item], "markers": [], "boxes": [], "tables": [valid_table]},
        cursor,
        pane=pane_ctx,
        contract_id="CON.F.US.MES.H26",
        expected_cutoff_utc=cutoff,
    )
    assert out_ok["tables"] == [valid_table]
    assert len(out_ok["lines"]) == 1

    # Table-level rejections despite matching replay_cursor_time
    bad_tables: list[dict[str, Any]] = [
        {**valid_table, "contract_id": "CON.F.US.MNQ.H26"},
        {**valid_table, "live_mode": True},
        {**valid_table, "pane_timeframe": "15m"},
        {**valid_table, "playback_mode": "live"},
        {**valid_table, "replay_cursor_time": True},
        {**valid_table, "replay_cutoff_utc": cutoff + 300},
        {**valid_table, "replay_cutoff_utc": None},
        {**valid_table, "replay_cutoff_utc": True},
        {**valid_table, "as_of_time": None},
        {**valid_table, "as_of_time": cutoff + 1},
        {**valid_table, "as_of_time": True},
        {**valid_table, "position": "top_left"},
    ]
    # Row-level rejections
    bad_rows: list[dict[str, Any]] = [
        {**valid_row, "is_forming": True},
        {**valid_row, "bar_time": None},
        {**valid_row, "bar_close_time": None},
        {**valid_row, "bar_time": cutoff + 100, "bar_close_time": cutoff},
        {**valid_row, "bar_close_time": cutoff + 1},
        {**valid_row, "bar_close_time": True},
        {**valid_row, "bar_time": False},
        {**valid_row, "level": float("nan")},
        {**valid_row, "level": True},
        {**valid_row, "direction": "bear"},
    ]
    for r_bad in bad_rows:
        bad_tables.append({**valid_table, "rows": [r_bad]})

    for bad_tbl in bad_tables:
        filtered = _filter_outputs_at_cursor(
            {"lines": [line_item], "markers": [], "boxes": [], "tables": [bad_tbl]},
            cursor,
            pane=pane_ctx,
            contract_id="CON.F.US.MES.H26",
            expected_cutoff_utc=cutoff,
        )
        assert filtered["tables"] == []
        assert len(filtered["lines"]) == 1


async def test_trend_magic_mtf_cache_isolation_rma500_parity_and_corruption_isolation(
    tmp_path: Path,
) -> None:
    """Contract: MTF cache isolates distinct closed_limits & isolates corrupted TF rows.

    Defect caught: Cache key dropping closed_limit (shrinking 700-bar RMA(500) to 500-bar pane
    window) or failing the entire indicator with DataQualityError when one MTF row is CORRUPTED.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            start_ts = _ny_ts(2024, 12, 16, 18, 0)
            bars_15m = _build_session_bars(start_ts, 720, "15m", tf_sec=900, root_symbol="MES")
            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            cursor = bars_15m[-1].time
            ctx = app.state.chart_context_service
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor,
                    }
                ],
            )

            spec_rma500 = {
                "spec_version": "1.0",
                "indicator_id": "tm-rma-500",
                "name": "TM RMA 500",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 500,
                    "atr_smoothing": "rma",
                    "mtf_timeframes": ["45m", "15m"],
                },
            }
            spec_sma5 = {
                "spec_version": "1.0",
                "indicator_id": "tm-sma-5",
                "name": "TM SMA 5",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "atr_smoothing": "sma",
                    "mtf_timeframes": ["45m", "15m"],
                },
            }
            for s in (spec_rma500, spec_sma5):
                v = await ctx.validate_indicator(tier="rule_spec", rule_spec=s)
                p = await ctx.run_indicator_preview(
                    workspace_id="default",
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=s,
                    spec_digest=v["spec_digest"],
                )
                await ctx.apply_indicator(
                    workspace_id="default",
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=s,
                    spec_digest=v["spec_digest"],
                    preview_token=p["preview_token"],
                )

            listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            by_id = {ind["indicator_id"]: ind for ind in listed["indicators"]}

            # 1) RMA(500): pane line has 500 bars -> 1 point; MTF 15m row has 700 bars -> distinct!
            rma_line_pts = by_id["tm-rma-500"]["outputs"]["lines"][0]["points"]
            assert len(rma_line_pts) == 1
            rma_500_expected = trend_magic(
                bars_15m[-500:], cci_period=20, atr_period=500, atr_smoothing="rma"
            )[-1].value
            rma_700_expected = trend_magic(
                bars_15m[-700:], cci_period=20, atr_period=500, atr_smoothing="rma"
            )[-1].value
            assert rma_line_pts[-1]["value"] == pytest.approx(rma_500_expected, rel=1e-12)
            rma_rows = {
                r["timeframe"]: r for r in by_id["tm-rma-500"]["outputs"]["tables"][0]["rows"]
            }
            assert rma_rows["15m"]["level"] == pytest.approx(rma_700_expected, rel=1e-12)
            assert rma_rows["15m"]["level"] != pytest.approx(rma_500_expected, abs=1e-6)

            # 2) SMA(5) in same evaluation: 500-bar window matches pane line exactly (no cache mix)
            sma_line_pts = by_id["tm-sma-5"]["outputs"]["lines"][0]["points"]
            sma_500_expected = trend_magic(
                bars_15m[-500:], cci_period=20, atr_period=5, atr_smoothing="sma"
            )[-1].value
            sma_rows = {
                r["timeframe"]: r for r in by_id["tm-sma-5"]["outputs"]["tables"][0]["rows"]
            }
            assert sma_line_pts[-1]["value"] == pytest.approx(sma_500_expected, rel=1e-12)
            assert sma_rows["15m"]["level"] == pytest.approx(sma_500_expected, rel=1e-12)

            # 3) Per-TF corruption isolation: mark 45m CORRUPTED, 15m stays healthy
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "45m"),
                bars_15m[-10].time,
                bars_15m[-1].time + 900,
                status="CORRUPTED",
                quarantined_count=1,
            )
            listed_corrupt = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            by_id_c = {ind["indicator_id"]: ind for ind in listed_corrupt["indicators"]}
            c_rows = {
                r["timeframe"]: r for r in by_id_c["tm-sma-5"]["outputs"]["tables"][0]["rows"]
            }
            assert c_rows["45m"] == {
                "timeframe": "45m",
                "level": None,
                "is_bull": None,
                "direction": None,
                "bar_time": None,
                "bar_close_time": None,
                "is_forming": False,
                "status": "corrupted",
            }
            assert c_rows["15m"]["status"] == "ok"
            assert c_rows["15m"]["level"] == pytest.approx(sma_500_expected, rel=1e-12)
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_resolve_live_stream_timeframe_mapping() -> None:
    """Contract: resolve_live_stream_timeframe maps native & custom TFs without bar_aggregator.

    Defect caught: Returning '3m' or '30m' directly (absent from BarAggregator streams) or
    failing to pick the coarsest divisor in ('1h', '15m', '5m', '1m').
    """
    for native in ("1m", "5m", "15m", "45m", "1h", "135m", "4h", "405m", "1d"):
        assert resolve_live_stream_timeframe(native) == native
    assert resolve_live_stream_timeframe("d") == "1d"
    assert resolve_live_stream_timeframe("30m") == "15m"
    assert resolve_live_stream_timeframe("90m") == "15m"
    assert resolve_live_stream_timeframe("9m") == "1m"
    assert resolve_live_stream_timeframe("3m") == "1m"
    assert resolve_live_stream_timeframe("10m") == "5m"
    assert resolve_live_stream_timeframe("2h") == "1h"
    with pytest.raises(ValueError):
        resolve_live_stream_timeframe("99x")


def _build_session_bars_until(
    start_ts: int,
    end_exclusive_ts: int,
    tf: str,
    *,
    tf_sec: int,
    root_symbol: str = "MES",
    base_price: float = 5000.0,
) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    cur = start_ts
    idx = 0
    while cur < end_exclusive_ts:
        b_open, b_end = bucket_bounds(cur, tf, root_symbol=root_symbol)
        if b_end <= end_exclusive_ts and has_open_session_in_range(
            b_open, b_end, root_symbol=root_symbol
        ):
            op = base_price + (idx % 7) * 0.5
            cl = op + (1.5 if idx % 3 != 0 else -2.0)
            hi = max(op, cl) + 1.25
            lo = min(op, cl) - 1.25
            bars.append(_make_bar(b_open, op, hi, lo, cl, volume=100.0 + idx))
            idx += 1
        cur = max(b_end, b_open + tf_sec)
        if bucket_open_utc(cur, tf) == b_open:
            _, cur = bucket_bounds(cur, tf, root_symbol=root_symbol)
    return bars


def _resample_complete_405m(bars_15m: list[OHLCVBar]) -> list[OHLCVBar]:
    grouped: dict[int, list[OHLCVBar]] = {}
    for b in bars_15m:
        b_open, b_end = bucket_bounds(b.time, "405m", root_symbol="MES")
        grouped.setdefault(b_open, []).append(b)
    out: list[OHLCVBar] = []
    for b_open in sorted(grouped):
        b_open, b_end = bucket_bounds(b_open, "405m", root_symbol="MES")
        expected_cnt = 0
        probe = b_open
        while probe < b_end:
            p_open, p_end = bucket_bounds(probe, "15m", root_symbol="MES")
            if p_end <= b_end and has_open_session_in_range(p_open, p_end, root_symbol="MES"):
                expected_cnt += 1
            probe = p_end
        grp = grouped[b_open]
        if expected_cnt > 0 and len(grp) == expected_cnt:
            out.append(
                _make_bar(
                    b_open,
                    grp[0].open,
                    max(x.high for x in grp),
                    min(x.low for x in grp),
                    grp[-1].close,
                    sum(x.volume for x in grp),
                )
            )
    return out


async def _setup_live_tm_pane(
    ctx: ChartContextService,
    *,
    cid: str,
    pane_tf: str,
    mtf_timeframes: list[str],
    live_mode: bool = False,
    indicator_id: str = "tm-live-mtf",
    confirmation_timing: str = "on_bar_close",
) -> dict[str, Any]:
    spec = {
        "spec_version": "1.0",
        "indicator_id": indicator_id,
        "name": f"TM {indicator_id}",
        "mode": "live_indicator",
        "confirmation_timing": confirmation_timing,
        "repaint_allowed": confirmation_timing == "intrabar",
        "detection_rule": {
            "kind": "trend_magic",
            "cci_period": 3,
            "atr_period": 3,
            "mtf_timeframes": mtf_timeframes,
        },
    }
    await ctx.update_context(
        workspace_id="default",
        active_pane_id="pane-1",
        panes=[
            {
                "pane_id": "pane-1",
                "root_symbol": "MES",
                "contract_id": cid,
                "timeframe": pane_tf,
                "live_mode": live_mode,
                "playback_mode": "live",
                "replay_cursor_time": None,
            }
        ],
    )
    val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
    prev = await ctx.run_indicator_preview(
        workspace_id="default",
        pane_id="pane-1",
        tier="rule_spec",
        rule_spec=spec,
        spec_digest=val["spec_digest"],
    )
    await ctx.apply_indicator(
        workspace_id="default",
        pane_id="pane-1",
        tier="rule_spec",
        rule_spec=spec,
        spec_digest=val["spec_digest"],
        preview_token=prev["preview_token"],
    )
    return spec


async def test_trend_magic_mtf_live_reopen_1801_and_missing_close_stale_recovery(
    tmp_path: Path,
) -> None:
    """Contract: Healthy 18:01 ET reopen admits forming bar; missing 18:15 close marks stale.

    Defect caught: False staleness at 18:01 ET reopen (Case 3 against unclamped 18:00 ET), or
    admitting an 18:15 forming bar when 18:00-18:15 close is truly missing at 18:16 ET.
    """
    reopen_1801 = _ny_ts(2026, 12, 8, 18, 1)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    now_box = [reopen_1801]
    app, upstream, tg_client = _new_test_app(tmp_path, clock=lambda: now_box[0])
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            start_15m = _ny_ts(2026, 12, 6, 18, 0)
            bars_15m = _build_session_bars_until(
                start_15m, close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            # Tick at 18:00:30 ET creates live open bars for 15m and 405m at 18:00 ET
            tick_1800 = NormalizedTick(
                contract_id=cid,
                live_mode=False,
                timestamp_utc_sec=reopen_1800 + 30,
                price=5012.5,
                volume=15.0,
            )
            app.state.bar_aggregator.process_tick(
                tick_1800, now_utc=reopen_1801, root_symbol="MES"
            )
            ctx = app.state.chart_context_service
            await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="15m",
                mtf_timeframes=["405m", "15m"],
                confirmation_timing="intrabar",
            )
            listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            rows = {
                r["timeframe"]: r for r in listed["indicators"][0]["outputs"]["tables"][0]["rows"]
            }

            assert rows["15m"]["status"] == "ok"
            assert rows["15m"]["is_forming"] is True
            assert rows["15m"]["bar_time"] == reopen_1800

            assert rows["405m"]["status"] == "ok"
            assert rows["405m"]["is_forming"] is True
            assert rows["405m"]["bar_time"] == reopen_1800

            # Verify level against independent step_trend_magic fold + open bar
            open_15m = app.state.bar_aggregator.get_open_bar(cid, False, "15m")
            open_405m = app.state.bar_aggregator.get_open_bar(cid, False, "405m")
            assert open_15m is not None and open_405m is not None

            st_15m: TrendMagicState | None = None
            for b in bars_15m:
                st_15m, _ = step_trend_magic(st_15m, b, cci_period=3, atr_period=3)
            _, pt_15m = step_trend_magic(st_15m, open_15m, cci_period=3, atr_period=3)
            assert pt_15m is not None
            assert rows["15m"]["level"] == pytest.approx(pt_15m.value, rel=1e-12)

            bars_405m = _resample_complete_405m(bars_15m)
            st_405m: TrendMagicState | None = None
            for b in bars_405m:
                st_405m, _ = step_trend_magic(st_405m, b, cci_period=3, atr_period=3)
            _, pt_405m = step_trend_magic(st_405m, open_405m, cci_period=3, atr_period=3)
            assert pt_405m is not None
            assert rows["405m"]["level"] == pytest.approx(pt_405m.value, rel=1e-12)

            # Test 2: Advance clock to 18:16 ET with Parquet still only through 17:00 ET
            at_1816 = _ny_ts(2026, 12, 8, 18, 16)
            at_1815 = _ny_ts(2026, 12, 8, 18, 15)
            now_box[0] = at_1816
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1815 + 20,
                    price=5020.0,
                    volume=10.0,
                ),
                now_utc=at_1816,
                root_symbol="MES",
            )
            stale_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            stale_rows = {
                r["timeframe"]: r
                for r in stale_listed["indicators"][0]["outputs"]["tables"][0]["rows"]
            }
            assert stale_rows["15m"]["status"] == "stale"
            assert stale_rows["15m"]["is_forming"] is False
            assert stale_rows["15m"]["bar_close_time"] == close_1700

            # Persisting missing 18:00-18:15 15m bar recovers to ok + is_forming=True
            closed_1800 = _make_bar(reopen_1800, 5012.5, 5015.0, 5010.0, 5014.0, 25.0)
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                [closed_1800],
                root_symbol="MES",
            )
            rec_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            rec_rows = {
                r["timeframe"]: r
                for r in rec_listed["indicators"][0]["outputs"]["tables"][0]["rows"]
            }
            assert rec_rows["15m"]["status"] == "ok"
            assert rec_rows["15m"]["is_forming"] is True
            assert rec_rows["15m"]["bar_time"] == at_1815
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_positive_tick_skew_guard(tmp_path: Path) -> None:
    """Contract: Case 2 rejects 18:15 open bar at 18:14:59 ET and admits 18:00 open bar.

    Defect caught: Admitting a future-skewed open bar whose bar.time != bucket_open_utc(now).
    """
    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    at_1814_59 = reopen_1800 + 14 * 60 + 59
    at_1815 = reopen_1800 + 15 * 60
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    now_box = [at_1814_59]
    app, upstream, tg_client = _new_test_app(tmp_path, clock=lambda: now_box[0])
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            bars_15m = _build_session_bars_until(
                _ny_ts(2026, 12, 7, 18, 0), close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            # Skewed tick at 18:15:05 while system clock is 18:14:59 ET -> open bar has time=18:15
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1815 + 5,
                    price=5025.0,
                    volume=5.0,
                ),
                now_utc=at_1814_59,
                root_symbol="MES",
            )
            ctx = app.state.chart_context_service
            await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="15m",
                mtf_timeframes=["15m"],
                confirmation_timing="intrabar",
            )
            skew_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            skew_row = skew_listed["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert skew_row["is_forming"] is False
            assert skew_row["status"] == "ok"
            assert skew_row["bar_close_time"] == close_1700

            # Reset and ingest healthy 18:00 open tick at 18:14:59 ET -> admitted
            app.state.bar_aggregator.reset_contract(cid, False)
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1814_59 - 10,
                    price=5018.0,
                    volume=7.0,
                ),
                now_utc=at_1814_59,
                root_symbol="MES",
            )
            ok_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            ok_row = ok_listed["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert ok_row["is_forming"] is True
            assert ok_row["status"] == "ok"
            assert ok_row["bar_time"] == reopen_1800
            assert ok_row["bar_close_time"] == at_1815
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_assemble_custom_forming_bar_missing_tail_and_healthy_legs() -> None:
    """Contract: Custom 90m @ 18:50 ET rejects missing finalized leg even when source_open=None.

    Defect caught: Relying only on source_open presence instead of calendar-enumerating expected
    finalized source legs in [t_open, row_capture_utc].
    """
    t_1800 = _ny_ts(2026, 12, 8, 18, 0)
    t_1815 = _ny_ts(2026, 12, 8, 18, 15)
    t_1830 = _ny_ts(2026, 12, 8, 18, 30)
    at_1850 = _ny_ts(2026, 12, 8, 18, 50)

    leg_1800 = _make_bar(t_1800, 100.0, 105.0, 99.0, 104.0, 10.0)
    leg_1815 = _make_bar(t_1815, 104.0, 110.0, 102.0, 103.0, 12.0)
    leg_1830 = _make_bar(t_1830, 103.0, 107.0, 98.0, 106.0, 8.0)

    # Missing 18:15 & 18:30 legs with source_open=None -> must return None
    assert (
        assemble_custom_forming_bar(
            tf="90m",
            live_source_tf="15m",
            row_capture_utc=at_1850,
            root_symbol="MES",
            closed_source_bars=[leg_1800],
            source_open=None,
        )
        is None
    )

    # Healthy 3-leg (18:00, 18:15, 18:30) control with source_open=None -> admitted
    assembled = assemble_custom_forming_bar(
        tf="90m",
        live_source_tf="15m",
        row_capture_utc=at_1850,
        root_symbol="MES",
        closed_source_bars=[leg_1800, leg_1815, leg_1830],
        source_open=None,
    )
    assert assembled == OHLCVBar(
        time=t_1800,
        open=100.0,
        high=110.0,
        low=98.0,
        close=106.0,
        volume=30.0,
        is_closed=False,
    )


async def test_trend_magic_mtf_custom_30m_and_9m_forming_and_supersession(
    tmp_path: Path,
) -> None:
    """Contract: Custom 30m and 9m assemble live forming OHLCV and supersede on close.

    Defect caught: Failing to combine closed + forming live_source_tf legs for 30m/9m, or
    double-counting once finalized 30m bar lands in Parquet.
    """
    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    at_1815 = _ny_ts(2026, 12, 8, 18, 15)
    at_1820 = _ny_ts(2026, 12, 8, 18, 20)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    now_box = [at_1820]
    app, upstream, tg_client = _new_test_app(
        tmp_path,
        clock=lambda: now_box[0],
        agent_sandbox_runtime="disabled",
    )
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            start_hist = _ny_ts(2026, 12, 7, 18, 0)
            bars_30m = _build_session_bars_until(
                start_hist, close_1700, "30m", tf_sec=1800, root_symbol="MES"
            )
            bars_3m = _build_session_bars_until(
                start_hist, close_1700, "3m", tf_sec=180, root_symbol="MES"
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "30m"),
                bars_30m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "3m"),
                bars_3m,
                root_symbol="MES",
            )
            # 15m closed leg 100/120/95/118/10 at 18:00 ET
            closed_15m_leg = _make_bar(reopen_1800, 100.0, 120.0, 95.0, 118.0, 10.0)
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                [closed_15m_leg],
                root_symbol="MES",
            )
            # Forming 15m leg at 18:15 ET: 118/119/110/112/4 -> 30m forming = 100/120/95/112/14
            for ts_off, price, vol in (
                (at_1815 + 10, 118.0, 1.0),
                (at_1815 + 30, 119.0, 1.0),
                (at_1815 + 60, 110.0, 1.0),
                (at_1815 + 90, 112.0, 1.0),
            ):
                app.state.bar_aggregator.process_tick(
                    NormalizedTick(
                        contract_id=cid,
                        live_mode=False,
                        timestamp_utc_sec=ts_off,
                        price=price,
                        volume=vol,
                    ),
                    now_utc=at_1820,
                    root_symbol="MES",
                )

            ctx = app.state.chart_context_service
            await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="30m",
                mtf_timeframes=["30m"],
                indicator_id="tm-30m",
                confirmation_timing="intrabar",
            )
            listed_30m = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            row_30m = listed_30m["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert row_30m["is_forming"] is True
            assert row_30m["status"] == "ok"
            assert row_30m["bar_time"] == reopen_1800

            expected_30m_forming = _make_bar(
                reopen_1800, 100.0, 120.0, 95.0, 112.0, 14.0, is_closed=False
            )
            st_30m: TrendMagicState | None = None
            for b in bars_30m:
                st_30m, _ = step_trend_magic(st_30m, b, cci_period=3, atr_period=3)
            _, pt_30m_forming = step_trend_magic(
                st_30m, expected_30m_forming, cci_period=3, atr_period=3
            )
            assert pt_30m_forming is not None
            assert row_30m["level"] == pytest.approx(pt_30m_forming.value, rel=1e-12)

            # Finalized supersession: persist 18:00-18:30 30m bar & advance clock to 18:31 ET
            at_1830 = _ny_ts(2026, 12, 8, 18, 30)
            now_box[0] = at_1830 + 60
            finalized_30m = _make_bar(reopen_1800, 100.0, 125.0, 94.0, 122.0, 20.0)
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "30m"),
                [finalized_30m],
                root_symbol="MES",
            )
            sup_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            sup_row = sup_listed["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert sup_row["is_forming"] is False
            assert sup_row["bar_time"] == reopen_1800
            assert sup_row["bar_close_time"] == at_1830
            _, pt_30m_closed = step_trend_magic(
                st_30m, finalized_30m, cci_period=3, atr_period=3
            )
            assert pt_30m_closed is not None
            assert sup_row["level"] == pytest.approx(pt_30m_closed.value, rel=1e-12)

            # Custom 9m using 1m closed legs [18:00, 18:01, 18:02] + 18:03 1m open bar
            at_1803_30 = reopen_1800 + 3 * 60 + 30
            now_box[0] = at_1803_30
            app.state.bar_aggregator.reset_contract(cid, False)
            closed_1m_legs = [
                _make_bar(reopen_1800, 5010.0, 5014.0, 5008.0, 5012.0, 5.0),
                _make_bar(reopen_1800 + 60, 5012.0, 5016.0, 5011.0, 5015.0, 6.0),
                _make_bar(reopen_1800 + 120, 5015.0, 5017.0, 5009.0, 5011.0, 4.0),
            ]
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "1m"),
                closed_1m_legs,
                root_symbol="MES",
            )
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=reopen_1800 + 185,
                    price=5019.0,
                    volume=3.0,
                ),
                now_utc=at_1803_30,
                root_symbol="MES",
            )
            await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="3m",
                mtf_timeframes=["9m"],
                indicator_id="tm-9m",
                confirmation_timing="intrabar",
            )
            listed_9m = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            by_id_9m = {ind["indicator_id"]: ind for ind in listed_9m["indicators"]}
            row_9m = by_id_9m["tm-9m"]["outputs"]["tables"][0]["rows"][0]
            assert row_9m["is_forming"] is True
            assert row_9m["status"] == "ok"
            assert row_9m["bar_time"] == reopen_1800
            assert row_9m["bar_close_time"] == reopen_1800 + 9 * 60

            # Group 3m closed bars by 9m calendar bucket (including 16:57-17:00 clamped close)
            grouped_9m: dict[int, list[OHLCVBar]] = {}
            for b in bars_3m:
                b_open, _ = bucket_bounds(b.time, "9m", root_symbol="MES")
                grouped_9m.setdefault(b_open, []).append(b)
            bars_9m_closed = [
                _make_bar(
                    b_open,
                    grp[0].open,
                    max(x.high for x in grp),
                    min(x.low for x in grp),
                    grp[-1].close,
                    sum(x.volume for x in grp),
                )
                for b_open, grp in sorted(grouped_9m.items())
            ]
            st_9m: TrendMagicState | None = None
            for b in bars_9m_closed:
                st_9m, _ = step_trend_magic(st_9m, b, cci_period=3, atr_period=3)
            forming_9m = _make_bar(
                reopen_1800, 5010.0, 5019.0, 5008.0, 5019.0, 18.0, is_closed=False
            )
            _, pt_9m = step_trend_magic(st_9m, forming_9m, cci_period=3, atr_period=3)
            assert pt_9m is not None
            assert row_9m["level"] == pytest.approx(pt_9m.value, rel=1e-12)
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_provisional_updates_mode_isolation_and_absent_provider(
    tmp_path: Path,
) -> None:
    """Contract: Consecutive ticks update MTF row only; live/sim/replay & absent provider isolate.

    Defect caught: Mutating committed pane line during provisional ticks, leaking live vs sim open
    bars, consulting open_bar_provider in Replay, or crashing when open_bar_provider is None.
    """
    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    at_1805 = _ny_ts(2026, 12, 8, 18, 5)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    now_box = [at_1805]
    app, upstream, tg_client = _new_test_app(tmp_path, clock=lambda: now_box[0])
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            bars_15m = _build_session_bars_until(
                _ny_ts(2026, 12, 7, 18, 0), close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", True, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )

            ctx = app.state.chart_context_service
            spec = await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="15m",
                mtf_timeframes=["15m"],
                live_mode=False,
                confirmation_timing="intrabar",
            )

            # Tick 1 (sim live_mode=False)
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=reopen_1800 + 30,
                    price=5010.0,
                    volume=5.0,
                ),
                now_utc=at_1805,
                root_symbol="MES",
            )
            res_1 = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            ind_1 = res_1["indicators"][0]
            row_1 = ind_1["outputs"]["tables"][0]["rows"][0]
            pane_pts_1 = ind_1["outputs"]["lines"][0]["points"]
            assert row_1["is_forming"] is True

            # Tick 2 (sim live_mode=False, Parquet fixed) -> MTF level updates, pane line identical
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=reopen_1800 + 90,
                    price=5060.0,
                    volume=5.0,
                ),
                now_utc=at_1805,
                root_symbol="MES",
            )
            res_2 = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            ind_2 = res_2["indicators"][0]
            row_2 = ind_2["outputs"]["tables"][0]["rows"][0]
            assert row_2["is_forming"] is True
            assert row_2["level"] != pytest.approx(row_1["level"], abs=1e-4)
            assert ind_2["outputs"]["lines"][0]["points"][:-1] == pane_pts_1[:-1]

            # Feed radical tick on live_mode=True -> sim pane stays isolated at row_2
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=True,
                    timestamp_utc_sec=reopen_1800 + 120,
                    price=9000.0,
                    volume=5.0,
                ),
                now_utc=at_1805,
                root_symbol="MES",
            )
            sim_after = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            assert sim_after["indicators"][0]["outputs"]["tables"][0]["rows"][0] == row_2

            # Evaluate a live_mode=True pane -> reflects 9000.0 open bar, isolated from sim
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-2",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "live",
                        "replay_cursor_time": None,
                    },
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": True,
                        "playback_mode": "live",
                        "replay_cursor_time": None,
                    },
                ],
            )
            live_val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            live_prev = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-2",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=live_val["spec_digest"],
            )
            live_row = live_prev["tables"][0]["rows"][0]
            assert live_row["is_forming"] is True
            assert live_row["level"] != pytest.approx(row_2["level"], abs=1e-4)

            # Replay mode on pane-1 never consults open_bar_provider
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": bars_15m[-1].time,
                    }
                ],
            )
            replay_listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            replay_row = replay_listed["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert replay_row["is_forming"] is False
            assert replay_row["bar_close_time"] == close_1700

            # Absent open_bar_provider falls back gracefully to closed Parquet bars
            fallback_ctx = ChartContextService(
                app.state.settings,
                parquet_store=app.state.parquet_store,
                sqlite_store=app.state.sqlite_store,
                command_service=app.state.command_service,
                clock=lambda: now_box[0],
                open_bar_provider=None,
            )
            fb_spec = {**spec, "indicator_id": "tm-live-fallback"}
            await fallback_ctx.update_context(
                workspace_id="fallback",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "live",
                        "replay_cursor_time": None,
                    }
                ],
            )
            fb_val = await fallback_ctx.validate_indicator(tier="rule_spec", rule_spec=fb_spec)
            fb_prev = await fallback_ctx.run_indicator_preview(
                workspace_id="fallback",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=fb_spec,
                spec_digest=fb_val["spec_digest"],
            )
            fb_row = fb_prev["tables"][0]["rows"][0]
            assert fb_row["status"] == "ok"
            assert fb_row["is_forming"] is False
            assert fb_row["bar_close_time"] == close_1700
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def _percentile(samples_ms: list[float], pct: float) -> float:
    ordered = sorted(samples_ms)
    if not ordered:
        return 0.0
    idx = min(len(ordered) - 1, max(0, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return ordered[idx]


def _latency_stats(samples_ms: list[float]) -> tuple[float, float]:
    """Return (median_ms, p95_ms) to keep regressions detectable under Windows jitter."""
    return _percentile(samples_ms, 50.0), _percentile(samples_ms, 95.0)


async def test_trend_magic_mtf_val001_capability_only_and_benchmark(tmp_path: Path) -> None:
    """Contract: VAL-001 hidden-path zero-read gate, lock-free I/O revalidation, and 4/8-row p95.

    Defect caught: Hidden endpoints (GET /context, PUT /context, DELETE, WS broadcast, or
    include_mtf_table=false GET /indicators & POST /apply) reading MTF Parquet datasets, holding
    _workspace_lock across Parquet I/O, returning stale pre-mutation state after lock-free I/O,
    or exceeding 150ms (4-row) / 300ms (8-row) / 120ms lock-hold budgets.
    """
    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    at_1820 = _ny_ts(2026, 12, 8, 18, 20)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    start_hist = _ny_ts(2026, 11, 10, 18, 0)
    now_box = [at_1820]
    app, upstream, tg_client = _new_test_app(
        tmp_path,
        clock=lambda: now_box[0],
        agent_sandbox_runtime="disabled",
    )
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            bars_1d = _build_session_bars(
                _ny_ts(2026, 10, 1, 18, 0), 30, "1d", tf_sec=86400, root_symbol="MES"
            )
            bars_4h = _build_session_bars_until(
                start_hist, close_1700, "4h", tf_sec=14400, root_symbol="MES"
            )
            bars_1h = _build_session_bars_until(
                start_hist, close_1700, "1h", tf_sec=3600, root_symbol="MES"
            )
            bars_15m = _build_session_bars_until(
                _ny_ts(2026, 12, 1, 18, 0), close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            bars_5m = _build_session_bars_until(
                _ny_ts(2026, 12, 4, 18, 0), close_1700, "5m", tf_sec=300, root_symbol="MES"
            )
            bars_1m = _build_session_bars(
                reopen_1800 - 30 * 60, 20, "1m", tf_sec=60, root_symbol="MES"
            )
            for tf, dataset_bars in (
                ("1d", bars_1d),
                ("4h", bars_4h),
                ("1h", bars_1h),
                ("15m", bars_15m),
                ("5m", bars_5m),
                ("1m", bars_1m),
            ):
                await app.state.parquet_store.upsert_bars(
                    StorageDatasetKey("topstepx", False, cid, tf),
                    dataset_bars,
                    root_symbol="MES",
                )
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1820 - 30,
                    price=5012.5,
                    volume=5.0,
                ),
                now_utc=at_1820,
                root_symbol="MES",
            )

            # Instrument Parquet reads, workspace lock holds, and WS indicator broadcasts.
            read_tfs: list[str] = []
            orig_read_bars = app.state.parquet_store.read_bars
            on_read_hook: list[Callable[[str], Any] | None] = [None]

            async def _spied_read_bars(key: StorageDatasetKey, *args: Any, **kwargs: Any) -> Any:
                read_tfs.append(key.timeframe)
                hook = on_read_hook[0]
                if hook is not None:
                    res = hook(key.timeframe)
                    if asyncio.iscoroutine(res):
                        await res
                return await orig_read_bars(key, *args, **kwargs)

            app.state.parquet_store.read_bars = _spied_read_bars

            ctx = app.state.chart_context_service
            lock_holds_ms: list[float] = []
            orig_workspace_lock = ctx._workspace_lock

            class _TimedLock:
                def __init__(self, inner: asyncio.Lock) -> None:
                    self._inner = inner
                    self._entered = 0.0

                async def __aenter__(self) -> None:
                    await self._inner.acquire()
                    self._entered = time.perf_counter()

                async def __aexit__(self, *exc_info: Any) -> None:
                    elapsed = (time.perf_counter() - self._entered) * 1000.0
                    lock_holds_ms.append(elapsed)
                    self._inner.release()

            def _spied_workspace_lock(ws_id: str) -> Any:
                return _TimedLock(orig_workspace_lock(ws_id))

            ctx._workspace_lock = _spied_workspace_lock

            ws_indicator_events: list[dict[str, Any]] = []
            if app.state.ws_broadcaster is not None:
                orig_pub = app.state.ws_broadcaster.publish_agent_indicators_update

                def _spied_pub(payload: dict[str, Any]) -> None:
                    ws_indicator_events.append(copy.deepcopy(payload))
                    orig_pub(payload)

                app.state.ws_broadcaster.publish_agent_indicators_update = _spied_pub

            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi, base_url="http://127.0.0.1:8000"
            ) as client:
                login_resp = await client.post(
                    "/api/auth/login",
                    json={"password": "trend-magic-mtf-test-password-123"},
                )
                assert login_resp.status_code == 200
                csrf = {"X-CSRF-Token": str(login_resp.json()["csrf_token"])}

                pane1_cfg = {
                    "pane_id": "pane-1",
                    "root_symbol": "MES",
                    "contract_id": cid,
                    "timeframe": "5m",
                    "live_mode": False,
                    "playback_mode": "live",
                    "replay_cursor_time": None,
                }
                pane2_cfg = {
                    "pane_id": "pane-2",
                    "root_symbol": "MES",
                    "contract_id": cid,
                    "timeframe": "15m",
                    "live_mode": False,
                    "playback_mode": "live",
                    "replay_cursor_time": None,
                }
                put_resp = await client.put(
                    "/api/agent/context",
                    headers=csrf,
                    json={
                        "workspace_id": "default",
                        "active_pane_id": "pane-1",
                        "panes": [pane1_cfg, pane2_cfg],
                    },
                )
                assert put_resp.status_code == 200

                async def _apply_tm(
                    pane_id: str,
                    indicator_id: str,
                    mtf_timeframes: list[str],
                    *,
                    show_mtf_table: bool = True,
                    include_mtf_table: bool = False,
                ) -> tuple[dict[str, Any], str, float, int]:
                    spec = {
                        "spec_version": "1.0",
                        "indicator_id": indicator_id,
                        "name": f"TM {indicator_id}",
                        "mode": "live_indicator",
                        "confirmation_timing": "on_bar_close",
                        "repaint_allowed": False,
                        "detection_rule": {
                            "kind": "trend_magic",
                            "cci_period": 3,
                            "atr_period": 3,
                            "show_mtf_table": show_mtf_table,
                            "mtf_timeframes": mtf_timeframes,
                        },
                    }
                    v = await client.post(
                        "/api/agent/indicators/validate",
                        headers=csrf,
                        json={"tier": "rule_spec", "rule_spec": spec},
                    )
                    assert v.status_code == 200
                    digest = v.json()["spec_digest"]
                    p = await client.post(
                        "/api/agent/indicators/preview",
                        headers=csrf,
                        json={
                            "workspace_id": "default",
                            "pane_id": pane_id,
                            "tier": "rule_spec",
                            "rule_spec": spec,
                            "spec_digest": digest,
                        },
                    )
                    assert p.status_code == 200
                    read_tfs.clear()
                    t_apply_0 = time.perf_counter()
                    a = await client.post(
                        "/api/agent/indicators/apply",
                        headers=csrf,
                        json={
                            "workspace_id": "default",
                            "pane_id": pane_id,
                            "tier": "rule_spec",
                            "rule_spec": spec,
                            "spec_digest": digest,
                            "preview_token": p.json()["preview_token"],
                            "include_mtf_table": include_mtf_table,
                        },
                    )
                    apply_ms = (time.perf_counter() - t_apply_0) * 1000.0
                    apply_reads = len(read_tfs)
                    assert a.status_code == 200
                    return a.json(), digest, apply_ms, apply_reads

                async def _bench_http(
                    fn: Any, *, warmup: int = 5, iters: int = 25
                ) -> tuple[float, float, int]:
                    for _ in range(warmup):
                        await fn()
                    read_tfs.clear()
                    times: list[float] = []
                    for _ in range(iters):
                        t0 = time.perf_counter()
                        await fn()
                        times.append((time.perf_counter() - t0) * 1000.0)
                    med_ms, p95_ms = _latency_stats(times)
                    return med_ms, p95_ms, len(read_tfs)

                async def _bench_apply_and_delete_pair(
                    *, warmup: int = 4, iters: int = 20
                ) -> tuple[
                    tuple[float, float],
                    int,
                    tuple[float, float],
                    int,
                    tuple[float, float],
                    int,
                    tuple[float, float],
                    int,
                ]:
                    base_apply_times: list[float] = []
                    mtf_apply_times: list[float] = []
                    base_del_times: list[float] = []
                    mtf_del_times: list[float] = []
                    max_base_apply_reads = 0
                    max_mtf_apply_reads = 0
                    max_base_del_reads = 0
                    max_mtf_del_reads = 0
                    for i in range(warmup + iters):
                        for is_mtf in (False, True):
                            ind_id = f"tm-val-bench-{'mtf' if is_mtf else 'base'}-{i}"
                            _, _, a_ms, a_reads = await _apply_tm(
                                "pane-1",
                                ind_id,
                                tfs_8,
                                show_mtf_table=is_mtf,
                                include_mtf_table=False,
                            )
                            read_tfs.clear()
                            t_del_0 = time.perf_counter()
                            del_resp = await client.delete(
                                f"/api/agent/indicators/{ind_id}?pane_id=pane-1", headers=csrf
                            )
                            d_ms = (time.perf_counter() - t_del_0) * 1000.0
                            assert del_resp.status_code == 200
                            d_reads = len(read_tfs)
                            if i >= warmup:
                                if is_mtf:
                                    mtf_apply_times.append(a_ms)
                                    mtf_del_times.append(d_ms)
                                    max_mtf_apply_reads = max(max_mtf_apply_reads, a_reads)
                                    max_mtf_del_reads = max(max_mtf_del_reads, d_reads)
                                else:
                                    base_apply_times.append(a_ms)
                                    base_del_times.append(d_ms)
                                    max_base_apply_reads = max(max_base_apply_reads, a_reads)
                                    max_base_del_reads = max(max_base_del_reads, d_reads)
                    return (
                        _latency_stats(base_apply_times),
                        max_base_apply_reads,
                        _latency_stats(base_del_times),
                        max_base_del_reads,
                        _latency_stats(mtf_apply_times),
                        max_mtf_apply_reads,
                        _latency_stats(mtf_del_times),
                        max_mtf_del_reads,
                    )

                # 1) Hidden-path baseline (show_mtf_table=False) vs 8-row visible spec
                tfs_8 = ["1d", "4h", "405m", "135m", "45m", "30m", "15m", "5m"]
                tfs_4 = ["405m", "135m", "45m", "15m"]

                (
                    (base_apply_med, base_apply_p95),
                    base_apply_reads,
                    (base_del_med, base_del_p95),
                    base_del_reads,
                    (app_hidden_med, app_hidden_p95),
                    app_hidden_reads,
                    (mtf_del_med, mtf_del_p95),
                    mtf_del_reads,
                ) = await _bench_apply_and_delete_pair()

                base_apply_res, _, _, _ = await _apply_tm(
                    "pane-1",
                    "tm-val-hidden-base",
                    tfs_8,
                    show_mtf_table=False,
                    include_mtf_table=False,
                )
                assert "tables" not in base_apply_res["outputs"]
                assert base_apply_res["mtf_table_spec"]["eligible"] is False

                list_hidden_url = (
                    "/api/agent/indicators?pane_id=pane-1&include_mtf_table=false"
                )
                list_visible_url = (
                    "/api/agent/indicators?pane_id=pane-1&include_mtf_table=true"
                )
                list_visible_p2_url = (
                    "/api/agent/indicators?pane_id=pane-2&include_mtf_table=true"
                )
                put_ctx_body = {
                    "workspace_id": "default",
                    "active_pane_id": "pane-1",
                    "panes": [pane1_cfg, pane2_cfg],
                }

                base_list_med, base_list_p95, base_list_reads = await _bench_http(
                    lambda: client.get(list_hidden_url)
                )
                base_ctx_med, base_ctx_p95, base_ctx_reads = await _bench_http(
                    lambda: client.get("/api/agent/context?pane_id=pane-1")
                )
                base_put_med, base_put_p95, base_put_reads = await _bench_http(
                    lambda: client.put("/api/agent/context", headers=csrf, json=put_ctx_body)
                )
                del_base = await client.delete(
                    "/api/agent/indicators/tm-val-hidden-base?pane_id=pane-1", headers=csrf
                )
                assert del_base.status_code == 200

                # Apply 8-row show_mtf_table=True with include_mtf_table=False (frontend path)
                ws_indicator_events.clear()
                app_hidden_res, _, _, _ = await _apply_tm(
                    "pane-1", "tm-val-8", tfs_8, show_mtf_table=True, include_mtf_table=False
                )
                assert "tables" not in app_hidden_res["outputs"]
                assert app_hidden_res["mtf_table_spec"] == {
                    "eligible": True,
                    "default_position": "top_right",
                    "timeframes": tfs_8,
                }
                assert ws_indicator_events
                ws_last = ws_indicator_events[-1]["indicators"][0]
                assert "tables" not in ws_last["outputs"]
                assert ws_last["mtf_table_spec"]["eligible"] is True

                mtf_list_med, mtf_list_p95, mtf_list_reads = await _bench_http(
                    lambda: client.get(list_hidden_url)
                )
                mtf_ctx_med, mtf_ctx_p95, mtf_ctx_reads = await _bench_http(
                    lambda: client.get("/api/agent/context?pane_id=pane-1")
                )
                mtf_put_med, mtf_put_p95, mtf_put_reads = await _bench_http(
                    lambda: client.put("/api/agent/context", headers=csrf, json=put_ctx_body)
                )

                list_hidden_resp = await client.get(list_hidden_url)
                assert list_hidden_resp.status_code == 200
                list_hidden_ind = list_hidden_resp.json()["indicators"][0]
                assert "tables" not in list_hidden_ind["outputs"]
                assert list_hidden_ind["mtf_table_spec"]["eligible"] is True

                ctx_resp = await client.get("/api/agent/context?pane_id=pane-1")
                assert ctx_resp.status_code == 200
                ctx_ind = ctx_resp.json()["active_indicators"][0]
                assert "tables" not in ctx_ind["outputs"]
                assert ctx_ind["mtf_table_spec"]["eligible"] is True

                # Latency budgets: preserve strict POSIX targets while applying explicit,
                # bounded tolerance on win32 to absorb CPU scheduling jitter without masking
                # gross performance regressions.
                is_win = sys.platform == "win32"
                hidden_med_delta_limit = 25.0 if is_win else 5.0
                hidden_p95_delta_limit = 100.0 if is_win else 25.0
                row4_med_limit = 450.0 if is_win else 150.0
                row4_p95_limit = 900.0 if is_win else 300.0
                row8_med_limit = 900.0 if is_win else 300.0
                row8_p95_limit = 1800.0 if is_win else 600.0
                lock_med_limit = 360.0 if is_win else 120.0
                lock_p95_limit = 720.0 if is_win else 240.0

                # Functional invariant: zero extra Parquet reads on hidden paths.
                del_extra_reads = mtf_del_reads - base_del_reads
                assert mtf_list_reads - base_list_reads == 0
                assert mtf_ctx_reads - base_ctx_reads == 0
                assert mtf_put_reads == 0 and base_put_reads == 0
                assert app_hidden_reads - base_apply_reads == 0
                assert del_extra_reads == 0
                assert app_hidden_reads <= 2  # only pane bars/coverage read, 0 off-pane MTF reads

                # Wall-clock latency regression checks for hidden paths.
                assert mtf_list_med - base_list_med <= hidden_med_delta_limit
                assert mtf_ctx_med - base_ctx_med <= hidden_med_delta_limit
                assert mtf_put_med - base_put_med <= hidden_med_delta_limit
                assert app_hidden_med - base_apply_med <= hidden_med_delta_limit
                assert mtf_del_med - base_del_med <= hidden_med_delta_limit
                assert mtf_list_p95 - base_list_p95 <= hidden_p95_delta_limit
                assert mtf_ctx_p95 - base_ctx_p95 <= hidden_p95_delta_limit
                assert mtf_put_p95 - base_put_p95 <= hidden_p95_delta_limit
                assert app_hidden_p95 - base_apply_p95 <= hidden_p95_delta_limit
                assert mtf_del_p95 - base_del_p95 <= hidden_p95_delta_limit

                del_mtf = await client.delete(
                    "/api/agent/indicators/tm-val-8?pane_id=pane-1", headers=csrf
                )
                assert del_mtf.status_code == 200

                # 2) Active-row writer VAL-001 benchmark: 4-row (1-pane & 2-pane)
                await _apply_tm(
                    "pane-1", "tm-4-p1", tfs_4, show_mtf_table=True, include_mtf_table=False
                )
                await _apply_tm(
                    "pane-2", "tm-4-p2", tfs_4, show_mtf_table=True, include_mtf_table=False
                )

                lock_holds_ms.clear()
                med_4_1pane, p95_4_1pane, _ = await _bench_http(
                    lambda: client.get(list_visible_url)
                )
                lock_4_1pane_med, lock_4_1pane_p95 = _latency_stats(lock_holds_ms)
                r4 = (await client.get(list_visible_url)).json()
                assert len(r4["indicators"][0]["outputs"]["tables"][0]["rows"]) == 4

                lock_holds_ms.clear()
                med_4_2pane, p95_4_2pane, _ = await _bench_http(
                    lambda: asyncio.gather(
                        client.get(list_visible_url),
                        client.get(list_visible_p2_url),
                    ),
                    iters=15,
                )
                lock_4_2pane_med, lock_4_2pane_p95 = _latency_stats(lock_holds_ms)

                # Wall-clock latency regression checks for 4-row MTF table.
                assert med_4_1pane <= row4_med_limit
                assert med_4_2pane <= row4_med_limit
                assert lock_4_1pane_med <= lock_med_limit
                assert lock_4_2pane_med <= lock_med_limit
                assert p95_4_1pane <= row4_p95_limit
                assert p95_4_2pane <= row4_p95_limit
                assert lock_4_1pane_p95 <= lock_p95_limit
                assert lock_4_2pane_p95 <= lock_p95_limit

                await client.delete("/api/agent/indicators/tm-4-p1?pane_id=pane-1", headers=csrf)
                await client.delete("/api/agent/indicators/tm-4-p2?pane_id=pane-2", headers=csrf)

                # 3) Active-row writer VAL-001 benchmark: 8-row (1-pane & 2-pane)
                await _apply_tm(
                    "pane-1", "tm-8-p1", tfs_8, show_mtf_table=True, include_mtf_table=False
                )
                await _apply_tm(
                    "pane-2", "tm-8-p2", tfs_8, show_mtf_table=True, include_mtf_table=False
                )

                lock_holds_ms.clear()
                med_8_1pane, p95_8_1pane, _ = await _bench_http(
                    lambda: client.get(list_visible_url)
                )
                lock_8_1pane_med, lock_8_1pane_p95 = _latency_stats(lock_holds_ms)
                r8 = (await client.get(list_visible_url)).json()
                assert len(r8["indicators"][0]["outputs"]["tables"][0]["rows"]) == 8

                lock_holds_ms.clear()
                med_8_2pane, p95_8_2pane, _ = await _bench_http(
                    lambda: asyncio.gather(
                        client.get(list_visible_url),
                        client.get(list_visible_p2_url),
                    ),
                    iters=15,
                )
                lock_8_2pane_med, lock_8_2pane_p95 = _latency_stats(lock_holds_ms)

                # Wall-clock latency regression checks for 8-row MTF table.
                assert med_8_1pane <= row8_med_limit
                assert med_8_2pane <= row8_med_limit
                assert lock_8_1pane_med <= lock_med_limit
                assert lock_8_2pane_med <= lock_med_limit
                assert p95_8_1pane <= row8_p95_limit
                assert p95_8_2pane <= row8_p95_limit
                assert lock_8_1pane_p95 <= lock_p95_limit
                assert lock_8_2pane_p95 <= lock_p95_limit

                # 4) Lock-free revalidation: mutate context mid-I/O and verify retry returns new rev
                triggered_mutation = False

                async def _mid_io_mutate(tf: str) -> None:
                    nonlocal triggered_mutation
                    if not triggered_mutation and tf == "1d":
                        triggered_mutation = True
                        panes_mut = [
                            {
                                **pane1_cfg,
                                "visible_time_range": {
                                    "from": close_1700 - 3600,
                                    "to": close_1700,
                                },
                            },
                            pane2_cfg,
                        ]
                        await ctx.update_context(
                            workspace_id="default",
                            active_pane_id="pane-1",
                            panes=panes_mut,
                        )

                ctx._mtf_closed_bar_cache.clear()
                on_read_hook[0] = _mid_io_mutate
                ctx_before = await ctx.get_chart_context(
                    workspace_id="default", pane_id="pane-1"
                )
                rev_before = ctx_before["context_revision"]
                reval_res = await ctx.list_indicators(
                    workspace_id="default", pane_id="pane-1", include_mtf_table=True
                )
                on_read_hook[0] = None
                assert triggered_mutation is True
                assert reval_res["context_revision"] == rev_before + 1

                hidden_reads_summary = (
                    f"list:{mtf_list_reads - base_list_reads},"
                    f"ctx:{mtf_ctx_reads - base_ctx_reads},"
                    f"put:{mtf_put_reads},"
                    f"apply:{app_hidden_reads - base_apply_reads},"
                    f"del:{del_extra_reads}"
                )
                hidden_delta_summary = (
                    f"list:{mtf_list_med - base_list_med:.2f},"
                    f"ctx:{mtf_ctx_med - base_ctx_med:.2f},"
                    f"put:{mtf_put_med - base_put_med:.2f},"
                    f"del:{mtf_del_med - base_del_med:.2f},"
                    f"apply:{app_hidden_med - base_apply_med:.2f}"
                )
                print(
                    f"\nVAL-001 metrics: "
                    f"hidden_extra_reads={{{hidden_reads_summary}}}, "
                    f"hidden_med_delta_ms={{{hidden_delta_summary}}}, "
                    f"4row_p95_ms={{1pane:{p95_4_1pane:.2f},2pane:{p95_4_2pane:.2f}}}, "
                    f"4row_lock_p95_ms={{1pane:{lock_4_1pane_p95:.2f},"
                    f"2pane:{lock_4_2pane_p95:.2f}}}, "
                    f"8row_p95_ms={{1pane:{p95_8_1pane:.2f},2pane:{p95_8_2pane:.2f}}}, "
                    f"8row_lock_p95_ms={{1pane:{lock_8_1pane_p95:.2f},"
                    f"2pane:{lock_8_2pane_p95:.2f}}}"
                )
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_replay_45m_ignores_future_15m_after_cutoff(
    tmp_path: Path,
) -> None:
    """Contract: Replay MTF evaluation never probes source_tf beyond replay_cutoff_utc.

    Defect caught: Unbounded end_ts=None probe detecting future 15m bars past replay_cutoff_utc
    and skipping valid stored 45m target bars (turning an ok 45m row into no_data).
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            start_45m = _ny_ts(2025, 1, 16, 18, 0)
            bars_45m = _build_session_bars(start_45m, 40, "45m", tf_sec=2700, root_symbol="MES")
            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "45m"),
                bars_45m,
                root_symbol="MES",
            )

            cursor = bars_45m[30].time
            ctx = app.state.chart_context_service
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "45m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": cursor,
                    }
                ],
            )
            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-replay-45m",
                "name": "TM Replay 45m",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "atr_smoothing": "sma",
                    "mtf_timeframes": ["45m"],
                },
            }
            v = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            p = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
                preview_token=p["preview_token"],
            )

            before_list = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_before = before_list["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert row_before["timeframe"] == "45m"
            assert row_before["status"] == "ok"
            replay_cutoff_utc = int(before_list["replay_cutoff_utc"])

            # Insert a single 15m bar strictly AFTER replay_cutoff_utc (15m was empty before)
            future_15m_time = replay_cutoff_utc + 900
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                [
                    OHLCVBar(
                        time=future_15m_time,
                        open=5100.0,
                        high=5105.0,
                        low=5095.0,
                        close=5102.0,
                        volume=50.0,
                        is_closed=True,
                    )
                ],
                root_symbol="MES",
            )

            after_list = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_after = after_list["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert row_after == row_before

            # Also insert a straddling 15m bar whose open equals replay_cutoff_utc
            # (closes at replay_cutoff_utc + 900): must still fall back to 45m target bars
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                [
                    OHLCVBar(
                        time=replay_cutoff_utc,
                        open=5150.0,
                        high=5155.0,
                        low=5145.0,
                        close=5152.0,
                        volume=60.0,
                        is_closed=True,
                    )
                ],
                root_symbol="MES",
            )
            after_straddle = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_straddle = after_straddle["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert row_straddle == row_before
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_compute_mtf_missing_bucket_count_1m_31day_gap_fast() -> None:
    """Contract: _compute_mtf_missing_bucket_count exits on first gap in O(1) (< 50ms for 31d 1m).

    Defect caught: Walking every minute of a 31-day 1m gap synchronously on the event loop (~0.79s).
    """
    t0 = _ny_ts(2026, 10, 1, 18, 0)
    t1 = _ny_ts(2026, 11, 2, 18, 0)
    bars = [
        OHLCVBar(
            time=t0,
            open=5000.0,
            high=5001.0,
            low=4999.0,
            close=5000.5,
            volume=10.0,
            is_closed=True,
        ),
        OHLCVBar(
            time=t1,
            open=5010.0,
            high=5011.0,
            low=5009.0,
            close=5010.5,
            volume=10.0,
            is_closed=True,
        ),
    ]
    t_start = time.perf_counter()
    missing = ChartContextService._compute_mtf_missing_bucket_count(
        bars,
        timeframe="1m",
        root_symbol="MES",
        expected_closed_end_utc=t1 + 60,
    )
    elapsed_ms = (time.perf_counter() - t_start) * 1000.0
    assert missing >= 1
    assert elapsed_ms < 50.0


async def test_list_indicators_remains_lock_free_across_concurrent_revisions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: list_indicators never holds _workspace_lock during Parquet I/O on any attempt.

    Defect caught: Final retry attempt falling back to _evaluate_active_indicators_for_pane
    under _workspace_lock and blocking context mutations across MTF Parquet reads.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            start_15m = _ny_ts(2025, 1, 16, 18, 0)
            bars_15m = _build_session_bars(start_15m, 120, "15m", tf_sec=900, root_symbol="MES")
            bars_5m = _build_session_bars(start_15m, 360, "5m", tf_sec=300, root_symbol="MES")
            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "5m"),
                bars_5m,
                root_symbol="MES",
            )

            ctx = app.state.chart_context_service
            now_after_15m = bucket_bounds(bars_15m[-1].time, "15m", root_symbol="MES")[1] + 60
            monkeypatch.setattr(ctx, "_now_utc", lambda: now_after_15m)
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "5m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-lockfree",
                "name": "TM Lockfree",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "atr_smoothing": "sma",
                    "mtf_timeframes": ["15m"],
                },
            }
            v = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            p = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
                preview_token=p["preview_token"],
            )

            orig_read_bars = app.state.parquet_store.read_bars
            attempts_seen = 0
            lock_held_during_read: list[bool] = []
            ws_lock = ctx._workspace_lock("default")

            async def _wrapped_read_bars(
                key: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> list[OHLCVBar]:
                nonlocal attempts_seen
                lock_held_during_read.append(ws_lock.locked())
                if key.timeframe == "15m" and attempts_seen < bump_limit:
                    attempts_seen += 1
                    await asyncio.wait_for(
                        ctx.update_context(
                            workspace_id="default",
                            active_pane_id="pane-1",
                            panes=[
                                {
                                    "pane_id": "pane-1",
                                    "root_symbol": "MES",
                                    "contract_id": cid,
                                    "timeframe": "5m",
                                    "live_mode": False,
                                    "playback_mode": "live",
                                    "visible_time_range": {
                                        "from": bars_5m[0].time,
                                        "to": bars_5m[-1].time - attempts_seen * 300,
                                    },
                                }
                            ],
                        ),
                        timeout=5.0,
                    )
                return await orig_read_bars(key, *args, **kwargs)

            monkeypatch.setattr(app.state.parquet_store, "read_bars", _wrapped_read_bars)
            monkeypatch.setattr(
                ctx, "_build_mtf_closed_bar_cache_key", lambda *_args, **_kwargs: None
            )

            # (a) When all 3 attempts see concurrent revision bumps, raise RevisionConflictError
            bump_limit = 3
            with pytest.raises(RevisionConflictError):
                await ctx.list_indicators(
                    workspace_id="default", pane_id="pane-1", include_mtf_table=True
                )
            assert attempts_seen == 3
            assert lock_held_during_read and all(not held for held in lock_held_during_read)

            # (b) When attempts 1-2 bump revision and attempt 3 converges, return fresh revision
            attempts_seen = 0
            lock_held_during_read.clear()
            bump_limit = 2
            rev_before = ctx._workspaces["default"].context_revision
            res = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            assert attempts_seen == 2
            assert res["context_revision"] == rev_before + 2
            assert ctx._workspaces["default"].context_revision == rev_before + 2
            assert lock_held_during_read and all(not held for held in lock_held_during_read)
            assert res["indicators"][0]["outputs"]["tables"][0]["rows"][0]["status"] == "ok"
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_isolates_parquet_read_exception_to_failing_tf(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: A Parquet read exception on one MTF timeframe yields corrupted for that TF only.

    Defect caught: Unhandled read_bars exception crashing the entire GET /api/agent/indicators call
    instead of marking only the failing timeframe row corrupted while preserving healthy rows.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            start_15m = _ny_ts(2025, 1, 16, 18, 0)
            bars_15m = _build_session_bars(start_15m, 120, "15m", tf_sec=900, root_symbol="MES")
            bars_30m = _build_session_bars(start_15m, 60, "30m", tf_sec=1800, root_symbol="MES")
            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "30m"),
                bars_30m,
                root_symbol="MES",
            )

            ctx = app.state.chart_context_service
            now_after_15m = bucket_bounds(bars_15m[-1].time, "15m", root_symbol="MES")[1] + 60
            monkeypatch.setattr(ctx, "_now_utc", lambda: now_after_15m)
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "30m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-read-err-iso",
                "name": "TM Read Error Isolation",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "atr_smoothing": "sma",
                    "mtf_timeframes": ["45m", "5m", "15m"],
                },
            }
            v = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            p = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
                preview_token=p["preview_token"],
            )

            orig_read_bars = app.state.parquet_store.read_bars
            orig_load_tf = ctx._load_trend_magic_mtf_bars_for_tf

            async def _failing_read_bars(
                key: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> list[OHLCVBar]:
                if key.timeframe in {"45m", "5m"}:
                    raise RuntimeError("corrupt parquet footer")
                return await orig_read_bars(key, *args, **kwargs)

            async def _failing_load_tf(**kwargs: Any) -> Any:
                if kwargs.get("timeframe") == "45m":
                    raise RuntimeError("corrupt parquet footer")
                return await orig_load_tf(**kwargs)

            ctx._mtf_closed_bar_cache.clear()
            monkeypatch.setattr(app.state.parquet_store, "read_bars", _failing_read_bars)
            monkeypatch.setattr(ctx, "_load_trend_magic_mtf_bars_for_tf", _failing_load_tf)

            listed = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            rows = {
                r["timeframe"]: r for r in listed["indicators"][0]["outputs"]["tables"][0]["rows"]
            }
            assert rows["45m"]["status"] == "corrupted"
            assert rows["45m"]["level"] is None
            assert rows["5m"]["status"] == "corrupted"
            assert rows["5m"]["level"] is None
            assert rows["15m"]["status"] == "ok"
            assert rows["15m"]["level"] is not None
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_single_pending_tf_exception_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: len(pending_loads)==1 isolates Parquet OSError to corrupted row without crashing.

    Defect caught: Single-TF MTF rule or multi-TF rule with 1 uncached pending TF failing the
    entire GET /api/agent/indicators request when read_bars raises OSError.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            start_15m = _ny_ts(2025, 1, 16, 18, 0)
            bars_15m = _build_session_bars(start_15m, 120, "15m", tf_sec=900, root_symbol="MES")
            bars_5m = _build_session_bars(start_15m, 360, "5m", tf_sec=300, root_symbol="MES")
            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "5m"),
                bars_5m,
                root_symbol="MES",
            )

            ctx = app.state.chart_context_service
            now_after_15m = bucket_bounds(bars_15m[-1].time, "15m", root_symbol="MES")[1] + 60
            monkeypatch.setattr(ctx, "_now_utc", lambda: now_after_15m)
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )

            async def _add_tm(ind_id: str, tfs: list[str]) -> None:
                spec = {
                    "spec_version": "1.0",
                    "indicator_id": ind_id,
                    "name": ind_id,
                    "mode": "live_indicator",
                    "confirmation_timing": "on_bar_close",
                    "repaint_allowed": False,
                    "detection_rule": {
                        "kind": "trend_magic",
                        "cci_period": 20,
                        "atr_period": 5,
                        "atr_smoothing": "sma",
                        "mtf_timeframes": tfs,
                    },
                }
                v = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
                p = await ctx.run_indicator_preview(
                    workspace_id="default",
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=spec,
                    spec_digest=v["spec_digest"],
                )
                await ctx.apply_indicator(
                    workspace_id="default",
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=spec,
                    spec_digest=v["spec_digest"],
                    preview_token=p["preview_token"],
                )

            # (a) Single-TF MTF config (len(pending_loads) == 1) where 5m throws OSError
            await _add_tm("tm-single-err", ["5m"])
            orig_read_bars = app.state.parquet_store.read_bars

            async def _oserror_5m(
                key: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> list[OHLCVBar]:
                if key.timeframe == "5m":
                    raise OSError("simulated parquet I/O failure")
                return await orig_read_bars(key, *args, **kwargs)

            ctx._mtf_closed_bar_cache.clear()
            monkeypatch.setattr(app.state.parquet_store, "read_bars", _oserror_5m)
            single_res = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            single_row = single_res["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert single_row["timeframe"] == "5m"
            assert single_row["status"] == "corrupted"
            assert single_row["level"] is None

            # (b) Multi-TF with cached 15m + 1 uncached pending TF (5m) throwing OSError
            await ctx.remove_indicator(
                workspace_id="default", pane_id="pane-1", indicator_id="tm-single-err"
            )
            await _add_tm("tm-cache-seed", ["15m"])
            await _add_tm("tm-multi-1pending", ["15m", "5m"])

            multi_res = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            by_id = {ind["indicator_id"]: ind for ind in multi_res["indicators"]}
            rows = {
                r["timeframe"]: r
                for r in by_id["tm-multi-1pending"]["outputs"]["tables"][0]["rows"]
            }
            assert rows["15m"]["status"] == "ok"
            assert rows["15m"]["level"] is not None
            assert rows["5m"]["status"] == "corrupted"
            assert rows["5m"]["level"] is None
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_quarantines_corrupted_live_source_for_native_custom_forming(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Separate live_source_key checks CORRUPTED coverage before forming-bar assembly.

    Defect caught: Clean native 30m history folding 15m forming bars across CORRUPTED 15m coverage.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            start_15m = _ny_ts(2025, 1, 16, 18, 0)
            bars_15m = _build_session_bars(start_15m, 160, "15m", tf_sec=900, root_symbol="MES")
            bars_30m = _build_session_bars(start_15m, 80, "30m", tf_sec=1800, root_symbol="MES")
            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "30m"),
                bars_30m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )

            # Last closed 30m bar ends at t_open; simulate live tick at t_open + 16m
            last_30m_end = bucket_bounds(bars_30m[-1].time, "30m", root_symbol="MES")[1]
            t_open = first_bucket_open_at_or_after(last_30m_end, "30m")
            now_live = t_open + 960

            # Seed one closed 15m bar inside [t_open, t_open+1800) and mark 15m CORRUPTED there
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                [
                    OHLCVBar(
                        time=t_open,
                        open=5020.0,
                        high=5025.0,
                        low=5015.0,
                        close=5022.0,
                        volume=40.0,
                        is_closed=True,
                    )
                ],
                root_symbol="MES",
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                t_open,
                now_live,
                status="CORRUPTED",
                quarantined_count=1,
            )

            ctx = app.state.chart_context_service
            monkeypatch.setattr(ctx, "_now_utc", lambda: now_live)
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "30m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-30m-corrupt-15m",
                "name": "TM 30m Corrupt 15m",
                "mode": "live_indicator",
                "confirmation_timing": "intrabar",
                "repaint_allowed": True,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "atr_smoothing": "sma",
                    "mtf_timeframes": ["30m"],
                },
            }
            v = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            p = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
                preview_token=p["preview_token"],
            )

            listed = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_30m = listed["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert row_30m["timeframe"] == "30m"
            assert row_30m["status"] == "corrupted"
            assert row_30m["is_forming"] is False
            assert row_30m["level"] is None
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_resample_filters_out_of_session_bars_before_ohlcv_and_closed_check() -> None:
    """Contract: Out-of-session 15m bars (e.g. 17:00 ET) are ignored before resampling 45m OHLCV.

    Defect caught: Maintenance-window bar at 17:00 ET polluting 16:30 ET 45m bucket high/closed.
    """
    bar_1630 = _make_bar(_ny_ts(2025, 1, 16, 16, 30), 100.0, 110.0, 99.0, 108.0, is_closed=True)
    bar_1645 = _make_bar(_ny_ts(2025, 1, 16, 16, 45), 108.0, 120.0, 107.0, 115.0, is_closed=True)
    bar_1700_oos = _make_bar(
        _ny_ts(2025, 1, 16, 17, 0),
        115.0,
        999.0,
        50.0,
        900.0,
        is_closed=False,
    )

    out, issues, dropped = _resample_source_bars_with_issues(
        [bar_1630, bar_1645, bar_1700_oos],
        source_tf="15m",
        target_tf="45m",
        root_symbol="MES",
        include_provisional=False,
        effective_cursor=_ny_ts(2025, 1, 16, 18, 0),
        require_complete_buckets=True,
    )

    assert issues == []
    assert dropped == set()
    assert len(out) == 1
    assert out[0].time == bar_1630.time
    assert out[0].open == 100.0
    assert out[0].high == 120.0
    assert out[0].low == 99.0
    assert out[0].close == 115.0
    assert out[0].is_closed is True


async def test_trend_magic_mtf_shared_raw_read_falls_back_to_smaller_row_limit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: If shared_raw_reads raises for a larger limit, smaller-limit TF retries directly.

    Defect caught: 45m-sized raw read failing and cascading OSError into healthy smaller 15m row.
    """
    app, upstream, tg_client = _new_test_app(tmp_path)
    try:
        async with app.router.lifespan_context(app):
            start_15m = _ny_ts(2025, 1, 16, 18, 0)
            bars_15m = _build_session_bars(start_15m, 120, "15m", tf_sec=900, root_symbol="MES")
            bars_30m = _build_session_bars(start_15m, 60, "30m", tf_sec=1800, root_symbol="MES")
            cid = "CON.F.US.MES.H26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "30m"),
                bars_30m,
                root_symbol="MES",
            )

            ctx = app.state.chart_context_service
            now_after_15m = bucket_bounds(bars_15m[-1].time, "15m", root_symbol="MES")[1] + 60
            monkeypatch.setattr(ctx, "_now_utc", lambda: now_after_15m)
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "30m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-shared-read-fallback",
                "name": "TM Shared Read Fallback",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "atr_smoothing": "sma",
                    "mtf_timeframes": ["15m", "45m"],
                },
            }
            v = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            p = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=v["spec_digest"],
                preview_token=p["preview_token"],
            )

            orig_read_bars = app.state.parquet_store.read_bars
            seen_limits: list[int] = []

            async def _read_bars_fail_large_15m(
                key: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> list[OHLCVBar]:
                if key.timeframe == "15m":
                    limit = int(kwargs.get("limit") or 0)
                    seen_limits.append(limit)
                    if limit >= seen_limits[0]:
                        raise OSError("simulated corrupt block at larger 45m slice")
                return await orig_read_bars(key, *args, **kwargs)

            ctx._mtf_closed_bar_cache.clear()
            monkeypatch.setattr(app.state.parquet_store, "read_bars", _read_bars_fail_large_15m)

            listed = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            rows = {
                r["timeframe"]: r for r in listed["indicators"][0]["outputs"]["tables"][0]["rows"]
            }
            assert len(seen_limits) == 2
            assert seen_limits[1] < seen_limits[0]
            assert rows["15m"]["status"] == "ok"
            assert rows["15m"]["level"] is not None
            assert rows["45m"]["status"] == "corrupted"
            assert rows["45m"]["level"] is None
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_compute_trend_magic_mtf_table_isolates_value_error_to_corrupted_row() -> None:
    """Contract: ValueError (e.g. NaN OHLCV) in one TF returns a corrupted row without failing.

    Defect caught: Corrupted bar in one MTF timeframe raising uncaught ValueError and crashing
    compute_trend_magic_mtf_table for healthy timeframes.
    """
    rule = TrendMagicDetectionRule(
        kind="trend_magic",
        cci_period=3,
        atr_period=3,
        atr_multiplier=1.0,
        use_typical_price=False,
        atr_smoothing="sma",
        mtf_timeframes=("15m", "5m"),
    )
    bars_15m = [
        _make_bar(BASE_TS + idx * 900, 100.0 + idx, 105.0 + idx, 99.0 + idx, 102.0 + idx)
        for idx in range(6)
    ]
    bars_5m_corrupt = [
        _make_bar(BASE_TS, 100.0, 102.0, 99.0, float("nan")),
    ]
    table = compute_trend_magic_mtf_table(
        rule,
        [
            TrendMagicMtfTimeframeInput(timeframe="15m", closed_bars=bars_15m, root_symbol="MES"),
            TrendMagicMtfTimeframeInput(
                timeframe="5m",
                closed_bars=bars_5m_corrupt,
                root_symbol="MES",
            ),
        ],
        root_symbol="MES",
    )
    rows = {r["timeframe"]: r for r in table["rows"]}
    assert rows["15m"]["status"] == "ok"
    assert rows["15m"]["level"] is not None
    assert rows["5m"]["status"] == "corrupted"
    assert rows["5m"]["level"] is None
    assert rows["5m"]["is_forming"] is False


async def test_trend_magic_mtf_live_closed_bar_cache_avoids_redundant_resample(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Live MTF closed-bar cache avoids redundant Parquet reads/resampling across ticks.

    1. Two consecutive live forming_tick list_indicators(include_mtf_table=True) calls on real
       on-disk ParquetStore + SqliteStore with updated open_bar price call
       _resample_source_bars_with_issues only ONCE, skip redundant Parquet/SQLite queries on hit,
       and reflect the updated open_bar price in the MTF table.
    2. Writing a new closed bar to Parquet or recording CORRUPTED coverage in SQLite (WAL)
       immediately invalidates the cache so the next call recomputes and reflects the new state.
    3. The cache is bounded to <= 128 entries (LRU eviction) and bypassed for replay or fake stores.

    Defect caught: Re-reading Parquet and re-resampling all closed MTF bars on every forming_tick,
    saturating CPU, or serving stale closed bars / unquarantined rows after disk/WAL writes.
    """
    import app.agent.context_service as context_service_mod
    from app.agent.context_service import ChartContextService as _CtxCls
    from app.services.command_service import CommandService
    from app.storage.parquet_store import ParquetStore

    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    at_1816 = _ny_ts(2026, 12, 8, 18, 16)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    start_hist = _ny_ts(2026, 12, 5, 18, 0)
    now_box = [at_1816]
    app, upstream, tg_client = _new_test_app(
        tmp_path,
        clock=lambda: now_box[0],
        agent_sandbox_runtime="disabled",
    )
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            bars_5m = _build_session_bars_until(
                start_hist, close_1700, "5m", tf_sec=300, root_symbol="MES"
            )
            key_5m = StorageDatasetKey("topstepx", False, cid, "5m")
            await app.state.parquet_store.upsert_bars(
                key_5m,
                bars_5m,
                root_symbol="MES",
            )
            await app.state.sqlite_store.record_coverage(
                key_5m,
                bars_5m[0].time,
                reopen_1800,
                status="COMPLETE",
            )

            bars_15m = _build_session_bars_until(
                start_hist, close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            closed_1800_15m = _make_bar(reopen_1800, 5000.0, 5004.0, 4998.0, 5002.0, 25.0)
            key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
            await app.state.parquet_store.upsert_bars(
                key_15m,
                [*bars_15m, closed_1800_15m],
                root_symbol="MES",
            )
            await app.state.sqlite_store.record_coverage(
                key_15m,
                bars_15m[0].time,
                reopen_1800 + 900,
                status="COMPLETE",
            )

            # Seed open 15m leg inside active 45m bucket [18:00, 18:45)
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1816,
                    price=5010.0,
                    volume=5.0,
                ),
                now_utc=at_1816,
                root_symbol="MES",
            )

            ctx = app.state.chart_context_service
            await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="5m",
                mtf_timeframes=["45m"],
                indicator_id="tm-45m-cache",
                confirmation_timing="intrabar",
            )

            ctx._mtf_closed_bar_cache.clear()
            resample_calls = 0
            orig_resample = context_service_mod._resample_source_bars_with_issues

            def _counting_resample(*args: Any, **kwargs: Any) -> Any:
                nonlocal resample_calls
                resample_calls += 1
                return orig_resample(*args, **kwargs)

            monkeypatch.setattr(
                context_service_mod,
                "_resample_source_bars_with_issues",
                _counting_resample,
            )

            read_calls = 0
            orig_read_bars = app.state.parquet_store.read_bars

            async def _counting_read_bars(*args: Any, **kwargs: Any) -> Any:
                nonlocal read_calls
                read_calls += 1
                return await orig_read_bars(*args, **kwargs)

            monkeypatch.setattr(app.state.parquet_store, "read_bars", _counting_read_bars)

            cov_calls = 0
            orig_get_cov = app.state.sqlite_store.get_coverage_intervals

            async def _counting_get_cov(*args: Any, **kwargs: Any) -> Any:
                nonlocal cov_calls
                cov_calls += 1
                return await orig_get_cov(*args, **kwargs)

            monkeypatch.setattr(app.state.sqlite_store, "get_coverage_intervals", _counting_get_cov)

            missing_calls = 0
            orig_missing = ctx._compute_mtf_missing_bucket_count

            def _counting_missing(*args: Any, **kwargs: Any) -> int:
                nonlocal missing_calls
                missing_calls += 1
                return orig_missing(*args, **kwargs)

            monkeypatch.setattr(ctx, "_compute_mtf_missing_bucket_count", _counting_missing)

            # (a) First live call populates cache; second call with new open_bar price hits cache
            listed_1 = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_1 = listed_1["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert row_1["timeframe"] == "45m"
            assert row_1["status"] == "ok"
            assert row_1["is_forming"] is True
            assert row_1["is_bull"] is True
            assert resample_calls == 1
            assert missing_calls == 1

            read_calls_after_first = read_calls
            cov_calls_after_first = cov_calls

            now_box[0] = at_1816 + 10
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1816 + 10,
                    price=4880.0,
                    volume=8.0,
                ),
                now_utc=at_1816 + 10,
                root_symbol="MES",
            )
            listed_2 = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_2 = listed_2["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert resample_calls == 1
            assert missing_calls == 1
            # Only the pane's own 5m bar/coverage lookup runs on list_indicators (0 MTF reads)
            assert read_calls == read_calls_after_first + 1
            assert cov_calls == cov_calls_after_first + 1
            assert row_2["status"] == "ok"
            assert row_2["is_forming"] is True
            assert row_2["is_bull"] is False
            assert row_2["direction"] == "bear"

            # Direct _load_trend_magic_mtf_bars_for_tf hit performs 0 Parquet/SQLite/resample calls
            read_before_direct = read_calls
            cov_before_direct = cov_calls
            mtf_direct = await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="45m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert mtf_direct.forming_bar is not None
            assert mtf_direct.forming_bar.close == pytest.approx(4880.0)
            assert read_calls == read_before_direct
            assert cov_calls == cov_before_direct
            assert resample_calls == 1
            assert missing_calls == 1

            # (b1) Scoped 15m Parquet upsert (zero SQLite writes) invalidates MTF cache cleanly
            import pyarrow.parquet as pq

            pq_path = app.state.parquet_store.resolve_path(key_15m)
            existing_tbl = pq.read_table(pq_path)
            updated_rows = existing_tbl.to_pylist()
            # Update the last closed 15m bar of the 16:15-17:00 closed 45m bucket (rows[-2])
            target_row = updated_rows[-2]
            await app.state.parquet_store.upsert_bars(
                key_15m,
                [
                    OHLCVBar(
                        time=int(target_row["time"]),
                        open=5390.0,
                        high=5450.0,
                        low=5380.0,
                        close=5400.0,
                        volume=float(target_row["volume"]),
                        is_closed=bool(target_row["is_closed"]),
                    )
                ],
                root_symbol="MES",
            )

            listed_3 = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_3 = listed_3["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert resample_calls == 2
            assert row_3["level"] != row_2["level"]
            mtf_after_pq = await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="45m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert mtf_after_pq.closed_bars[-1].close == pytest.approx(5400.0)
            assert resample_calls == 2

            # (b2) SQLite WAL coverage update immediately invalidates cache
            await app.state.sqlite_store.record_coverage(
                key_15m,
                reopen_1800,
                now_box[0],
                status="CORRUPTED",
                quarantined_count=1,
            )
            listed_4 = await ctx.list_indicators(
                workspace_id="default", pane_id="pane-1", include_mtf_table=True
            )
            row_4 = listed_4["indicators"][0]["outputs"]["tables"][0]["rows"][0]
            assert resample_calls == 3
            assert row_4["status"] == "corrupted"
            assert row_4["is_forming"] is False

            # Replay mode (replay_cutoff_utc is not None) bypasses live closed-bar cache
            cache_size_before_replay = len(ctx._mtf_closed_bar_cache)
            resample_before_replay = resample_calls
            await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="45m",
                closed_limit=500,
                replay_cutoff_utc=reopen_1800 + 1860,
                include_forming=False,
            )
            assert resample_calls == resample_before_replay + 1
            assert len(ctx._mtf_closed_bar_cache) == cache_size_before_replay

            # (c) LRU cache stays bounded <= 128 entries across distinct contracts
            for idx in range(140):
                await ctx._load_trend_magic_mtf_bars_for_tf(
                    contract_id=f"CON.F.US.MES.Z{idx:03d}",
                    root_symbol="MES",
                    live_mode=False,
                    timeframe="45m",
                    closed_limit=50,
                    replay_cutoff_utc=None,
                    include_forming=False,
                )
            assert len(ctx._mtf_closed_bar_cache) <= 128

            # Fake/in-memory store without on-disk paths bypasses cache completely
            class _FakeParquetStore:
                async def read_bars(self, *args: Any, **kwargs: Any) -> list[OHLCVBar]:
                    return []

            fake_parquet: Any = _FakeParquetStore()
            fake_ctx = _CtxCls(
                Settings(data_dir=tmp_path / "fake", agent_enabled=True),
                parquet_store=fake_parquet,
                sqlite_store=None,
                command_service=CommandService(app.state.sqlite_store),
                clock=lambda: now_box[0],
            )
            await fake_ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="15m",
                closed_limit=20,
                replay_cutoff_utc=None,
                include_forming=False,
            )
            assert len(fake_ctx._mtf_closed_bar_cache) == 0
            assert isinstance(app.state.parquet_store, ParquetStore)
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_cache_invalidates_when_clock_crosses_future_corrupted_start(
    tmp_path: Path,
) -> None:
    """Contract: Pre-existing CORRUPTED interval starting at fill horizon invalidates at +1s.

    1. Seed clean 15m bars and a pre-existing CORRUPTED 15m interval [18:16:00, 18:20:00).
    2. Call 1 at 18:16:00 -> half_open check ignores start_ts == 18:16:00 -> corrupted=False.
    3. Call 2 at 18:16:01 (same bucket, zero writes) -> horizon_utc > next_corrupted_start_ts
       forces cache MISS -> recomputes -> corrupted=True, forming_bar=None (parity with cold).
    4. Also verifies custom-assembled 135m forming bar from 15m updates on cache HIT.

    Defect caught: Cache fill at 18:16:00 caching corrupted=False and returning stale non-corrupted
    bars at 18:16:01 when a pre-existing CORRUPTED coverage interval becomes active.
    """
    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    at_1816_00 = _ny_ts(2026, 12, 8, 18, 16)
    at_1816_01 = at_1816_00 + 1
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    start_hist = _ny_ts(2026, 12, 1, 18, 0)
    now_box = [at_1816_00]
    app, upstream, tg_client = _new_test_app(
        tmp_path,
        clock=lambda: now_box[0],
        agent_sandbox_runtime="disabled",
    )
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            bars_5m = _build_session_bars_until(
                start_hist, close_1700, "5m", tf_sec=300, root_symbol="MES"
            )
            key_5m = StorageDatasetKey("topstepx", False, cid, "5m")
            await app.state.parquet_store.upsert_bars(key_5m, bars_5m, root_symbol="MES")
            await app.state.sqlite_store.record_coverage(
                key_5m, bars_5m[0].time, reopen_1800, status="COMPLETE"
            )

            bars_15m = _build_session_bars_until(
                start_hist, close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            closed_1800_15m = _make_bar(reopen_1800, 5000.0, 5004.0, 4998.0, 5002.0, 25.0)
            key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
            await app.state.parquet_store.upsert_bars(
                key_15m, [*bars_15m, closed_1800_15m], root_symbol="MES"
            )
            await app.state.sqlite_store.record_coverage(
                key_15m, bars_15m[0].time, reopen_1800 + 900, status="COMPLETE"
            )
            # Pre-existing CORRUPTED interval starting exactly at fill horizon 18:16:00 ET
            await app.state.sqlite_store.record_coverage(
                key_15m, at_1816_00, at_1816_00 + 240, status="CORRUPTED", quarantined_count=1
            )

            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1816_00,
                    price=5010.0,
                    volume=5.0,
                ),
                now_utc=at_1816_00,
                root_symbol="MES",
            )
            ctx = app.state.chart_context_service

            # Custom-assembled 135m (from 15m) updates forming bar across cache hit at 18:16:00
            res_135_1 = await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="135m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert res_135_1.corrupted is False
            assert res_135_1.forming_bar is not None
            assert res_135_1.forming_bar.close == pytest.approx(5010.0)

            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1816_00,
                    price=5015.0,
                    volume=3.0,
                ),
                now_utc=at_1816_00,
                root_symbol="MES",
            )
            res_135_2 = await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="135m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert res_135_2.corrupted is False
            assert res_135_2.forming_bar is not None
            assert res_135_2.forming_bar.close == pytest.approx(5015.0)

            # Advance clock 1 second past pre-existing CORRUPTED start_ts with ZERO disk/WAL writes
            now_box[0] = at_1816_01
            res_135_after = await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="135m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert res_135_after.corrupted is True
            assert res_135_after.forming_bar is None

            # Public _compute_quality_metadata omits next_corrupted_start_ts unless requested
            pub_quality = await ctx._compute_quality_metadata(
                key=key_15m,
                start_ts=bars_15m[0].time,
                end_ts=at_1816_00,
                half_open=True,
            )
            assert "next_corrupted_start_ts" not in pub_quality
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_cache_invalidates_on_live_source_bucket_close(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: MTF cache invalidates when source_tf or live_source_tf closes a leg.

    1. Seed clean 15m history through 17:00 ET plus an already-written closed 15m bar at 18:00 ET.
    2. Call 1 at 18:14:59 ET for custom 90m (live_source_tf=15m) and native 45m (source_tf=15m):
       18:00 15m bar is not yet closed at horizon 18:14:59.
    3. Call 2 at 18:15:00 ET (same bucket, same Parquet/SQLite fingerprints, zero writes):
       - Custom 90m: live_source_closed_end_utc advances 17:00 -> 18:15 -> cache MISS -> 18:00
         15m leg is included in the assembled 90m forming bar (matching cold).
       - Native 45m (source_tf=15m): source_closed_end_utc advances 17:00 -> 18:15 -> cache MISS
         -> _resample_source_bars_with_issues recomputes.

    Defect caught: P2-001 cache key omitting source_tf / live_source_tf closed bucket boundaries,
    causing stale cache hits across 18:14:59 -> 18:15:00.
    """
    import app.agent.context_service as context_service_mod

    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    at_1814_59 = reopen_1800 + 899
    at_1815_00 = reopen_1800 + 900
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    start_hist = _ny_ts(2026, 12, 5, 18, 0)
    now_box = [at_1814_59]
    app, upstream, tg_client = _new_test_app(
        tmp_path,
        clock=lambda: now_box[0],
        agent_sandbox_runtime="disabled",
    )
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            bars_15m = _build_session_bars_until(
                start_hist, close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            prewritten_1800_15m = _make_bar(reopen_1800, 5000.0, 5040.0, 4990.0, 5020.0, 45.0)
            key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
            await app.state.parquet_store.upsert_bars(
                key_15m, [*bars_15m, prewritten_1800_15m], root_symbol="MES"
            )
            await app.state.sqlite_store.record_coverage(
                key_15m, bars_15m[0].time, reopen_1800 + 900, status="COMPLETE"
            )

            ctx = app.state.chart_context_service

            ctx._mtf_closed_bar_cache.clear()
            resample_calls = 0
            orig_resample = context_service_mod._resample_source_bars_with_issues

            def _counting_resample(*args: Any, **kwargs: Any) -> Any:
                nonlocal resample_calls
                resample_calls += 1
                return orig_resample(*args, **kwargs)

            monkeypatch.setattr(
                context_service_mod,
                "_resample_source_bars_with_issues",
                _counting_resample,
            )

            # Warm cache at 18:14:59 ET before the 18:00 15m bar is causally closed
            res_before = await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="90m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert res_before.corrupted is False
            assert res_before.forming_bar is None
            await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="45m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert resample_calls == 2

            # At 18:15:00 ET, feed open 15m leg at 18:15 and query 90m + 45m with zero writes
            now_box[0] = at_1815_00
            app.state.bar_aggregator.process_tick(
                NormalizedTick(
                    contract_id=cid,
                    live_mode=False,
                    timestamp_utc_sec=at_1815_00 + 5,
                    price=5025.0,
                    volume=5.0,
                ),
                now_utc=at_1815_00 + 5,
                root_symbol="MES",
            )
            res_after = await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="90m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert res_after.corrupted is False
            assert res_after.forming_bar is not None
            assert res_after.forming_bar.time == reopen_1800
            assert res_after.forming_bar.open == pytest.approx(5000.0)
            assert res_after.forming_bar.high == pytest.approx(5040.0)
            assert res_after.forming_bar.close == pytest.approx(5025.0)
            assert res_after.forming_bar.volume == pytest.approx(50.0)
            assert resample_calls == 3

            # Native 45m (source_tf="15m") also invalidates across 15m close boundary
            await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="45m",
                closed_limit=500,
                replay_cutoff_utc=None,
                include_forming=True,
            )
            assert resample_calls == 4

            # Replay mode calls latest_tradable_closed_bucket_end_utc only once (for norm_tf)
            boundary_calls: list[str] = []
            orig_latest = context_service_mod.latest_tradable_closed_bucket_end_utc

            def _counting_latest(ts: int, tf_name: str, **kwargs: Any) -> int | None:
                boundary_calls.append(tf_name)
                return orig_latest(ts, tf_name, **kwargs)

            monkeypatch.setattr(
                context_service_mod,
                "latest_tradable_closed_bucket_end_utc",
                _counting_latest,
            )
            await ctx._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="90m",
                closed_limit=500,
                replay_cutoff_utc=at_1815_00,
                include_forming=False,
            )
            assert boundary_calls == ["90m"]
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_bt7h_live_eval_inputs_cache_avoids_redundant_405m_resampling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Live BT7H eval-inputs cache avoids redundant 405m resampling within same 1m bucket.

    1. Two consecutive live list_indicators calls within the same 1m bucket with unchanged
       Parquet/SQLite files call _load_canonical_405m_closed_bars ONCE and return identical boxes.
    2. Direct on-disk 15m Parquet rewrite (clock & SQLite unchanged) invalidates cache and reflects
       the updated bar data.
    3. Replay mode (replay_cursor_time set) bypasses _bt7h_eval_inputs_cache.
    4. Returned tail_405m / BT7HState are isolated copies; LRU stays <= 64; fake stores bypass.
    5. Marking 405m coverage CORRUPTED in SQLite invalidates cache and raises DataQualityError
       (errors are never cached).

    Defect caught: Re-reading 1m/5m/15m/405m Parquet files and resampling to 405m on every
    forming_tick / list_indicators call while disk & WAL files and 1m/405m buckets are unchanged.
    """
    import pyarrow.parquet as pq

    from app.agent.context_service import ChartContextService as _CtxCls
    from app.agent.context_service import DataQualityError
    from app.services.command_service import CommandService
    from app.storage.parquet_store import ParquetStore
    from app.storage.sqlite_store import SqliteStore

    t_open_1 = _ny_ts(2026, 12, 7, 18, 0)
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
    t_open_2 = t_close_1
    _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
    at_0800 = t_close_2 + 1800  # 08:00:00 ET (Dec 8, 2026)
    now_box = [at_0800 + 5]

    sqlite_store = SqliteStore(tmp_path / "metadata.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    command_service = CommandService(sqlite_store)
    settings = Settings(
        data_dir=tmp_path,
        agent_enabled=True,
        agent_custom_code_enabled=False,
        agent_sandbox_runtime="disabled",
    )
    ctx = ChartContextService(
        settings,
        parquet_store=parquet_store,
        sqlite_store=sqlite_store,
        command_service=command_service,
        clock=lambda: now_box[0],
    )

    cid = "CON.F.US.MES.H26"
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
    key_405m = StorageDatasetKey("topstepx", False, cid, "405m")
    m15_bars: list[OHLCVBar] = []
    # Bucket 1: 27 x 15m bars (net Red: 5920 -> 5900)
    for idx in range(27):
        ts = t_open_1 + idx * 900
        o = 5920.0 if idx == 0 else 5910.0
        c = 5900.0 if idx == 26 else 5912.0
        m15_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 50.0))
    # Bucket 2: 27 x 15m bars (net Green: 5902 -> 5930, gap from 5900 -> BT7H_LOW)
    for idx in range(27):
        ts = t_open_2 + idx * 900
        o = 5902.0 if idx == 0 else 5915.0
        c = 5930.0 if idx == 26 else 5917.0
        m15_bars.append(_make_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 60.0))
    # Bucket 3 partial 15m bars
    m15_bars.append(_make_bar(t_close_2, 5930.0, 5932.0, 5928.0, 5931.0, 40.0))
    m15_bars.append(_make_bar(t_close_2 + 900, 5931.0, 5935.0, 5929.0, 5934.0, 40.0))

    await parquet_store.upsert_bars(key_15m, m15_bars, root_symbol="MES")
    await sqlite_store.record_coverage(
        key_15m,
        t_open_1,
        t_close_2 + 1800,
        status="COMPLETE",
    )

    bt7h_spec = {
        "spec_version": "1.0",
        "indicator_id": "agent-bt7h",
        "name": "BT_7H (405m POI)",
        "mode": "live_indicator",
        "confirmation_timing": "on_bar_close",
        "repaint_allowed": False,
        "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
    }
    await ctx.update_context(
        workspace_id="default",
        active_pane_id="pane-1",
        panes=[
            {
                "pane_id": "pane-1",
                "root_symbol": "MES",
                "contract_id": cid,
                "timeframe": "15m",
                "live_mode": False,
                "playback_mode": "live",
                "replay_cursor_time": None,
            }
        ],
    )
    val = await ctx.validate_indicator(tier="rule_spec", rule_spec=bt7h_spec)
    prev = await ctx.run_indicator_preview(
        workspace_id="default",
        pane_id="pane-1",
        tier="rule_spec",
        rule_spec=bt7h_spec,
        spec_digest=val["spec_digest"],
    )
    await ctx.apply_indicator(
        workspace_id="default",
        pane_id="pane-1",
        tier="rule_spec",
        rule_spec=bt7h_spec,
        spec_digest=val["spec_digest"],
        preview_token=prev["preview_token"],
    )

    ctx._bt7h_eval_inputs_cache.clear()
    load_calls = 0
    orig_load = ctx._load_canonical_405m_closed_bars

    async def _counting_load(*args: Any, **kwargs: Any) -> Any:
        nonlocal load_calls
        load_calls += 1
        return await orig_load(*args, **kwargs)

    monkeypatch.setattr(ctx, "_load_canonical_405m_closed_bars", _counting_load)

    # Move into a fresh 1m bucket after preview so listed_1 populates cache for this 1m bucket
    now_box[0] = at_0800 + 65
    listed_1 = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
    boxes_1 = listed_1["indicators"][0]["outputs"]["boxes"]
    assert len(boxes_1) == 1
    assert boxes_1[0]["kind"] == "bt7h_low"
    assert boxes_1[0]["top"] == pytest.approx(5930.0)
    assert load_calls == 1

    # Second call in same 1m bucket with unchanged Parquet/SQLite files must hit cache
    now_box[0] = at_0800 + 90
    listed_2 = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
    boxes_2 = listed_2["indicators"][0]["outputs"]["boxes"]
    assert load_calls == 1
    assert boxes_2 == boxes_1

    # Scoped 15m Parquet upsert (keeping clock & SQLite unchanged!) invalidates cache
    pq_path = parquet_store.resolve_path(key_15m)
    existing_tbl = pq.read_table(pq_path)
    updated_rows = existing_tbl.to_pylist()
    # Last 15m bar of Bucket 2 is index 53 (followed by 2 partial Bucket 3 bars -> -3)
    target_row = updated_rows[-3]
    await parquet_store.upsert_bars(
        key_15m,
        [
            OHLCVBar(
                time=int(target_row["time"]),
                open=float(target_row["open"]),
                high=5947.0,
                low=float(target_row["low"]),
                close=5945.0,
                volume=float(target_row["volume"]),
                is_closed=bool(target_row["is_closed"]),
            )
        ],
        root_symbol="MES",
    )

    listed_3 = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
    boxes_3 = listed_3["indicators"][0]["outputs"]["boxes"]
    assert load_calls == 2
    assert len(boxes_3) == 1
    assert boxes_3[0]["top"] == pytest.approx(5945.0)

    # Returned tail_405m and BT7HState are isolated copies (also exercises to_thread prefix fold)
    tail_a, state_a, trunc_a = await ctx._prepare_bt7h_eval_inputs(
        contract_id=cid,
        root_symbol="MES",
        live_mode=False,
        effective_cursor=None,
        limit=1,
    )
    assert load_calls == 3
    assert trunc_a is True
    assert len(tail_a) == 1
    assert state_a is not None
    expected_tail_len = len(tail_a)
    expected_state = copy.deepcopy(state_a)
    tail_a.clear()

    tail_b, state_b, trunc_b = await ctx._prepare_bt7h_eval_inputs(
        contract_id=cid,
        root_symbol="MES",
        live_mode=False,
        effective_cursor=None,
        limit=1,
    )
    assert load_calls == 3
    assert trunc_b is True
    assert len(tail_b) == expected_tail_len
    assert state_b == expected_state
    assert state_b is not state_a

    # Replay mode (replay_cursor_time set) bypasses _bt7h_eval_inputs_cache completely
    cache_len_before_replay = len(ctx._bt7h_eval_inputs_cache)
    await ctx.update_context(
        workspace_id="default",
        active_pane_id="pane-1",
        panes=[
            {
                "pane_id": "pane-1",
                "root_symbol": "MES",
                "contract_id": cid,
                "timeframe": "15m",
                "live_mode": False,
                "playback_mode": "replay",
                "replay_cursor_time": t_close_2 + 60,
            }
        ],
    )
    replay_1 = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
    replay_2 = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
    assert load_calls == 5
    assert (
        replay_1["indicators"][0]["outputs"]["boxes"]
        == replay_2["indicators"][0]["outputs"]["boxes"]
    )
    assert len(ctx._bt7h_eval_inputs_cache) == cache_len_before_replay

    # Switch back to live and mark 405m coverage CORRUPTED -> invalidates & never caches error
    await ctx.update_context(
        workspace_id="default",
        active_pane_id="pane-1",
        panes=[
            {
                "pane_id": "pane-1",
                "root_symbol": "MES",
                "contract_id": cid,
                "timeframe": "15m",
                "live_mode": False,
                "playback_mode": "live",
                "replay_cursor_time": None,
            }
        ],
    )
    await sqlite_store.record_coverage(
        key_405m,
        t_open_1,
        t_close_1,
        status="CORRUPTED",
        quarantined_count=1,
    )
    with pytest.raises(DataQualityError):
        await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
    assert load_calls == 6
    with pytest.raises(DataQualityError):
        await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
    assert load_calls == 7

    # LRU cache stays bounded <= 64 entries across distinct contracts
    for idx in range(70):
        await ctx._prepare_bt7h_eval_inputs(
            contract_id=f"CON.F.US.MES.Z{idx:03d}",
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=None,
        )
    assert len(ctx._bt7h_eval_inputs_cache) <= 64

    # Fake/in-memory stores without real on-disk ParquetStore/SqliteStore bypass cache completely
    class _FakeParquetStore:
        def resolve_path(self, key: StorageDatasetKey) -> Path:
            return parquet_store.resolve_path(key)

        async def read_bars(self, *args: Any, **kwargs: Any) -> list[OHLCVBar]:
            return []

    fake_parquet: Any = _FakeParquetStore()
    fake_ctx = _CtxCls(
        Settings(data_dir=tmp_path / "fake", agent_enabled=True),
        parquet_store=fake_parquet,
        sqlite_store=sqlite_store,
        command_service=command_service,
        clock=lambda: now_box[0],
    )
    await fake_ctx._prepare_bt7h_eval_inputs(
        contract_id="CON.F.US.MES.Z999",
        root_symbol="MES",
        live_mode=False,
        effective_cursor=None,
        limit=None,
    )
    assert len(fake_ctx._bt7h_eval_inputs_cache) == 0


async def test_bt7h_live_eval_inputs_single_flight_deduplicates_concurrent_misses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Concurrent live cold misses with identical cache_key share one 405m load.

    1. Two concurrent live list_indicators calls on a cold 1m bucket invoke
       _load_canonical_405m_closed_bars exactly once (load_calls == 1) and get identical boxes.
    2. Two concurrent _prepare_bt7h_eval_inputs(..., limit=1) calls share one load and return
       isolated copies (tail_a is not tail_b, state_a is not state_b).
    3. Cancelling one shielded waiter does not abort the shared load for peer waiters, and
       _bt7h_eval_inflight is always cleared on completion.

    Defect caught: Concurrent forming_tick/indicator polls Stampede running duplicate 405m
    Parquet loads/resamples on cold cache miss, or one caller cancellation failing peer callers.
    """
    from app.services.command_service import CommandService
    from app.storage.parquet_store import ParquetStore
    from app.storage.sqlite_store import SqliteStore

    t_open_1 = _ny_ts(2026, 12, 7, 18, 0)
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
    t_open_2 = t_close_1
    _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
    at_0800 = t_close_2 + 1800
    now_box = [at_0800 + 5]

    sqlite_store = SqliteStore(tmp_path / "metadata.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    command_service = CommandService(sqlite_store)
    settings = Settings(
        data_dir=tmp_path,
        agent_enabled=True,
        agent_custom_code_enabled=False,
        agent_sandbox_runtime="disabled",
    )
    ctx = ChartContextService(
        settings,
        parquet_store=parquet_store,
        sqlite_store=sqlite_store,
        command_service=command_service,
        clock=lambda: now_box[0],
    )

    cid = "CON.F.US.MES.H26"
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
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
    m15_bars.append(_make_bar(t_close_2, 5930.0, 5932.0, 5928.0, 5931.0, 40.0))

    await parquet_store.upsert_bars(key_15m, m15_bars, root_symbol="MES")
    await sqlite_store.record_coverage(key_15m, t_open_1, t_close_2 + 900, status="COMPLETE")

    bt7h_spec = {
        "spec_version": "1.0",
        "indicator_id": "agent-bt7h",
        "name": "BT_7H (405m POI)",
        "mode": "live_indicator",
        "confirmation_timing": "on_bar_close",
        "repaint_allowed": False,
        "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
    }
    await ctx.update_context(
        workspace_id="default",
        active_pane_id="pane-1",
        panes=[
            {
                "pane_id": "pane-1",
                "root_symbol": "MES",
                "contract_id": cid,
                "timeframe": "15m",
                "live_mode": False,
                "playback_mode": "live",
                "replay_cursor_time": None,
            }
        ],
    )
    val = await ctx.validate_indicator(tier="rule_spec", rule_spec=bt7h_spec)
    prev = await ctx.run_indicator_preview(
        workspace_id="default",
        pane_id="pane-1",
        tier="rule_spec",
        rule_spec=bt7h_spec,
        spec_digest=val["spec_digest"],
    )
    await ctx.apply_indicator(
        workspace_id="default",
        pane_id="pane-1",
        tier="rule_spec",
        rule_spec=bt7h_spec,
        spec_digest=val["spec_digest"],
        preview_token=prev["preview_token"],
    )

    ctx._bt7h_eval_inputs_cache.clear()
    load_calls = 0
    load_cancelled = False
    entered = asyncio.Event()
    release = asyncio.Event()
    orig_load = ctx._load_canonical_405m_closed_bars

    async def _gated_load(*args: Any, **kwargs: Any) -> Any:
        nonlocal load_calls, load_cancelled
        load_calls += 1
        entered.set()
        try:
            await release.wait()
        except asyncio.CancelledError:
            load_cancelled = True
            raise
        return await orig_load(*args, **kwargs)

    monkeypatch.setattr(ctx, "_load_canonical_405m_closed_bars", _gated_load)

    async def _wait_for_inflight_waiters(expected: int = 2, timeout_sec: float = 5.0) -> Any:
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            if len(ctx._bt7h_eval_inflight) == 1:
                entry = next(iter(ctx._bt7h_eval_inflight.values()))
                if entry.waiters == expected:
                    return entry
            await asyncio.sleep(0.005)
        raise AssertionError(
            f"Timed out waiting for {expected} inflight waiters; "
            f"inflight={[(k, e.waiters) for k, e in ctx._bt7h_eval_inflight.items()]}"
        )

    # 1. Two concurrent live list_indicators calls on a cold 1m bucket share one 405m load
    now_box[0] = at_0800 + 65
    task_1 = asyncio.create_task(ctx.list_indicators(workspace_id="default", pane_id="pane-1"))
    task_2 = asyncio.create_task(ctx.list_indicators(workspace_id="default", pane_id="pane-1"))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        await _wait_for_inflight_waiters(2)
        assert load_calls == 1
    finally:
        release.set()
    res_1, res_2 = await asyncio.gather(task_1, task_2)
    assert load_calls == 1
    assert len(ctx._bt7h_eval_inflight) == 0
    boxes_1 = res_1["indicators"][0]["outputs"]["boxes"]
    boxes_2 = res_2["indicators"][0]["outputs"]["boxes"]
    assert len(boxes_1) == 1
    assert boxes_1 == boxes_2

    # 2. Concurrent _prepare_bt7h_eval_inputs(..., limit=1) calls share one load & isolate copies
    ctx._bt7h_eval_inputs_cache.clear()
    entered.clear()
    release.clear()
    now_box[0] = at_0800 + 125
    prep_1 = asyncio.create_task(
        ctx._prepare_bt7h_eval_inputs(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=1,
        )
    )
    prep_2 = asyncio.create_task(
        ctx._prepare_bt7h_eval_inputs(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=1,
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        await _wait_for_inflight_waiters(2)
        assert load_calls == 2
    finally:
        release.set()
    (tail_1, state_1, trunc_1), (tail_2, state_2, trunc_2) = await asyncio.gather(prep_1, prep_2)
    assert load_calls == 2
    assert len(ctx._bt7h_eval_inflight) == 0
    assert trunc_1 is True and trunc_2 is True
    assert tail_1 is not tail_2
    assert state_1 is not None and state_2 is not None
    assert state_1 is not state_2
    assert state_1 == state_2
    expected_len = len(tail_2)
    tail_1.clear()
    assert len(tail_2) == expected_len

    # 3. Cancelling one waiter does not cancel the shared load for peer waiters
    ctx._bt7h_eval_inputs_cache.clear()
    entered.clear()
    release.clear()
    now_box[0] = at_0800 + 185
    c_1 = asyncio.create_task(ctx.list_indicators(workspace_id="default", pane_id="pane-1"))
    c_2 = asyncio.create_task(ctx.list_indicators(workspace_id="default", pane_id="pane-1"))
    try:
        await asyncio.wait_for(entered.wait(), timeout=5.0)
        await _wait_for_inflight_waiters(2)
        c_1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await c_1
    finally:
        release.set()
    peer_res = await c_2
    assert load_calls == 3
    assert len(ctx._bt7h_eval_inflight) == 0
    assert peer_res["indicators"][0]["outputs"]["boxes"] == boxes_1

    # 4. Cancelling ALL waiters immediately cancels the orphaned underlying load task
    ctx._bt7h_eval_inputs_cache.clear()
    entered.clear()
    release.clear()
    load_cancelled = False
    now_box[0] = at_0800 + 245
    all_1 = asyncio.create_task(ctx.list_indicators(workspace_id="default", pane_id="pane-1"))
    all_2 = asyncio.create_task(ctx.list_indicators(workspace_id="default", pane_id="pane-1"))
    await asyncio.wait_for(entered.wait(), timeout=5.0)
    shared_entry = await _wait_for_inflight_waiters(2)
    all_1.cancel()
    all_2.cancel()
    with pytest.raises(asyncio.CancelledError):
        await all_1
    with pytest.raises(asyncio.CancelledError):
        await all_2
    await asyncio.gather(shared_entry.task, return_exceptions=True)
    assert shared_entry.task.cancelled() is True
    assert load_cancelled is True
    assert len(ctx._bt7h_eval_inflight) == 0


async def test_bt7h_live_eval_inputs_inflight_midflight_quarantine_not_cached(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Mid-flight SQLite CORRUPTED write invalidates inflight BT7H result & never caches.

    1. Two concurrent live callers miss cold cache and share one _load_canonical_405m_closed_bars
       load that finishes reading pre-quarantine bars and pauses before caching/returning.
    2. While paused, 405m coverage is marked CORRUPTED in SQLite.
    3. On release, the pre-quarantine result is NOT stored in _bt7h_eval_inputs_cache, and both
       callers retry against the fresh fingerprint and raise DataQualityError.

    Defect caught: BT7H-R04-01 TOCTOU race caching and serving stale pre-quarantine 405m bars
    when a CORRUPTED coverage write lands while an inflight single-flight load is in progress.
    """
    from app.agent.context_service import DataQualityError
    from app.services.command_service import CommandService
    from app.storage.parquet_store import ParquetStore
    from app.storage.sqlite_store import SqliteStore

    t_open_1 = _ny_ts(2026, 12, 7, 18, 0)
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
    t_open_2 = t_close_1
    _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
    at_0800 = t_close_2 + 1800
    now_box = [at_0800 + 65]

    sqlite_store = SqliteStore(tmp_path / "metadata.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    command_service = CommandService(sqlite_store)
    settings = Settings(
        data_dir=tmp_path,
        agent_enabled=True,
        agent_custom_code_enabled=False,
        agent_sandbox_runtime="disabled",
    )
    ctx = ChartContextService(
        settings,
        parquet_store=parquet_store,
        sqlite_store=sqlite_store,
        command_service=command_service,
        clock=lambda: now_box[0],
    )

    cid = "CON.F.US.MES.H26"
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
    key_405m = StorageDatasetKey("topstepx", False, cid, "405m")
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
    await parquet_store.upsert_bars(key_15m, m15_bars, root_symbol="MES")
    await sqlite_store.record_coverage(key_15m, t_open_1, t_close_2, status="COMPLETE")

    load_calls = 0
    paused = asyncio.Event()
    release = asyncio.Event()
    orig_load = ctx._load_canonical_405m_closed_bars

    async def _pause_after_first_load(*args: Any, **kwargs: Any) -> Any:
        nonlocal load_calls
        load_calls += 1
        res = await orig_load(*args, **kwargs)
        if load_calls == 1:
            paused.set()
            await release.wait()
        return res

    monkeypatch.setattr(ctx, "_load_canonical_405m_closed_bars", _pause_after_first_load)

    pre_key = ctx._build_bt7h_eval_inputs_cache_key(
        contract_id=cid,
        root_symbol="MES",
        live_mode=False,
        max_bars=settings.agent_sandbox_max_bars,
        eff_limit=settings.agent_sandbox_max_bars,
        effective_cursor=None,
        now_utc=now_box[0],
    )
    assert pre_key is not None

    t1 = asyncio.create_task(
        ctx._prepare_bt7h_eval_inputs(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=None,
        )
    )
    t2 = asyncio.create_task(
        ctx._prepare_bt7h_eval_inputs(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=None,
        )
    )
    await paused.wait()
    assert load_calls == 1

    # Quarantine 405m coverage while the shared inflight load holds pre-quarantine bars
    await sqlite_store.record_coverage(
        key_405m,
        t_open_1,
        t_close_1,
        status="CORRUPTED",
        quarantined_count=1,
    )
    release.set()

    with pytest.raises(DataQualityError):
        await t1
    with pytest.raises(DataQualityError):
        await t2

    assert load_calls == 2
    assert pre_key not in ctx._bt7h_eval_inputs_cache
    assert len(ctx._bt7h_eval_inputs_cache) == 0
    assert len(ctx._bt7h_eval_inflight) == 0

    # 1m bucket rollover inside an open 405m bucket stays cached (1B Core); persistent 405m
    # bucket rollover churn across retry attempts falls back cleanly (CORRUPTED still raises).
    cid_stable_1m = "CON.F.US.MES.N26"
    await parquet_store.upsert_bars(
        StorageDatasetKey("topstepx", False, cid_stable_1m, "15m"),
        m15_bars,
        root_symbol="MES",
    )
    await sqlite_store.record_coverage(
        StorageDatasetKey("topstepx", False, cid_stable_1m, "15m"),
        t_open_1,
        t_close_2,
        status="COMPLETE",
    )
    stable_1m_calls = 0

    async def _minute_tick_load(*args: Any, **kwargs: Any) -> Any:
        nonlocal stable_1m_calls
        stable_1m_calls += 1
        now_box[0] += 60
        return await orig_load(*args, **kwargs)

    monkeypatch.setattr(ctx, "_load_canonical_405m_closed_bars", _minute_tick_load)
    tail_1m, state_1m, trunc_1m = await ctx._prepare_bt7h_eval_inputs(
        contract_id=cid_stable_1m,
        root_symbol="MES",
        live_mode=False,
        effective_cursor=None,
        limit=None,
    )
    assert stable_1m_calls == 1
    assert len(tail_1m) == 2
    assert state_1m is None
    assert trunc_1m is False
    assert len(ctx._bt7h_eval_inputs_cache) == 1
    ctx._bt7h_eval_inputs_cache.clear()

    cid_churn = "CON.F.US.MES.U26"
    await parquet_store.upsert_bars(
        StorageDatasetKey("topstepx", False, cid_churn, "15m"),
        m15_bars,
        root_symbol="MES",
    )
    await sqlite_store.record_coverage(
        StorageDatasetKey("topstepx", False, cid_churn, "15m"),
        t_open_1,
        t_close_2,
        status="COMPLETE",
    )

    churn_calls = 0

    async def _churning_load(*args: Any, **kwargs: Any) -> Any:
        nonlocal churn_calls
        churn_calls += 1
        now_box[0] += 24300
        return await orig_load(*args, **kwargs)

    monkeypatch.setattr(ctx, "_load_canonical_405m_closed_bars", _churning_load)
    tail_churn, state_churn, trunc_churn = await ctx._prepare_bt7h_eval_inputs(
        contract_id=cid_churn,
        root_symbol="MES",
        live_mode=False,
        effective_cursor=None,
        limit=None,
    )
    assert churn_calls == 4  # 3 churned 405m rollover attempts + 1 direct uncached fallback
    assert len(tail_churn) == 2
    assert state_churn is None
    assert trunc_churn is False
    assert len(ctx._bt7h_eval_inputs_cache) == 0
    assert len(ctx._bt7h_eval_inflight) == 0

    await sqlite_store.record_coverage(
        StorageDatasetKey("topstepx", False, cid_churn, "405m"),
        t_open_1,
        t_close_1,
        status="CORRUPTED",
        quarantined_count=1,
    )
    with pytest.raises(DataQualityError):
        await ctx._prepare_bt7h_eval_inputs(
            contract_id=cid_churn,
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=None,
        )
    assert churn_calls == 5
    assert len(ctx._bt7h_eval_inputs_cache) == 0
    assert len(ctx._bt7h_eval_inflight) == 0


async def test_bt7h_live_eval_inputs_unrelated_metadata_db_churn_returns_clean_bars(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Clean metadata_db_fp churn across retries returns clean bars (uncached).

    Defect caught: BT7H-LIVE-01 raising DataQualityError (HTTP 422) when unrelated SQLite
    writes change metadata_db_fp mid-flight while Parquet/clock & all 4 coverage checks stay clean.
    """
    import os

    from app.services.command_service import CommandService
    from app.storage.parquet_store import ParquetStore
    from app.storage.sqlite_store import SqliteStore

    t_open_1 = _ny_ts(2026, 12, 7, 18, 0)
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
    t_open_2 = t_close_1
    _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
    now_ts = t_close_2 + 1865

    db_path = tmp_path / "metadata.db"
    sqlite_store = SqliteStore(db_path)
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    command_service = CommandService(sqlite_store)
    settings = Settings(
        data_dir=tmp_path,
        agent_enabled=True,
        agent_custom_code_enabled=False,
        agent_sandbox_runtime="disabled",
    )
    ctx = ChartContextService(
        settings,
        parquet_store=parquet_store,
        sqlite_store=sqlite_store,
        command_service=command_service,
        clock=lambda: now_ts,
    )

    cid = "CON.F.US.MES.H26"
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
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
    await parquet_store.upsert_bars(key_15m, m15_bars, root_symbol="MES")
    await sqlite_store.record_coverage(key_15m, t_open_1, t_close_2, status="COMPLETE")

    # 1. Unrelated SQLite mtime churn + unrelated contract commit stay cached in 1 load (1B Core)
    db_churn_calls = 0
    orig_load = ctx._load_canonical_405m_closed_bars

    async def _touch_db_each_load(*args: Any, **kwargs: Any) -> Any:
        nonlocal db_churn_calls
        db_churn_calls += 1
        res = await orig_load(*args, **kwargs)
        st_db = os.stat(db_path)
        os.utime(db_path, ns=(st_db.st_atime_ns, st_db.st_mtime_ns + 1_000_000_000))
        await sqlite_store.record_coverage(
            StorageDatasetKey("topstepx", False, "CON.F.US.MNQ.H26", "15m"),
            t_open_1,
            t_close_2,
            status="COMPLETE",
        )
        return res

    monkeypatch.setattr(ctx, "_load_canonical_405m_closed_bars", _touch_db_each_load)

    tail, state, truncated = await ctx._prepare_bt7h_eval_inputs(
        contract_id=cid,
        root_symbol="MES",
        live_mode=False,
        effective_cursor=None,
        limit=None,
    )
    assert db_churn_calls == 1
    assert len(tail) == 2
    assert state is None
    assert truncated is False
    assert len(ctx._bt7h_eval_inputs_cache) == 1
    assert len(ctx._bt7h_eval_inflight) == 0

    # 2. Persistent same-scope MES churn within cutoff falls back cleanly after max_attempts=3
    ctx._bt7h_eval_inputs_cache.clear()
    scoped_churn_calls = 0

    async def _touch_scoped_each_load(*args: Any, **kwargs: Any) -> Any:
        nonlocal scoped_churn_calls
        scoped_churn_calls += 1
        res = await orig_load(*args, **kwargs)
        await sqlite_store.record_coverage(
            key_15m,
            t_open_1,
            t_close_2,
            status="COMPLETE",
        )
        return res

    monkeypatch.setattr(ctx, "_load_canonical_405m_closed_bars", _touch_scoped_each_load)
    tail2, state2, truncated2 = await ctx._prepare_bt7h_eval_inputs(
        contract_id=cid,
        root_symbol="MES",
        live_mode=False,
        effective_cursor=None,
        limit=None,
    )
    assert scoped_churn_calls == 4  # 3 scoped-churn attempts + 1 direct uncached fallback
    assert len(tail2) == 2
    assert state2 is None
    assert truncated2 is False
    assert len(ctx._bt7h_eval_inputs_cache) == 0
    assert len(ctx._bt7h_eval_inflight) == 0


async def test_bt7h_live_eval_inputs_cancelled_to_thread_worker_drains_before_next_load(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Cancelled inflight to_thread worker drains before a new same-key worker starts.

    Defect caught: BT7H-LIVE-02 + R06-BT7H-001 spawning a second concurrent to_thread prefix-fold
    worker for the same cache key before the cancelled worker thread has exited.
    """
    import threading

    import app.agent.context_service as context_service_mod
    from app.services.command_service import CommandService
    from app.storage.parquet_store import ParquetStore
    from app.storage.sqlite_store import SqliteStore

    t_open_1 = _ny_ts(2026, 12, 7, 18, 0)
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
    t_open_2 = t_close_1
    _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")
    now_ts = t_close_2 + 1865

    sqlite_store = SqliteStore(tmp_path / "metadata.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    command_service = CommandService(sqlite_store)
    settings = Settings(
        data_dir=tmp_path,
        agent_enabled=True,
        agent_custom_code_enabled=False,
        agent_sandbox_runtime="disabled",
    )
    ctx = ChartContextService(
        settings,
        parquet_store=parquet_store,
        sqlite_store=sqlite_store,
        command_service=command_service,
        clock=lambda: now_ts,
    )

    cid = "CON.F.US.MES.H26"
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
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
    await parquet_store.upsert_bars(key_15m, m15_bars, root_symbol="MES")
    await sqlite_store.record_coverage(key_15m, t_open_1, t_close_2, status="COMPLETE")

    fold_calls = 0
    fold_lock = threading.Lock()
    worker1_started = threading.Event()
    worker1_release = threading.Event()
    orig_fold = context_service_mod._fold_bt7h_prefix_state

    def _gated_fold(*args: Any, **kwargs: Any) -> Any:
        nonlocal fold_calls
        with fold_lock:
            fold_calls += 1
            call_idx = fold_calls
        if call_idx == 1:
            worker1_started.set()
            assert worker1_release.wait(timeout=5.0)
        return orig_fold(*args, **kwargs)

    monkeypatch.setattr(context_service_mod, "_fold_bt7h_prefix_state", _gated_fold)

    c1 = asyncio.create_task(
        ctx._prepare_bt7h_eval_inputs(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=1,
        )
    )
    for _ in range(200):
        if worker1_started.is_set():
            break
        await asyncio.sleep(0.01)
    assert worker1_started.is_set()

    c1.cancel()
    with pytest.raises(asyncio.CancelledError):
        await c1

    c2 = asyncio.create_task(
        ctx._prepare_bt7h_eval_inputs(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            effective_cursor=None,
            limit=1,
        )
    )
    for _ in range(5):
        await asyncio.sleep(0.01)
    assert fold_calls == 1
    assert not c2.done()

    worker1_release.set()
    tail_2, state_2, trunc_2 = await c2
    assert fold_calls == 2
    assert len(tail_2) == 1
    assert state_2 is not None
    assert trunc_2 is True
    assert len(ctx._bt7h_eval_inflight) == 0


async def test_trend_magic_mtf_table_on_bar_close_excludes_forming_bar(
    tmp_path: Path,
) -> None:
    """Contract: With default confirmation_timing='on_bar_close', live MTF table excludes
    the open forming bar and matches the Trend Magic line's last closed point.

    Defect caught: _load_trend_magic_mtf_inputs hardcoded include_forming=True in live mode,
    causing the MTF table dot/level to flip on forming ticks while the line stayed on closed bars.
    """
    reopen_1800 = _ny_ts(2026, 12, 8, 18, 0)
    reopen_1801 = _ny_ts(2026, 12, 8, 18, 1)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    app, upstream, tg_client = _new_test_app(tmp_path, clock=lambda: reopen_1801)
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            start_15m = _ny_ts(2026, 12, 7, 18, 0)
            raw_15m = _build_session_bars_until(
                start_15m, close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            bull_15m = [
                _make_bar(
                    b.time,
                    5000.0 + i * 2.0,
                    5003.0 + i * 2.0,
                    4999.0 + i * 2.0,
                    5002.0 + i * 2.0,
                    volume=100.0 + i,
                )
                for i, b in enumerate(raw_15m)
            ]
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bull_15m,
                root_symbol="MES",
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bull_15m[0].time,
                close_1700,
                status="COMPLETE",
            )
            crash_tick = NormalizedTick(
                contract_id=cid,
                live_mode=False,
                timestamp_utc_sec=reopen_1800 + 30,
                price=4500.0,
                volume=25.0,
            )
            app.state.bar_aggregator.process_tick(
                crash_tick, now_utc=reopen_1801, root_symbol="MES"
            )
            ctx = app.state.chart_context_service
            await _setup_live_tm_pane(
                ctx, cid=cid, pane_tf="15m", mtf_timeframes=["15m"]
            )

            listed = await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            ind = listed["indicators"][0]
            assert ind["confirmation_timing"] == "on_bar_close"
            line_pts = ind["outputs"]["lines"][0]["points"]
            last_line_pt = line_pts[-1]
            expected_dir = "bull" if last_line_pt["color"] == "#2962ff" else "bear"
            assert expected_dir == "bull"

            row = ind["outputs"]["tables"][0]["rows"][0]
            assert row["timeframe"] == "15m"
            assert row["is_forming"] is False
            assert row["direction"] == expected_dir
            assert row["level"] == pytest.approx(last_line_pt["value"], rel=1e-12)

            mtf_only = await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            mtf_row = mtf_only["tables_by_indicator_id"]["tm-live-mtf"][0]["rows"][0]
            assert mtf_row["is_forming"] is False
            assert mtf_row["direction"] == expected_dir
            assert mtf_row["level"] == pytest.approx(last_line_pt["value"], rel=1e-12)
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_on_bar_close_skips_forming_snapshot_and_live_source_keys(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: on_bar_close MTF table snapshots skip _capture_forming_state and omit
    live forming source keys (cutoff=None) from _collect_relevant_keys_with_cutoffs.

    Defect caught: Unnecessary forming-state coupling causing spurious coherence retries or
    dependence on live forming 15m/1m keys when confirmation_timing='on_bar_close'.
    """
    reopen_1801 = _ny_ts(2026, 12, 8, 18, 1)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    app, upstream, tg_client = _new_test_app(tmp_path, clock=lambda: reopen_1801)
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            start_15m = _ny_ts(2026, 12, 7, 18, 0)
            bars_15m = _build_session_bars_until(
                start_15m, close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m[0].time,
                close_1700,
                status="COMPLETE",
            )
            ctx = app.state.chart_context_service
            await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="15m",
                mtf_timeframes=["30m"],
                indicator_id="tm-30m-closed",
                confirmation_timing="on_bar_close",
            )

            ws = await ctx._ensure_workspace("default")
            pane = ws.panes["pane-1"]
            records = list(ws.active_indicators["pane-1"].values())
            rel_keys = ctx._collect_relevant_keys_with_cutoffs(
                records,
                pane.to_dict(),
                effective_cursor=None,
                replay_cutoff_utc=None,
                include_mtf_table=True,
                now_utc=reopen_1801,
                tables_only=True,
            )
            assert not any(cutoff is None for _, cutoff in rel_keys), (
                f"Expected no cutoff=None forming keys for on_bar_close MTF: {rel_keys}"
            )

            capture_calls = 0
            orig_capture = ctx._capture_forming_state

            def _spy_capture(*args: Any, **kwargs: Any) -> Any:
                nonlocal capture_calls
                capture_calls += 1
                return orig_capture(*args, **kwargs)

            monkeypatch.setattr(ctx, "_capture_forming_state", _spy_capture)
            await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            await ctx.list_indicators(workspace_id="default", pane_id="pane-1")
            assert capture_calls == 0
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def test_trend_magic_mtf_ignores_intrabar_show_mtf_table_false_for_forming_rev(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: An intrabar TrendMagic indicator with show_mtf_table=False does not
    activate forming_snapshot / forming_rev checks during get_mtf_table().

    Defect caught: _compute_mtf_table_snapshot checking confirmation_timing=='intrabar'
    without checking show_mtf_table, causing spurious forming_rev retries/503s for an
    on_bar_close MTF table coexisting with a table-less intrabar TrendMagic indicator.
    """
    reopen_1801 = _ny_ts(2026, 12, 8, 18, 1)
    close_1700 = _ny_ts(2026, 12, 8, 17, 0)
    app, upstream, tg_client = _new_test_app(tmp_path, clock=lambda: reopen_1801)
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.H26"
            start_15m = _ny_ts(2026, 12, 7, 18, 0)
            bars_15m = _build_session_bars_until(
                start_15m, close_1700, "15m", tf_sec=900, root_symbol="MES"
            )
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m,
                root_symbol="MES",
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15m[0].time,
                close_1700,
                status="COMPLETE",
            )
            ctx = app.state.chart_context_service
            await _setup_live_tm_pane(
                ctx,
                cid=cid,
                pane_tf="15m",
                mtf_timeframes=["15m"],
                indicator_id="tm-closed-table",
                confirmation_timing="on_bar_close",
            )
            no_table_intrabar_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-intrabar-no-table",
                "name": "TM Intrabar No Table",
                "mode": "live_indicator",
                "confirmation_timing": "intrabar",
                "repaint_allowed": True,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 3,
                    "atr_period": 3,
                    "show_mtf_table": False,
                },
            }
            v2 = await ctx.validate_indicator(tier="rule_spec", rule_spec=no_table_intrabar_spec)
            p2 = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=no_table_intrabar_spec,
                spec_digest=v2["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=no_table_intrabar_spec,
                spec_digest=v2["spec_digest"],
                preview_token=p2["preview_token"],
            )

            rev_box = [1]
            monkeypatch.setattr(ctx, "_forming_snapshot_provider", lambda *_a: ({}, rev_box[0]))
            monkeypatch.setattr(ctx, "_forming_rev_provider", lambda *_a: rev_box[0])
            orig_eval = ctx._evaluate_mtf_tables_only

            async def _bump_during_eval(*args: Any, **kwargs: Any) -> Any:
                rev_box[0] += 1
                return await orig_eval(*args, **kwargs)

            monkeypatch.setattr(ctx, "_evaluate_mtf_tables_only", _bump_during_eval)

            mtf_resp = await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            row = mtf_resp["tables_by_indicator_id"]["tm-closed-table"][0]["rows"][0]
            assert row["status"] == "ok"
            assert row["is_forming"] is False
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def _tradable_405m_series(
    start_ts: int,
    count: int,
    *,
    root_symbol: str = "MES",
    prices: Callable[[int], tuple[float, float, float, float]] | None = None,
) -> list[OHLCVBar]:
    """Build `count` contiguous tradable closed 405m bars across CME breaks/weekends/holidays."""
    bars: list[OHLCVBar] = []
    cur = first_bucket_open_at_or_after(start_ts, "405m")
    while len(bars) < count:
        b_open, b_end = bucket_bounds(cur, "405m", root_symbol=root_symbol)
        if has_open_session_in_range(b_open, b_end, root_symbol=root_symbol):
            idx = len(bars)
            if prices is not None:
                op, hi, lo, cl = prices(idx)
            else:
                op = 6000.0 + idx * 1.5
                cl = op + 1.0
                hi = cl + 1.0
                lo = op - 1.0
            bars.append(_make_bar(b_open, op, hi, lo, cl, volume=100.0 + idx))
        cur = first_bucket_open_at_or_after(b_end, "405m")
    return bars


def test_405m_gate_dr002_bucket_alignment_conflict_gap_suffix_and_state_immutability() -> None:
    """Contract: DR-002 normalizer collapses identical duplicates, rejects off-grid/closed-session
    bars, fails closed on OHLC conflicts, isolates trailing clean suffix after positional gaps
    (across daily/weekend/holiday breaks), separates cci_valid from age_certainty, and preserves
    immutable committed TrendMagicState under repeated forming updates.

    Defect caught: Off-grid/duplicate bars falsely satisfying 20-bar warmup or triggering Block,
    conflicting OHLC silently picked, gap-corrupted CCI treated as valid, or forming ticks mutating
    committed regime_bars/regime_flip_observed.
    """
    assert CANONICAL_405M_WARMUP == 20
    # Start across MLK Day early close + weekend + daily 17:00-18:00 ET breaks (2026-01-16..23)
    start_ts = _ny_ts(2026, 1, 15, 18, 0)
    # 19 bars flat @ 100 + 20th bar huge spike -> would trigger >130 CCI if 20 bars counted
    aligned_20 = _tradable_405m_series(
        start_ts,
        20,
        prices=lambda idx: (
            (100.0, 101.0, 99.0, 100.0) if idx < 19 else (100.0, 125.0, 100.0, 124.0)
        ),
    )
    last_open, last_close = bucket_bounds(aligned_20[-1].time, "405m", root_symbol="MES")

    # Control: 20 aligned tradable buckets -> ok + Spike Block
    gate_20 = compute_canonical_405m_gate_from_bars(
        aligned_20,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=last_close,
        expected_closed_end_utc=last_close,
    )
    assert gate_20.source_status == "ok"
    assert gate_20.level == "block"
    assert gate_20.reason_code == "cci_spike"
    assert gate_20.age_certainty == "lower_bound"
    assert gate_20.tm_age == 1

    # 19 distinct + duplicate + off-grid + closed-session bar -> stays warmup (NO Block)
    dup_bar = copy.copy(aligned_20[5])
    off_grid_bar = _make_bar(aligned_20[0].time + 60, 100.0, 101.0, 99.0, 100.0)
    sat_closed_open = _ny_ts(2026, 1, 17, 12, 0)
    sat_b_open, _ = bucket_bounds(sat_closed_open, "405m", root_symbol="MES")
    closed_session_bar = _make_bar(sat_b_open, 100.0, 101.0, 99.0, 100.0)

    bars_19_plus_noise = [*aligned_20[:19], dup_bar, off_grid_bar, closed_session_bar]
    end_19 = bucket_bounds(aligned_20[18].time, "405m", root_symbol="MES")[1]
    norm_19 = normalize_canonical_405m_gate_input(
        bars_19_plus_noise,
        root_symbol="MES",
        effective_as_of_utc=end_19,
        expected_closed_end_utc=end_19,
    )
    assert norm_19.canonical_status == "warmup"
    assert len(norm_19.valid_bars) == 19
    gate_19 = compute_canonical_405m_gate_from_bars(
        bars_19_plus_noise,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=end_19,
        expected_closed_end_utc=end_19,
    )
    assert gate_19.source_status == "warmup"
    assert gate_19.level == "unavailable"
    assert gate_19.cci is None
    assert gate_19.source_bar_time == aligned_20[18].time
    assert gate_19.source_bar_close_utc == end_19

    # Conflicting OHLC on same b_open -> fails closed to corrupted (null, null)
    conflicting_bar = _make_bar(aligned_20[5].time, 100.0, 105.0, 99.0, 102.0)
    gate_conflict = compute_canonical_405m_gate_from_bars(
        [*aligned_20, conflicting_bar],
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=last_close,
        expected_closed_end_utc=last_close,
    )
    assert gate_conflict.source_status == "corrupted"
    assert gate_conflict.level == "unavailable"
    assert gate_conflict.source_bar_time is None
    assert gate_conflict.source_bar_close_utc is None

    # Non-boolean truthy is_closed=1 must be rejected strictly (`bar.is_closed is not True`)
    b19 = aligned_20[19]
    nonbool_last = OHLCVBar(
        b19.time, b19.open, b19.high, b19.low, b19.close, b19.volume, True
    )
    object.__setattr__(nonbool_last, "is_closed", 1)
    gate_nonbool = compute_canonical_405m_gate_from_bars(
        [*aligned_20[:19], nonbool_last],
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=last_close,
        expected_closed_end_utc=last_close,
    )
    assert gate_nonbool.source_status == "stale"
    assert gate_nonbool.level == "unavailable"

    # Missing recent bucket inside latest 20 buckets (19*100 + 101 with missing bar at index 19)
    series_25 = _tradable_405m_series(
        start_ts,
        25,
        prices=lambda idx: (
            (100.0, 101.0, 99.0, 100.0) if idx < 24 else (100.0, 125.0, 100.0, 124.0)
        ),
    )
    end_25 = bucket_bounds(series_25[-1].time, "405m", root_symbol="MES")[1]
    gapped_recent = [*series_25[:19], *series_25[20:]]  # only 5 clean suffix bars after gap
    gate_incomplete = compute_canonical_405m_gate_from_bars(
        gapped_recent,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=end_25,
        expected_closed_end_utc=end_25,
    )
    assert gate_incomplete.source_status == "incomplete"
    assert gate_incomplete.level == "unavailable"
    assert gate_incomplete.cci is None
    assert gate_incomplete.tm_age is None
    assert gate_incomplete.age_certainty == "unavailable"
    assert gate_incomplete.source_bar_time == series_25[-1].time
    assert gate_incomplete.source_bar_close_utc == end_25

    # Gap BEFORE regime (>= 20 clean suffix bars, no flip in suffix) -> lower_bound
    series_30 = _tradable_405m_series(start_ts, 30)
    end_30 = bucket_bounds(series_30[-1].time, "405m", root_symbol="MES")[1]
    gap_before = [*series_30[:5], *series_30[6:]]  # 24 clean suffix bars -> 5 TM points
    gate_gap_before = compute_canonical_405m_gate_from_bars(
        gap_before,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=end_30,
        expected_closed_end_utc=end_30,
    )
    assert gate_gap_before.source_status == "ok"
    assert gate_gap_before.age_certainty == "lower_bound"
    assert gate_gap_before.tm_age == 5
    assert gate_gap_before.reason_code == "age_unproven"

    # Flip AFTER gap -> exact age (drop gently so signed_cci <= 130 -> ok, not block)
    series_flip = _tradable_405m_series(
        start_ts,
        30,
        prices=lambda idx: (
            (100.0 + idx * 0.25, 101.0 + idx * 0.25, 99.0 + idx * 0.25, 100.5 + idx * 0.25)
            if idx < 27
            else (
                104.0 - (idx - 27) * 0.3,
                105.0 - (idx - 27) * 0.3,
                102.0 - (idx - 27) * 0.3,
                103.0 - (idx - 27) * 0.3,
            )
        ),
    )
    end_flip = bucket_bounds(series_flip[-1].time, "405m", root_symbol="MES")[1]
    gap_then_flip = [*series_flip[:4], *series_flip[5:]]  # gap at index 4; suffix length 25
    gate_flip = compute_canonical_405m_gate_from_bars(
        gap_then_flip,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=end_flip,
        expected_closed_end_utc=end_flip,
    )
    assert gate_flip.source_status == "ok"
    assert gate_flip.age_certainty == "exact"
    assert gate_flip.tm_dir == "bear"
    assert gate_flip.tm_age == 3
    assert gate_flip.level == "ok"
    assert gate_flip.action_label == "OK (2-Way)"

    # Repeated forming updates fold from committed state without mutating it
    committed: TrendMagicState | None = None
    for bar in series_flip[:26]:
        committed, _ = step_trend_magic(committed, bar)
    assert committed is not None
    snapshot_before = dataclasses.asdict(committed)
    forming_1 = _make_bar(series_flip[26].time, 112.0, 114.0, 90.0, 91.0, is_closed=False)
    forming_2 = _make_bar(series_flip[26].time, 112.0, 116.0, 110.0, 115.0, is_closed=False)
    _, pt_f1 = step_trend_magic(committed, forming_1)
    _, pt_f2 = step_trend_magic(committed, forming_2)
    assert dataclasses.asdict(committed) == snapshot_before
    assert pt_f1 is not None and pt_f2 is not None
    assert pt_f1.flipped is True and pt_f1.regime_bars == 1 and pt_f1.regime_flip_observed is True
    assert (
        pt_f2.flipped is False
        and pt_f2.regime_bars == committed.regime_bars + 1
        and pt_f2.regime_flip_observed is False
    )


async def test_405m_gate_dr001_chart_forming_isolation_cold_and_cached_and_omitted_405m(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: DR-001 Chart adapter preserves usable gate_405m when forming-only 15m live
    source is corrupted (closed_corrupted=False, corrupted=True) on BOTH cold and cached reads,
    issues zero extra Parquet reads for Gate, and sets gate_405m=None when '405m' is omitted.

    Defect caught: Forming-bar corruption leaking into closed_corrupted and breaking Gate on cold
    or cached read, extra storage I/O for Gate, or omitting '405m' still fetching/rendering Gate.
    """
    start_ts = _ny_ts(2026, 11, 2, 18, 0)
    bars_405 = _tradable_405m_series(
        start_ts,
        25,
        prices=lambda idx: (
            (5990.0 + idx * 0.5, 5992.0 + idx * 0.5, 5989.0 + idx * 0.5, 5991.0 + idx * 0.5)
            if idx < 22
            else (
                5980.0 - (idx - 22),
                5981.0 - (idx - 22),
                5975.0 - (idx - 22),
                5976.0 - (idx - 22),
            )
        ),
    )
    _, last_405_close = bucket_bounds(bars_405[-1].time, "405m", root_symbol="MES")
    next_405_open = first_bucket_open_at_or_after(last_405_close, "405m")
    now_utc = next_405_open + 300

    app, upstream, tg_client = _new_test_app(tmp_path, clock=lambda: now_utc)
    try:
        async with app.router.lifespan_context(app):
            cid = "CON.F.US.MES.Z26"
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "405m"),
                bars_405,
                root_symbol="MES",
                now_utc=now_utc,
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "405m"),
                bars_405[0].time,
                last_405_close,
                status="COMPLETE",
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                next_405_open,
                now_utc,
                status="CORRUPTED",
            )
            # Seed complete 15m source bars covering all 25 405m bars (up to last_405_close)
            # so 15m -> 405m resampling has 25 closed 405m bars while forming 15m is CORRUPTED
            bars_15: list[OHLCVBar] = []
            for b405 in bars_405:
                b405_open, b405_end = bucket_bounds(b405.time, "405m", root_symbol="MES")
                c15 = b405_open
                while c15 < b405_end:
                    if has_open_session_in_range(c15, c15 + 900, root_symbol="MES"):
                        bars_15.append(
                            _make_bar(
                                c15,
                                b405.open,
                                b405.high,
                                b405.low,
                                b405.close,
                                b405.volume / 27.0,
                            )
                        )
                    c15 += 900
            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15,
                root_symbol="MES",
                now_utc=now_utc,
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15[0].time,
                last_405_close,
                status="COMPLETE",
            )

            ctx = app.state.chart_context_service
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )

            read_calls: list[str] = []
            orig_read = app.state.parquet_store.read_bars

            async def _counting_read(key: StorageDatasetKey, *args: Any, **kwargs: Any) -> Any:
                read_calls.append(key.timeframe)
                return await orig_read(key, *args, **kwargs)

            monkeypatch.setattr(app.state.parquet_store, "read_bars", _counting_read)

            cov_calls: list[str] = []
            orig_cov = app.state.sqlite_store.get_coverage_intervals

            async def _counting_cov(key: StorageDatasetKey, *args: Any, **kwargs: Any) -> Any:
                cov_calls.append(key.timeframe)
                return await orig_cov(key, *args, **kwargs)

            monkeypatch.setattr(app.state.sqlite_store, "get_coverage_intervals", _counting_cov)

            fence_calls: list[str] = []
            orig_fences = app.state.sqlite_store.get_startup_pending_fences

            async def _counting_fences(
                key: StorageDatasetKey | None = None, **kwargs: Any
            ) -> Any:
                fence_calls.append(key.timeframe if key is not None else "all")
                return await orig_fences(key=key, **kwargs)

            monkeypatch.setattr(
                app.state.sqlite_store, "get_startup_pending_fences", _counting_fences
            )

            spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-gate-intrabar",
                "name": "TM Gate Intrabar",
                "mode": "live_indicator",
                "confirmation_timing": "intrabar",
                "repaint_allowed": True,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "show_mtf_table": True,
                    "mtf_timeframes": ["405m", "15m"],
                },
            }
            val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
            prev = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=val["spec_digest"],
            )
            await ctx.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=val["spec_digest"],
                preview_token=prev["preview_token"],
            )

            # Cold read via get_mtf_table (clear MTF cache populated by apply_indicator)
            ctx._mtf_closed_bar_cache.clear()
            read_calls.clear()
            cov_calls.clear()
            fence_calls.clear()
            cold_resp = await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            cold_tbl = cold_resp["tables_by_indicator_id"]["tm-gate-intrabar"][0]
            assert cold_tbl["rows"][0]["timeframe"] == "405m"
            assert cold_tbl["rows"][0]["status"] == "corrupted"
            assert cold_tbl["gate_405m"] is not None
            assert cold_tbl["gate_405m"]["source_status"] == "ok"
            assert cold_tbl["gate_405m"]["level"] == "block"
            assert cold_tbl["gate_405m"]["action_label"] == "NO SHORT (Spike)"
            assert read_calls == ["15m"]  # shared source fetch only, zero extra Gate read
            # Single SQLite coverage/fence fetch per key: 405m(405m, 15m) + 15m(15m) = 3 total
            assert sorted(cov_calls) == ["15m", "15m", "405m"]
            assert sorted(fence_calls) == ["15m", "15m", "405m"]

            # Cached read via get_mtf_table
            read_calls.clear()
            cov_calls.clear()
            fence_calls.clear()
            cached_resp = await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            cached_tbl = cached_resp["tables_by_indicator_id"]["tm-gate-intrabar"][0]
            assert cached_tbl["rows"][0]["status"] == "corrupted"
            assert cached_tbl["gate_405m"] == cold_tbl["gate_405m"]
            assert read_calls == []
            assert cov_calls == []
            assert fence_calls == []

            # on_bar_close mode with forming-bucket CORRUPTED span after expected_closed_end_utc:
            # closed_corrupted must remain False so Gate stays usable (P1-001)
            close_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-gate-close",
                "name": "TM Gate Close",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "show_mtf_table": True,
                    "mtf_timeframes": ["405m", "15m"],
                },
            }
            v_close = await ctx.validate_indicator(tier="rule_spec", rule_spec=close_spec)
            ctx._mtf_closed_bar_cache.clear()
            read_calls.clear()
            cov_calls.clear()
            fence_calls.clear()
            p_close = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=close_spec,
                spec_digest=v_close["spec_digest"],
            )
            close_tbl = p_close["tables"][0]
            assert close_tbl["rows"][0]["status"] == "corrupted"
            assert close_tbl["gate_405m"] == cold_tbl["gate_405m"]
            assert cov_calls.count("405m") == 1
            assert fence_calls.count("405m") == 1

            # Custom intrabar TF (90m from 15m) preserves forming-bucket corrupted=True (P2-002)
            custom_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-gate-custom90",
                "name": "TM Gate Custom 90m",
                "mode": "live_indicator",
                "confirmation_timing": "intrabar",
                "repaint_allowed": True,
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "show_mtf_table": True,
                    "mtf_timeframes": ["90m", "405m", "15m"],
                },
            }
            v_c90 = await ctx.validate_indicator(tier="rule_spec", rule_spec=custom_spec)
            ctx._mtf_closed_bar_cache.clear()
            p_c90 = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=custom_spec,
                spec_digest=v_c90["spec_digest"],
            )
            c90_tbl = p_c90["tables"][0]
            assert c90_tbl["rows"][0]["timeframe"] == "90m"
            assert c90_tbl["rows"][0]["status"] == "corrupted"
            assert c90_tbl["gate_405m"] == cold_tbl["gate_405m"]

            # Omitting '405m' from mtf_timeframes sets gate_405m=None with zero 405m fetches
            no_405_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-no-405",
                "name": "TM No 405",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "detection_rule": {
                    "kind": "trend_magic",
                    "cci_period": 20,
                    "atr_period": 5,
                    "show_mtf_table": True,
                    "mtf_timeframes": ["15m"],
                },
            }
            v_no = await ctx.validate_indicator(tier="rule_spec", rule_spec=no_405_spec)
            read_calls.clear()
            p_no = await ctx.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=no_405_spec,
                spec_digest=v_no["spec_digest"],
            )
            no_405_tbl = p_no["tables"][0]
            assert no_405_tbl["gate_405m"] is None
            assert "405m" not in read_calls

            # Replay mode with forming-bucket CORRUPTED span after expected_closed_end_utc (P1-001)
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "replay",
                        "replay_cursor_time": now_utc,
                    }
                ],
            )
            ctx._mtf_closed_bar_cache.clear()
            read_calls.clear()
            cov_calls.clear()
            fence_calls.clear()
            replay_resp = await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            replay_tbl = replay_resp["tables_by_indicator_id"]["tm-gate-intrabar"][0]
            assert replay_tbl["rows"][0]["status"] == "corrupted"
            assert replay_tbl["gate_405m"] == cold_tbl["gate_405m"]
            assert sorted(cov_calls) == ["15m", "15m", "405m"]
            assert sorted(fence_calls) == ["15m", "15m", "405m"]

            # Target 405m forming-only + 15m closed-range corruption in live mode:
            # q_source skipped (zero extra SQLite reads) AND fails closed to corrupted
            # on both cold and cached reads.
            await ctx.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "405m"),
                next_405_open,
                now_utc,
                status="CORRUPTED",
            )
            await app.state.sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", False, cid, "15m"),
                bars_15[0].time,
                bars_15[0].time + 900,
                status="CORRUPTED",
            )
            ctx._mtf_closed_bar_cache.clear()
            cov_calls.clear()
            fence_calls.clear()
            t405_resp = await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            t405_tbl = t405_resp["tables_by_indicator_id"]["tm-gate-intrabar"][0]
            assert t405_tbl["rows"][0]["status"] == "corrupted"
            assert t405_tbl["gate_405m"] is not None
            assert t405_tbl["gate_405m"]["source_status"] == "corrupted"
            assert t405_tbl["gate_405m"]["level"] == "unavailable"
            assert sorted(cov_calls) == ["15m", "405m"]
            assert sorted(fence_calls) == ["15m", "405m"]

            cov_calls.clear()
            fence_calls.clear()
            t405_cached_resp = await ctx.get_mtf_table(workspace_id="default", pane_id="pane-1")
            t405_cached_tbl = t405_cached_resp["tables_by_indicator_id"]["tm-gate-intrabar"][0]
            assert t405_cached_tbl["rows"][0]["status"] == "corrupted"
            assert t405_cached_tbl["gate_405m"] is not None
            assert t405_cached_tbl["gate_405m"]["source_status"] == "corrupted"
            assert t405_cached_tbl["gate_405m"]["level"] == "unavailable"
            assert cov_calls == []
            assert fence_calls == []
    finally:
        await tg_client.aclose()
        await upstream.aclose()


def test_405m_gate_dr001_shared_cutoff_parity_stale_holiday_and_age_7_vs_8_divergence() -> None:
    """Contract: DR-001 shared-cutoff parity between Chart and Telegram, stale close detection,
    holiday/weekend closed-horizon non-staleness, and bounded-window age=7 vs age=8 divergence.

    Defect caught: Chart/Telegram Gate mismatch on identical closed bars, false staleness over
    weekends/holidays, or failure to detect genuine open-session staleness.
    """
    from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone
    from app.engine.bt7h_signals import build_mtf_feature_snapshot, format_bt7h_telegram_message

    start_ts = _ny_ts(2026, 11, 2, 18, 0)
    bars_27 = _tradable_405m_series(
        start_ts,
        27,
        prices=lambda idx: (
            5900.0 + idx * 1.0,
            5902.0 + idx * 1.0,
            5899.0 + idx * 1.0,
            5901.0 + idx * 1.0,
        ),
    )
    _, trigger_close = bucket_bounds(bars_27[-1].time, "405m", root_symbol="MES")
    rule = TrendMagicDetectionRule(kind="trend_magic", mtf_timeframes=["405m"])

    chart_table = compute_trend_magic_mtf_table(
        rule,
        {
            "405m": TrendMagicMtfTimeframeInput(
                timeframe="405m",
                closed_bars=bars_27,
                closed_corrupted=False,
                root_symbol="MES",
            )
        },
        contract_id="CON.F.US.MES.Z26",
        as_of_time=trigger_close,
        root_symbol="MES",
    )
    chart_gate = chart_table["gate_405m"]
    assert chart_gate is not None
    assert chart_gate["level"] == "caution"
    assert chart_gate["reason_code"] == "late_trend"
    assert chart_gate["tm_age"] == 8
    assert chart_gate["age_certainty"] == "lower_bound"

    zone = BT7HZone(
        zone_id="z-parity",
        kind="LOW",
        provider="topstepx",
        live_mode=True,
        contract_id="CON.F.US.MES.Z26",
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=bars_27[0].time,
        bar2_time_utc=bars_27[1].time,
        activated_at_close_utc=bars_27[1].time + 24_300,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=5890.0,
        mid=5900.0,
        top=5910.0,
        status="ACTIVE",
    )
    prev_135 = _make_bar(trigger_close - 2 * 8100, 5902.0, 5904.0, 5901.0, 5903.0)
    curr_135 = _make_bar(trigger_close - 8100, 5901.0, 5906.0, 5899.0, 5905.0)
    snap = build_mtf_feature_snapshot(
        bars_by_tf={"405m": bars_27, "135m": [prev_135, curr_135]},
        zone=zone,
        prev_135m=prev_135,
        curr_135m=curr_135,
        trigger_close_utc=trigger_close,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert snap.by_timeframe["405m"].tm_age == chart_gate["tm_age"]
    assert snap.by_timeframe["405m"].age_certainty == chart_gate["age_certainty"]
    assert snap.by_timeframe["405m"].gate_cci == pytest.approx(chart_gate["cci"], rel=1e-12)
    tg_msg = format_bt7h_telegram_message(
        event_id="evt-parity",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=curr_135,
        trigger_close_utc=trigger_close,
        snapshot=snap,
    )
    assert tg_msg.splitlines()[-1] == (
        f"🟡 CAUTION LONG (Late · Age ≥8, CCI {chart_gate['cci']:+.0f})"
    )

    chart_26 = compute_trend_magic_mtf_table(
        rule,
        {
            "405m": TrendMagicMtfTimeframeInput(
                timeframe="405m",
                closed_bars=bars_27[1:],
                closed_corrupted=False,
                root_symbol="MES",
            )
        },
        contract_id="CON.F.US.MES.Z26",
        as_of_time=trigger_close,
        root_symbol="MES",
    )["gate_405m"]
    assert chart_26["tm_age"] == 7
    assert chart_26["level"] == "unavailable"
    assert chart_26["reason_code"] == "age_unproven"
    assert chart_26["cci"] == pytest.approx(chart_gate["cci"], rel=1e-12)

    stale_horizon = trigger_close + 2 * 24_300
    gate_stale = compute_canonical_405m_gate_from_bars(
        bars_27,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=stale_horizon,
    )
    assert gate_stale.source_status == "stale"
    assert gate_stale.level == "unavailable"
    assert gate_stale.source_bar_time == bars_27[-1].time
    assert gate_stale.source_bar_close_utc == trigger_close

    fri_close_horizon = _ny_ts(2026, 11, 6, 17, 0)
    fri_bars = _tradable_405m_series(_ny_ts(2026, 10, 25, 18, 0), 40)
    fri_bars_causal = [
        b
        for b in fri_bars
        if bucket_bounds(b.time, "405m", root_symbol="MES")[1] <= fri_close_horizon
    ][-20:]
    assert len(fri_bars_causal) == 20
    sun_10_00 = _ny_ts(2026, 11, 8, 10, 0)
    gate_weekend = compute_canonical_405m_gate_from_bars(
        fri_bars_causal,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=sun_10_00,
    )
    assert gate_weekend.source_status == "ok"

    # P2-001: NaN close in 20th 405m bar fails closed to corrupted (null, null) without
    # crashing compute_canonical_405m_gate_from_bars or compute_trend_magic_mtf_table
    nan_bars = list(fri_bars_causal)
    b_last = nan_bars[-1]
    nan_bars[-1] = OHLCVBar(
        b_last.time, b_last.open, b_last.high, b_last.low, float("nan"), b_last.volume, True
    )
    gate_nan = compute_canonical_405m_gate_from_bars(
        nan_bars,
        root_symbol="MES",
        asset_class="FUT",
        effective_as_of_utc=sun_10_00,
    )
    assert gate_nan.source_status == "corrupted"
    assert gate_nan.level == "unavailable"
    assert gate_nan.source_bar_time is None
    assert gate_nan.source_bar_close_utc is None

    nan_tbl = compute_trend_magic_mtf_table(
        rule,
        {
            "405m": TrendMagicMtfTimeframeInput(
                timeframe="405m",
                closed_bars=nan_bars,
                closed_corrupted=False,
                root_symbol="MES",
            )
        },
        contract_id="CON.F.US.MES.Z26",
        as_of_time=sun_10_00,
        root_symbol="MES",
    )
    assert len(nan_tbl["rows"]) == 1
    assert nan_tbl["gate_405m"] is not None
    assert nan_tbl["gate_405m"]["source_status"] == "corrupted"
    assert nan_tbl["gate_405m"]["source_bar_time"] is None
    assert nan_tbl["gate_405m"]["source_bar_close_utc"] is None
    assert nan_tbl["gate_405m"]["level"] == "unavailable"

    # P1-002: _sanitize_gate_405m_at_cursor rejects unhashable enum values (e.g. list)
    # without raising TypeError while preserving the containing MTF table.
    from app.agent.context_service import (
        _sanitize_gate_405m_at_cursor,
        _validate_and_copy_mtf_table,
    )

    assert (
        _sanitize_gate_405m_at_cursor(
            {"asset_class": []}, cursor=None, expected_cutoff_utc=None
        )
        is None
    )
    malformed_tbl = dict(nan_tbl)
    malformed_tbl["gate_405m"] = {**nan_tbl["gate_405m"], "asset_class": []}
    sanitized_tbl = _validate_and_copy_mtf_table(
        malformed_tbl,
        cursor=None,
        expected_cutoff_utc=None,
        expected_contract_id="CON.F.US.MES.Z26",
        expected_live_mode=False,
        expected_pane_timeframe=nan_tbl["pane_timeframe"],
    )
    assert sanitized_tbl is not None
    assert len(sanitized_tbl["rows"]) == 1
    assert sanitized_tbl["gate_405m"] is None

    # P1-002 (Round 5): close=None in 20th 405m bar fails closed without raising TypeError
    none_bars = list(fri_bars_causal)
    none_last = OHLCVBar(
        b_last.time, b_last.open, b_last.high, b_last.low, b_last.close, b_last.volume, True
    )
    object.__setattr__(none_last, "close", None)
    none_bars[-1] = none_last
    none_tbl = compute_trend_magic_mtf_table(
        rule,
        {
            "405m": TrendMagicMtfTimeframeInput(
                timeframe="405m",
                closed_bars=none_bars,
                closed_corrupted=False,
                root_symbol="MES",
            )
        },
        contract_id="CON.F.US.MES.Z26",
        as_of_time=sun_10_00,
        root_symbol="MES",
    )
    assert len(none_tbl["rows"]) == 1
    assert none_tbl["gate_405m"] is not None
    assert none_tbl["gate_405m"]["source_status"] == "corrupted"
    assert none_tbl["gate_405m"]["level"] == "unavailable"

    # P2-R04-001: Inverted OHLC bounds (close > high: O=100, H=101, L=99, C=150) fail closed
    # to corrupted / N/A in BOTH Chart and Telegram.
    oob_bars = list(fri_bars_causal)
    oob_bars[-1] = OHLCVBar(b_last.time, 100.0, 101.0, 99.0, 150.0, b_last.volume, True)
    oob_tbl = compute_trend_magic_mtf_table(
        rule,
        {
            "405m": TrendMagicMtfTimeframeInput(
                timeframe="405m",
                closed_bars=oob_bars,
                closed_corrupted=False,
                root_symbol="MES",
            )
        },
        contract_id="CON.F.US.MES.Z26",
        as_of_time=sun_10_00,
        root_symbol="MES",
    )
    assert oob_tbl["gate_405m"] is not None
    assert oob_tbl["gate_405m"]["source_status"] == "corrupted"
    assert oob_tbl["gate_405m"]["level"] == "unavailable"

    oob_close = bucket_bounds(b_last.time, "405m", root_symbol="MES")[1]
    oob_prev_135 = _make_bar(oob_close - 2 * 8100, 100.0, 101.0, 99.0, 100.5)
    oob_curr_135 = _make_bar(oob_close - 8100, 100.5, 102.0, 99.5, 101.0)
    oob_snap = build_mtf_feature_snapshot(
        bars_by_tf={"405m": oob_bars, "135m": [oob_prev_135, oob_curr_135]},
        zone=zone,
        prev_135m=oob_prev_135,
        curr_135m=oob_curr_135,
        trigger_close_utc=oob_close,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert oob_snap.gate_405m_source_status == "corrupted"
    oob_tg = format_bt7h_telegram_message(
        event_id="evt-oob-corrupted",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=zone,
        case_type="CASE_1_SUPER_REVERSE",
        curr_135m=oob_curr_135,
        trigger_close_utc=oob_close,
        snapshot=oob_snap,
    )
    assert oob_tg.endswith("\n⚪ 405m GATE [FUT]: N/A")

    # P1-001 (Round 6): Positional TrendMagicMtfTimeframeInput compatibility preserves root_symbol
    # as the 7th positional argument (index 6) ahead of closed_corrupted.
    pos_tf = TrendMagicMtfTimeframeInput("405m", (), None, None, 0, False, "MES")
    assert pos_tf.root_symbol == "MES"
    assert pos_tf.closed_corrupted is None

    # P1-002 (Round 6): Strict int guard on bar.time rejects None and float timestamps
    # cleanly to corrupted (None, None) without raising TypeError or leaking float timestamps.
    for bad_time in (None, float(b_last.time)):
        bad_time_bars = list(fri_bars_causal)
        bt_last = OHLCVBar(
            b_last.time, b_last.open, b_last.high, b_last.low, b_last.close, b_last.volume, True
        )
        object.__setattr__(bt_last, "time", bad_time)
        bad_time_bars[-1] = bt_last
        bt_gate = compute_canonical_405m_gate_from_bars(
            bad_time_bars,
            root_symbol="MES",
            asset_class="FUT",
            effective_as_of_utc=sun_10_00,
        )
        assert bt_gate.source_status == "corrupted"
        assert bt_gate.source_bar_time is None
        assert bt_gate.source_bar_close_utc is None
        bt_tbl = compute_trend_magic_mtf_table(
            rule,
            {
                "405m": TrendMagicMtfTimeframeInput(
                    timeframe="405m",
                    closed_bars=bad_time_bars,
                    closed_corrupted=False,
                    root_symbol="MES",
                )
            },
            contract_id="CON.F.US.MES.Z26",
            as_of_time=sun_10_00,
            root_symbol="MES",
        )
        assert len(bt_tbl["rows"]) == 1
        assert bt_tbl["gate_405m"] is not None
        assert bt_tbl["gate_405m"]["source_status"] == "corrupted"
        assert bt_tbl["gate_405m"]["source_bar_time"] is None
        assert bt_tbl["gate_405m"]["source_bar_close_utc"] is None







