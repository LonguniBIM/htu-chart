"""Value-first tests for Trend Magic indicator, Tier 1 RuleSpec, MCP replay, and Tier 2 parity."""

from __future__ import annotations

import copy
import dataclasses
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from argon2 import PasswordHasher

from app.agent.context_service import _filter_outputs_at_cursor
from app.agent.sandbox import SandboxValidationError, validate_and_normalize_sandbox_output
from app.config import Settings
from app.engine.indicators import (
    TrendMagicDetectionRule,
    TrendMagicMtfTimeframeInput,
    TrendMagicPoint,
    TrendMagicState,
    compute_trend_magic_mtf_table,
    evaluate_rule_spec,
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
    has_open_session_in_range,
    latest_tradable_closed_bucket_end_utc,
)
from app.main import create_app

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
        cur = b_open + tf_sec
    return bars


def _new_test_app(tmp_path: Path) -> tuple[Any, httpx.AsyncClient, httpx.AsyncClient]:
    settings = Settings(
        app_password_hash=PasswordHasher().hash("trend-magic-mtf-test-password-123"),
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

