"""Value-first tests for Trend Magic indicator, Tier 1 RuleSpec, MCP replay, and Tier 2 parity."""

from __future__ import annotations

import copy
import dataclasses
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from argon2 import PasswordHasher

from app.agent.sandbox import SandboxValidationError, validate_and_normalize_sandbox_output
from app.config import Settings
from app.engine.indicators import (
    TrendMagicDetectionRule,
    TrendMagicPoint,
    TrendMagicState,
    evaluate_rule_spec,
    step_trend_magic,
    trend_magic,
    validate_rule_spec,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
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

