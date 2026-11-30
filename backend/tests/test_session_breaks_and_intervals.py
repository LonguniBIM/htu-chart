"""Unit tests for Session Breaks indicator rule and custom Globex intervals."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.indicators import evaluate_rule_spec, validate_rule_spec
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    normalize_timeframe,
    resolve_resample_source,
    timeframe_seconds,
)
from app.main import create_app
from app.storage.parquet_store import validate_resample_path

NY_TZ = ZoneInfo("America/New_York")


def _ts(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).timestamp())


def test_session_breaks_indicator_emits_globex_1800_et_transitions() -> None:
    """Contract: session_breaks emits one session_break box per new Globex session transition.

    Defect caught: Missing session_breaks evaluation or naive UTC midnight split.
    """
    bars = [
        OHLCVBar(
            time=_ts(2026, 3, 10, 17, 50),
            open=5000.0,
            high=5002.0,
            low=4999.0,
            close=5001.0,
            volume=10,
            is_closed=True,
        ),
        OHLCVBar(
            time=_ts(2026, 3, 10, 17, 55),
            open=5001.0,
            high=5003.0,
            low=5000.0,
            close=5002.0,
            volume=12,
            is_closed=True,
        ),
        OHLCVBar(
            time=_ts(2026, 3, 10, 18, 0),
            open=5002.0,
            high=5005.0,
            low=5001.0,
            close=5004.0,
            volume=20,
            is_closed=True,
        ),
        OHLCVBar(
            time=_ts(2026, 3, 10, 18, 5),
            open=5004.0,
            high=5006.0,
            low=5003.0,
            close=5005.0,
            volume=15,
            is_closed=True,
        ),
        # Midnight NY should NOT emit a session break
        OHLCVBar(
            time=_ts(2026, 3, 11, 0, 0),
            open=5005.0,
            high=5007.0,
            low=5004.0,
            close=5006.0,
            volume=18,
            is_closed=True,
        ),
        # Next Globex session at 18:00 ET next day DOES emit a session break
        OHLCVBar(
            time=_ts(2026, 3, 11, 18, 0),
            open=5006.0,
            high=5008.0,
            low=5005.0,
            close=5007.0,
            volume=25,
            is_closed=True,
        ),
    ]

    spec = validate_rule_spec(
        {
            "spec_version": "1.0",
            "name": "Session Breaks (Globex 18:00 ET)",
            "mode": "live_indicator",
            "detection_rule": {"kind": "session_breaks", "color": "#2962ff"},
        }
    )

    out = evaluate_rule_spec(spec, bars, tick_size=0.25)
    assert out["lines"] == []
    assert out["markers"] == []
    assert len(out["boxes"]) == 2
    assert out["boxes"][0]["kind"] == "session_break"
    assert out["boxes"][0]["start_time"] == _ts(2026, 3, 10, 18, 0)
    assert out["boxes"][0]["color"] == "#2962ff"
    assert out["boxes"][1]["kind"] == "session_break"
    assert out["boxes"][1]["start_time"] == _ts(2026, 3, 11, 18, 0)


def test_custom_intervals_normalization_seconds_and_resample_paths() -> None:
    """Contract: Custom intervals (45m, 135m, 405m, 7h, D) normalize, map seconds, and resample.

    Defect caught: Rejecting custom minute/hour intervals or invalid resample sources.
    """
    assert normalize_timeframe("d") == "1d"
    assert normalize_timeframe("D") == "1d"
    assert normalize_timeframe("45m") == "45m"
    assert normalize_timeframe("135m") == "135m"
    assert normalize_timeframe("405m") == "405m"
    assert normalize_timeframe("7h") == "7h"

    for bad in ("0m", "1441m", "25h", "2d", "abc"):
        with pytest.raises(ValueError):
            normalize_timeframe(bad)

    assert timeframe_seconds("45m") == 45 * 60
    assert timeframe_seconds("135m") == 135 * 60
    assert timeframe_seconds("405m") == 405 * 60
    assert timeframe_seconds("7h") == 7 * 3600
    assert timeframe_seconds("1d") == 86400

    assert resolve_resample_source("45m") == "15m"
    assert resolve_resample_source("135m") == "15m"
    assert resolve_resample_source("405m") == "15m"
    assert resolve_resample_source("7h") == "1h"

    assert validate_resample_path("15m", "45m") == ("15m", "45m")
    assert validate_resample_path("1h", "7h") == ("1h", "7h")
    assert validate_resample_path("1m", "405m") == ("1m", "405m")
    with pytest.raises(ValueError):
        validate_resample_path("1h", "45m")


async def test_session_breaks_indicator_auto_resamples_custom_interval(tmp_path: Path) -> None:
    """Contract: ChartContextService auto-resamples custom timeframes (e.g. 135m) from 15m Parquet.

    Defect caught: Custom interval (135m) indicators returning 0 bars / 0 session_breaks when
    resample_from is omitted.
    """
    settings = Settings(
        app_password_hash=PasswordHasher().hash("session-break-test-password-123"),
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
            # Build 15m source bars across 2026-03-10 15:45 ET -> 20:15 ET
            # (spans 18:00 ET Globex reset)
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

            await app.state.parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, "CON.F.US.MNQ.Z26", "15m"),
                source_bars,
                root_symbol="MNQ",
            )

            ctx_svc = app.state.chart_context_service
            await ctx_svc.update_context(
                workspace_id="default",
                active_pane_id="pane-2",
                panes=[
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MNQ",
                        "contract_id": "CON.F.US.MNQ.Z26",
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )

            rule_spec = {
                "spec_version": "1.0",
                "indicator_id": "agent-session-breaks",
                "name": "Session Breaks (Globex 18:00 ET)",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {"kind": "session_breaks", "color": "#3b82f6"},
            }
            await ctx_svc.validate_indicator(
                tier="rule_spec",
                rule_spec=rule_spec,
            )
            preview = await ctx_svc.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-2",
                tier="rule_spec",
                rule_spec=rule_spec,
            )
            assert preview["bar_count"] >= 2
            assert len(preview["boxes"]) == 1
            assert preview["boxes"][0]["kind"] == "session_break"
            assert preview["boxes"][0]["start_time"] == _ts(2026, 3, 10, 18, 0)

            applied = await ctx_svc.apply_indicator(
                workspace_id="default",
                pane_id="pane-2",
                tier="rule_spec",
                rule_spec=rule_spec,
            )
            assert len(applied["outputs"]["boxes"]) == 1
    finally:
        await tg_client.aclose()
        await upstream.aclose()
