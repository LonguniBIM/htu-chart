"""Pre-fix RED reproduction tests for BT_7H v2 rules and right-edge resolution."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.bt7h import compute_bt7h_zones
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import bucket_bounds
from app.main import create_app

NY_TZ = ZoneInfo("America/New_York")
CID_MES = "CON.F.US.MES.H26"
CID_MES_Z26 = "CON.F.US.MES.Z26"
TEST_PASSWORD = "bt7h-v2-red-repro-password-123"
TEST_PASSWORD_HASH = PasswordHasher().hash(TEST_PASSWORD)


def _et_ts(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).timestamp())


def _bar(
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


@asynccontextmanager
async def _async_client(tmp_path: Path) -> Any:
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


def test_bt7h_stacked_active_highs_not_suppressed_red_repro() -> None:
    """Contract: Stacked active HIGH zones are tracked simultaneously without suppression.

    Defect caught: bt7h_v1 gates zone creation on `active_high is None`, suppressing
    lower HIGH zones during a steady selloff while the higher HIGH remains uninvalidated.
    """
    t0 = _et_ts(2025, 1, 12, 18, 0)
    _, t1 = bucket_bounds(t0, "405m", root_symbol="MES")
    _, t2 = bucket_bounds(t1, "405m", root_symbol="MES")
    _, t3 = bucket_bounds(t2, "405m", root_symbol="MES")
    _, t4 = bucket_bounds(t3, "405m", root_symbol="MES")

    bars = [
        # Bar 0 (Green): O=7790, C=7810 (mid_body=7800)
        _bar(t0, 7790.0, 7815.0, 7788.0, 7810.0),
        # Bar 1 (Red): O=7807.5, C=7760 (< 7800) -> confirms HIGH #1 (mid=7783.75)
        _bar(t1, 7807.5, 7810.0, 7758.0, 7760.0),
        # Bar 2 (Green, stays below 7783.75): O=7755, C=7770 (mid_body=7762.5)
        _bar(t2, 7755.0, 7772.0, 7750.0, 7770.0),
        # Bar 3 (Red): O=7768, C=7634 (< 7762.5) -> confirms HIGH #2 while HIGH #1 stays ACTIVE
        _bar(t3, 7768.0, 7770.0, 7630.0, 7634.0),
        # Bar 4 (Red continuation lower): O=7634, C=7600
        _bar(t4, 7634.0, 7636.0, 7595.0, 7600.0),
    ]

    zones = compute_bt7h_zones(
        bars,
        provider="topstepx",
        live_mode=True,
        contract_id=CID_MES_Z26,
        root_symbol="MES",
    )
    active_highs = [z for z in zones if z.kind == "HIGH" and z.status == "ACTIVE"]
    assert len(active_highs) >= 2


def test_bt7h_50pct_midbody_multi_candle_pending_mes_fixture_red_repro() -> None:
    """Contract: Real MES 405m fixture draw-8fdfa7 waits for >50% mid-body confirmation.

    Defect caught: bt7h_v1 confirms immediately on g1 (1793919600) with top=7379.75
    instead of holding pending-LOW until 1793943900 closes > 7391.125.
    """
    bars = [
        _bar(1793906100, 7429.25, 7430.0, 7350.0, 7353.0),
        _bar(1793919600, 7359.0, 7382.0, 7355.0, 7379.75),
        _bar(1793943900, 7379.75, 7410.0, 7378.0, 7405.25),
    ]
    zones = compute_bt7h_zones(
        bars,
        provider="topstepx",
        live_mode=True,
        contract_id=CID_MES_Z26,
        root_symbol="MES",
    )
    lows = [z for z in zones if z.kind == "LOW"]
    assert len(lows) == 1
    z = lows[0]
    assert z.activated_at_close_utc == bucket_bounds(1793943900, "405m", root_symbol="MES")[1]
    assert z.bot == pytest.approx(7359.0)
    assert z.top == pytest.approx(7405.25)
    assert z.mid == pytest.approx(7382.125)


def test_bt7h_virtual_gap_candle_mes_fixture_red_repro() -> None:
    """Contract: Real MES 405m fixture draw-035226 interpolates virtual gap across mid-body.

    Defect caught: bt7h_v1 activates on 1794424500 with bot=7641.75 instead of holding
    pending-HIGH and confirming via virtual gap open 7616.5 on 1794438000.
    """
    bars = [
        _bar(1794400200, 7611.5, 7655.0, 7610.0, 7650.75),
        _bar(1794424500, 7651.0, 7652.0, 7640.0, 7641.75),
        _bar(1794438000, 7616.5, 7620.0, 7600.0, 7603.25),
    ]
    zones = compute_bt7h_zones(
        bars,
        provider="topstepx",
        live_mode=True,
        contract_id=CID_MES_Z26,
        root_symbol="MES",
    )
    highs = [z for z in zones if z.kind == "HIGH"]
    assert len(highs) == 1
    z = highs[0]
    assert z.activated_at_close_utc == bucket_bounds(1794438000, "405m", root_symbol="MES")[1]
    assert z.bot == pytest.approx(7616.5)
    assert z.top == pytest.approx(7651.0)
    assert z.mid == pytest.approx(7633.75)


@pytest.mark.asyncio
async def test_bt7h_right_edge_extends_to_latest_direct_405m_or_1m_bar_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: Active BT_7H overlay box right edge extends to the latest 1m/direct_405m bar.

    Defect caught: _resolve_pane_right_edge_time stops at a stale 15m bar when fresher
    1m or direct_405m bars exist in storage.
    """
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store = app.state.parquet_store
        m15_key = StorageDatasetKey("topstepx", False, CID_MES, "15m")
        m1_key = StorageDatasetKey("topstepx", False, CID_MES, "1m")

        t_open_1 = _et_ts(2025, 1, 13, 18, 0)
        _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MES")
        t_open_2 = t_close_1
        _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MES")

        m15_bars: list[OHLCVBar] = []
        # Bucket 1: Red (O=5920, C=5900 -> mid_body=5910)
        for idx in range(27):
            ts = t_open_1 + idx * 900
            o = 5920.0 if idx == 0 else 5910.0
            c = 5900.0 if idx == 26 else 5912.0
            m15_bars.append(_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 50.0))

        # Bucket 2: Green (O=5902, C=5930 > 5910 -> confirms BT_7H_LOW)
        for idx in range(27):
            ts = t_open_2 + idx * 900
            o = 5902.0 if idx == 0 else 5915.0
            c = 5930.0 if idx == 26 else 5917.0
            m15_bars.append(_bar(ts, o, max(o, c) + 2.0, min(o, c) - 2.0, c, 60.0))

        await parquet_store.upsert_bars(m15_key, m15_bars, root_symbol="MES")

        # Newer 1m bar well past the latest 15m bar (t_close_2 - 900).
        latest_m1_ts = t_close_2 + 1800
        await parquet_store.upsert_bars(
            m1_key,
            [_bar(latest_m1_ts, 5931.0, 5935.0, 5930.0, 5934.0, 25.0, is_closed=False)],
            root_symbol="MES",
        )

        spec = {
            "indicator_id": "agent-bt7h",
            "name": "BT_7H (405m POI)",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": False},
        }
        val_resp = await client.post(
            "/api/agent/indicators/validate",
            headers=csrf,
            json={"tier": "rule_spec", "rule_spec": spec},
        )
        assert val_resp.status_code == 200
        digest = val_resp.json()["spec_digest"]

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
                        "timeframe": "15m",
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
        boxes = prev_resp.json()["boxes"]
        assert len(boxes) == 1
        assert boxes[0]["end_time"] >= latest_m1_ts
