"""Regression tests for GatewayQuote L1 bid/ask filtering and 405m closed-horizon quality bounds."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from app.agent.context_service import ChartContextService, DataQualityError
from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import bucket_bounds, latest_closed_bucket_end_utc
from app.services.command_service import CommandService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.signalr_hub import (
    SignalRMalformedTickEvent,
    SignalRTickEvent,
    parse_market_invocation_events,
)

NY_TZ = ZoneInfo("America/New_York")
CID_MGC = "CON.F.US.MGC.G27"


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


def _bt7h_spec() -> dict[str, object]:
    return {
        "indicator_id": "agent-bt7h",
        "name": "BT_7H (405m POI)",
        "mode": "live_indicator",
        "confirmation_timing": "on_bar_close",
        "repaint_allowed": False,
        "detection_rule": {"kind": "bt7h", "color": "#a855f7", "show_closed": True},
    }


async def _seed_clean_two_405m_mgc_bars(
    tmp_path: Path,
    *,
    now_utc: int,
) -> tuple[ChartContextService, SqliteStore, int, int, int]:
    settings = Settings(data_dir=tmp_path / "data", agent_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    command_service = CommandService(sqlite_store)
    ctx = ChartContextService(
        settings,
        parquet_store=parquet_store,
        sqlite_store=sqlite_store,
        command_service=command_service,
        clock=lambda: now_utc,
    )

    t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MGC")
    t_open_2 = t_close_1
    _, t_close_2 = bucket_bounds(t_open_2, "405m", root_symbol="MGC")

    key_405m = StorageDatasetKey("topstepx", True, CID_MGC, "405m")
    bars_405m = [
        _bar(t_open_1, 3680.0, 3682.0, 3668.0, 3670.0, 500.0),
        _bar(t_open_2, 3671.0, 3687.0, 3670.5, 3685.0, 600.0),
    ]
    await parquet_store.upsert_bars(key_405m, bars_405m, root_symbol="MGC")
    await sqlite_store.record_coverage(
        key_405m,
        t_open_1,
        t_close_2,
        status="COMPLETE",
    )

    key_15m = StorageDatasetKey("topstepx", True, CID_MGC, "15m")
    bars_15m = [
        _bar(t_open_1, 3680.0, 3682.0, 3668.0, 3670.0, 100.0),
        _bar(t_close_2 - 900, 3682.0, 3687.0, 3681.0, 3685.0, 120.0),
    ]
    await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MGC")
    await sqlite_store.record_coverage(
        key_15m,
        t_open_1,
        t_close_2,
        status="COMPLETE",
    )

    await ctx.update_context(
        panes=[
            {
                "pane_id": "pane-1",
                "root_symbol": "MGC",
                "contract_id": CID_MGC,
                "timeframe": "15m",
                "live_mode": True,
                "playback_mode": "live",
            }
        ],
        active_pane_id="pane-1",
    )
    return ctx, sqlite_store, t_open_1, t_open_2, t_close_2


def test_gatewayquote_bid_ask_only_ignored_red_repro() -> None:
    """Contract: L1 bid/ask-only GatewayQuote frames are ignored cleanly while missing-price
    GatewayTrade and empty GatewayQuote frames still emit missing_price quarantine events.

    Defect caught: parse_market_invocation_events emitting SignalRMalformedTickEvent(missing_price)
    for normal TopstepX GatewayQuote top-of-book updates carrying bestBid/bestAsk without lastPrice.
    """
    l1_quote_frame = {
        "type": 1,
        "target": "GatewayQuote",
        "arguments": [
            CID_MGC,
            {
                "symbol": "F.US.MGC",
                "bestBid": 3672.6,
                "bestAsk": 3672.9,
                "contract": CID_MGC,
                "lastUpdated": "2025-01-14T01:00:00Z",
            },
        ],
    }
    events = parse_market_invocation_events(
        l1_quote_frame,
        live_mode=True,
        received_monotonic=100.0,
    )
    assert events == []

    # Single-sided positive L1 quote (bestBid only) is also a normal L1 update.
    bid_only_frame = {
        "type": 1,
        "target": "GatewayQuote",
        "arguments": [
            CID_MGC,
            {
                "symbol": "F.US.MGC",
                "bestBid": 3672.6,
                "bestAsk": None,
                "lastUpdated": "2025-01-14T01:00:01Z",
            },
        ],
    }
    assert (
        parse_market_invocation_events(
            bid_only_frame,
            live_mode=True,
            received_monotonic=101.0,
        )
        == []
    )

    # GatewayQuote with neither trade price nor any valid bestBid/bestAsk still quarantines.
    empty_quote_frame = {
        "type": 1,
        "target": "GatewayQuote",
        "arguments": [
            CID_MGC,
            {
                "symbol": "F.US.MGC",
                "bestBid": None,
                "bestAsk": None,
                "lastUpdated": "2025-01-14T01:00:02Z",
            },
        ],
    }
    empty_events = parse_market_invocation_events(
        empty_quote_frame,
        live_mode=True,
        received_monotonic=102.0,
    )
    assert len(empty_events) == 1
    assert isinstance(empty_events[0], SignalRMalformedTickEvent)
    assert empty_events[0].issue_code == "missing_price"

    # GatewayTrade without trade price still emits missing_price even if bestBid/bestAsk exist.
    missing_trade_frame = {
        "type": 1,
        "target": "GatewayTrade",
        "arguments": [
            CID_MGC,
            {
                "symbol": "F.US.MGC",
                "bestBid": 3672.6,
                "bestAsk": 3672.9,
                "volume": 1,
                "timestamp": "2025-01-14T01:00:03Z",
            },
        ],
    }
    trade_events = parse_market_invocation_events(
        missing_trade_frame,
        live_mode=True,
        received_monotonic=103.0,
    )
    assert len(trade_events) == 1
    assert isinstance(trade_events[0], SignalRMalformedTickEvent)
    assert trade_events[0].issue_code == "missing_price"


def test_gatewayquote_invalid_bid_ask_and_lastprice_behavior() -> None:
    """Contract: GatewayQuote rejects non-positive/non-numeric bestBid/bestAsk as invalid_price
    and still emits SignalRTickEvent when lastPrice is present.

    Defect caught: Silently dropping invalid bestBid/bestAsk or suppressing valid lastPrice quotes.
    """
    for bad_payload in (
        {"bestBid": 0.0, "bestAsk": 3672.9, "lastUpdated": "2025-01-14T01:00:00Z"},
        {"bestBid": -1.0, "bestAsk": 3672.9, "lastUpdated": "2025-01-14T01:00:00Z"},
        {"bestBid": "bad", "bestAsk": 3672.9, "lastUpdated": "2025-01-14T01:00:00Z"},
        {"bestBid": True, "bestAsk": 3672.9, "lastUpdated": "2025-01-14T01:00:00Z"},
        {"bestBid": 3672.6, "bestAsk": float("nan"), "lastUpdated": "2025-01-14T01:00:00Z"},
    ):
        frame = {
            "type": 1,
            "target": "GatewayQuote",
            "arguments": [CID_MGC, bad_payload],
        }
        bad_events = parse_market_invocation_events(
            frame,
            live_mode=True,
            received_monotonic=110.0,
        )
        assert len(bad_events) == 1
        assert isinstance(bad_events[0], SignalRMalformedTickEvent)
        assert bad_events[0].issue_code == "invalid_price"

    valid_last_price_frame = {
        "type": 1,
        "target": "GatewayQuote",
        "arguments": [
            CID_MGC,
            {
                "lastPrice": 3672.8,
                "bestBid": 3672.6,
                "bestAsk": 3672.9,
                "volume": 9500,
                "lastUpdated": "2025-01-14T01:00:05Z",
            },
        ],
    }
    tick_events = parse_market_invocation_events(
        valid_last_price_frame,
        live_mode=True,
        received_monotonic=111.0,
    )
    assert len(tick_events) == 1
    assert isinstance(tick_events[0], SignalRTickEvent)
    assert tick_events[0].price == pytest.approx(3672.8)
    assert tick_events[0].volume == 0.0


@pytest.mark.asyncio
async def test_bt7h_405m_ignores_open_forming_1m_corrupted_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: Live BT_7H 405m evaluation bounds quality checks to [0, closed_405m_end) and
    ignores CORRUPTED 1m coverage inside the currently open forming 405m bucket.

    Defect caught: _load_resampled_405m_from_source / _load_canonical_405m_closed_bars calling
    _compute_quality_metadata with unbounded end_ts=None in live mode and failing on forming 1m.
    """
    t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MGC")
    _, t_close_2 = bucket_bounds(t_close_1, "405m", root_symbol="MGC")
    now_utc = t_close_2 + 120
    closed_405m_end = latest_closed_bucket_end_utc(now_utc, "405m", root_symbol="MGC")
    assert closed_405m_end == t_close_2

    ctx, sqlite_store, _, t_open_2, _ = await _seed_clean_two_405m_mgc_bars(
        tmp_path,
        now_utc=now_utc,
    )
    try:
        key_1m = StorageDatasetKey("topstepx", True, CID_MGC, "1m")
        await sqlite_store.record_coverage(
            key_1m,
            closed_405m_end,
            closed_405m_end + 60,
            status="CORRUPTED",
            quarantined_count=1,
        )

        spec = _bt7h_spec()
        val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
        assert val["valid"] is True

        preview = await ctx.run_indicator_preview(
            pane_id="pane-1",
            tier="rule_spec",
            rule_spec=spec,
            spec_digest=val["spec_digest"],
        )
        assert preview["bar_count"] == 2
        assert len(preview["boxes"]) == 1
        box = preview["boxes"][0]
        assert box["kind"] == "bt7h_low"
        assert box["bottom"] == pytest.approx(3671.0)
        assert box["top"] == pytest.approx(3685.0)
        assert box["start_time"] == t_open_2
        assert box["detected_at_time"] == t_close_2
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bt7h_405m_rejects_corrupted_coverage_inside_closed_horizon(
    tmp_path: Path,
) -> None:
    """Contract: Live BT_7H 405m evaluation still fails closed with DataQualityError whenever
    CORRUPTED 1m coverage overlaps the closed [0, closed_405m_end) horizon.

    Defect caught: Over-relaxing quality bounds and missing genuine CORRUPTED 1m bars inside
    closed 405m history.
    """
    t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MGC")
    _, t_close_2 = bucket_bounds(t_close_1, "405m", root_symbol="MGC")
    now_utc = t_close_2 + 120
    closed_405m_end = latest_closed_bucket_end_utc(now_utc, "405m", root_symbol="MGC")

    ctx, sqlite_store, _, _, _ = await _seed_clean_two_405m_mgc_bars(
        tmp_path,
        now_utc=now_utc,
    )
    try:
        key_1m = StorageDatasetKey("topstepx", True, CID_MGC, "1m")
        await sqlite_store.record_coverage(
            key_1m,
            closed_405m_end - 60,
            closed_405m_end,
            status="CORRUPTED",
            quarantined_count=1,
        )

        spec = _bt7h_spec()
        val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
        with pytest.raises(DataQualityError, match="1m coverage is CORRUPTED"):
            await ctx.run_indicator_preview(
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=val["spec_digest"],
            )
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bt7h_405m_replay_cursor_quality_bounds(tmp_path: Path) -> None:
    """Contract: Replay mode bounds 405m quality to [0, min(effective_cursor, closed_405m_end)),
    ignoring CORRUPTED intervals at/after the cursor while rejecting CORRUPTED before it.

    Defect caught: Replay cursor boundary leakage from future 1m intervals starting at cursor or
    failing to enforce CORRUPTED coverage strictly before replay_cursor_time.
    """
    t_open_1 = int(datetime(2025, 1, 13, 18, 0, tzinfo=NY_TZ).timestamp())
    _, t_close_1 = bucket_bounds(t_open_1, "405m", root_symbol="MGC")
    _, t_close_2 = bucket_bounds(t_close_1, "405m", root_symbol="MGC")
    now_utc = t_close_2 + 3600

    ctx, sqlite_store, _, t_open_2, _ = await _seed_clean_two_405m_mgc_bars(
        tmp_path,
        now_utc=now_utc,
    )
    try:
        await ctx.update_context(
            panes=[
                {
                    "pane_id": "pane-1",
                    "root_symbol": "MGC",
                    "contract_id": CID_MGC,
                    "timeframe": "15m",
                    "live_mode": True,
                    "playback_mode": "replay",
                    "replay_cursor_time": t_close_2,
                }
            ],
            active_pane_id="pane-1",
        )
        key_1m = StorageDatasetKey("topstepx", True, CID_MGC, "1m")
        await sqlite_store.record_coverage(
            key_1m,
            t_close_2,
            t_close_2 + 60,
            status="CORRUPTED",
            quarantined_count=1,
        )

        spec = _bt7h_spec()
        val = await ctx.validate_indicator(tier="rule_spec", rule_spec=spec)
        preview = await ctx.run_indicator_preview(
            pane_id="pane-1",
            tier="rule_spec",
            rule_spec=spec,
            spec_digest=val["spec_digest"],
        )
        assert preview["bar_count"] == 2
        assert len(preview["boxes"]) == 1
        assert preview["boxes"][0]["start_time"] == t_open_2

        # Adding CORRUPTED 1m inside [0, replay_cursor_time) must fail closed.
        await sqlite_store.record_coverage(
            key_1m,
            t_close_2 - 60,
            t_close_2,
            status="CORRUPTED",
            quarantined_count=1,
        )
        with pytest.raises(DataQualityError, match="1m coverage is CORRUPTED"):
            await ctx.run_indicator_preview(
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=spec,
                spec_digest=val["spec_digest"],
            )
    finally:
        sqlite_store.close()
