"""Regression tests for live feed stability bugfixes (Bugs 1-4)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.alert_engine import AlertCandidate
from app.engine.bar_aggregator import (
    DEFAULT_AGGREGATION_TIMEFRAMES,
    AggregatedBarEvent,
    BarAggregator,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import has_open_session_in_range
from app.main import create_app
from app.services.alert_service import AlertService
from app.services.history_service import HistoryBackfillService
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import TopstepRestClient
from app.topstep.signalr_hub import SignalRTickEvent

CID_MES = "CON.F.US.MES.Z26"
CID_MNQ = "CON.F.US.MNQ.Z26"


class _StubHub:
    def __init__(self) -> None:
        self.is_connected = True
        self.last_event_monotonic: float | None = 100.0
        self.queue_overflow_count = 0
        self.connected_token_digest: str | None = None
        self._on_event: Any = None

    def has_pending_subscription(self, _cid: str) -> bool:
        return False

    async def update_contracts(self, _contracts: Any, *, live_mode: bool) -> None:
        return None

    async def sync_contracts(self, _contracts: Any, *, live_mode: bool) -> None:
        return None

    async def trigger_reconnect(self) -> None:
        return None

    async def stop(self) -> None:
        self.is_connected = False


def _wire_bar(
    ts: int | str,
    open_p: float = 5950.0,
    high_p: float = 5952.0,
    low_p: float = 5949.0,
    close_p: float = 5951.0,
    vol: float = 5.0,
) -> dict[str, Any]:
    return {"t": ts, "o": open_p, "h": high_p, "l": low_p, "c": close_p, "v": vol}


async def _run_forming_1d_normalization_scenarios(
    tmp_path: Path,
    *,
    prev_start: int,
    open_start: int,
    open_end: int,
    midnight_iso: str,
    scenarios: list[tuple[str, int]],
    jwt_token: str,
) -> None:
    """Verify forming 1d REST bar normalization across REST, LiveFeed, and History services."""
    for label, eff_now in scenarios:
        sub = tmp_path / label
        settings = Settings(data_dir=sub / "data", signalr_enabled=False)
        sqlite_store = SqliteStore(sub / "meta.db")
        sqlite_store.initialize()
        try:
            parquet_store = ParquetStore(sub / "parquet", sqlite_store=sqlite_store)

            async def handler(request: httpx.Request) -> httpx.Response:
                if request.url.path == "/api/Auth/loginKey":
                    return httpx.Response(200, json={"success": True, "token": jwt_token})
                if request.url.path == "/api/History/retrieveBars":
                    payload = json.loads(request.content.decode("utf-8"))
                    req_start = int(
                        datetime.fromisoformat(
                            str(payload["startTime"]).replace("Z", "+00:00")
                        ).timestamp()
                    )
                    req_end = int(
                        datetime.fromisoformat(
                            str(payload["endTime"]).replace("Z", "+00:00")
                        ).timestamp()
                    )
                    include_partial = bool(payload.get("includePartialBar"))
                    bars: list[dict[str, Any]] = []
                    if req_start <= prev_start < req_end:
                        bars.append(
                            _wire_bar(prev_start, 5940.0, 5945.0, 5938.0, 5944.0, 100.0)
                        )
                    if include_partial and req_start < open_end and req_end > open_start:
                        bars.append(
                            _wire_bar(midnight_iso, 5944.0, 5955.0, 5942.0, 5952.0, 42.0)
                        )
                    return httpx.Response(200, json={"success": True, "bars": bars})
                return httpx.Response(404)

            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                auth = TopstepAuthService(settings, client)
                await auth.login("alice", "key-1d")
                rest = TopstepRestClient(settings, auth, client)

                page_res = await rest.retrieve_bars_paginated(
                    contract_id=CID_MES,
                    live=False,
                    timeframe="1d",
                    start_ts=prev_start,
                    end_ts=eff_now,
                    include_partial_bar=True,
                    root_symbol="MES",
                )
                assert page_res.provider_gap is False, f"{label}: unexpected provider_gap"
                assert page_res.truncated is False, f"{label}: unexpected truncated"
                assert page_res.latest_bar_time == open_start, (
                    f"{label}: expected latest_bar_time={open_start}, "
                    f"got {page_res.latest_bar_time}"
                )

                live_feed = LiveFeedService(
                    settings,
                    auth,
                    rest,
                    parquet_store,
                    sqlite_store,
                    aggregator=BarAggregator(timeframes=("1d",)),
                    signalr_hub=cast(Any, _StubHub()),
                    recovery_timeframes=("1d",),
                    clock=lambda eff_now=eff_now: eff_now,
                )
                try:
                    key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
                    valid_bars, issues = live_feed._validate_rest_bars(
                        page_res.raw_bars,
                        key=key_1d,
                        tf="1d",
                        eff_now=eff_now,
                        eff_root="MES",
                        interval_start=prev_start,
                        interval_end=eff_now,
                    )
                    assert issues == [], (
                        f"{label}: unexpected _validate_rest_bars issues: {issues}"
                    )
                    forming = [b for b in valid_bars if b.time == open_start]
                    assert len(forming) == 1, f"{label}: missing normalized forming 1d bar"
                    assert forming[0].is_closed is False
                finally:
                    await live_feed.stop()

                history_svc = HistoryBackfillService(settings, rest, parquet_store, sqlite_store)
                hist_res = await history_svc.sync_and_read_bars(
                    contract_id=CID_MES,
                    live=False,
                    timeframe="1d",
                    start_ts=prev_start,
                    end_ts=eff_now,
                    include_partial=True,
                    root_symbol="MES",
                    now_utc=eff_now,
                )
                assert hist_res.quarantined_count == 0, (
                    f"{label}: expected 0 quarantined bars, got {hist_res.quarantined_count}"
                )
                hist_forming = [b for b in hist_res.bars if b.time == open_start]
                assert len(hist_forming) == 1, f"{label}: missing forming 1d bar from history"
                assert hist_forming[0].is_closed is False
                cov = await sqlite_store.get_coverage_intervals(key_1d)
                assert all(iv.status != "CORRUPTED" for iv in cov), (
                    f"{label}: 1d coverage marked CORRUPTED: {cov}"
                )
        finally:
            sqlite_store.close()


@pytest.mark.asyncio
async def test_bug1_forming_1d_midnight_utc_rest_normalized_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: Forming 1d REST bar stamped at trade-date midnight UTC inside an open
    CME Globex session [open_start, open_end) normalizes to open_start (is_closed=False)
    across TopstepRestClient._paginate_bars_loop, LiveFeedService._validate_rest_bars,
    and HistoryBackfillService._validate_and_quarantine during both 23:00-23:55 UTC and
    00:00-22:00 UTC without quarantine or CORRUPTED coverage.

    Defect caught: Rejecting active forming 1d bars stamped at 00:00 UTC with
    timestamp_out_of_bounds / unaligned_bar_timestamp and marking daily coverage CORRUPTED.
    """
    # EST (UTC-5): 2026-12-02 18:00 EST = 2026-12-02 23:00 UTC .. 2026-12-03 17:00 EST = 22:00 UTC
    prev_start = int(datetime(2026, 12, 1, 23, 0, tzinfo=UTC).timestamp())
    open_start = int(datetime(2026, 12, 2, 23, 0, tzinfo=UTC).timestamp())
    open_end = int(datetime(2026, 12, 3, 22, 0, tzinfo=UTC).timestamp())
    await _run_forming_1d_normalization_scenarios(
        tmp_path,
        prev_start=prev_start,
        open_start=open_start,
        open_end=open_end,
        midnight_iso="2026-12-03T00:00:00+00:00",
        scenarios=[
            ("evening_23_10_utc", int(datetime(2026, 12, 2, 23, 10, tzinfo=UTC).timestamp())),
            ("daytime_01_00_utc", int(datetime(2026, 12, 3, 1, 0, tzinfo=UTC).timestamp())),
        ],
        jwt_token="jwt-1d",
    )


@pytest.mark.asyncio
async def test_bug1_1d_edge_guards_still_quarantine(tmp_path: Path) -> None:
    """Contract: Forming 1d normalization never accepts out-of-session future bars,
    unaligned historical closed 1d bars, non-1d unaligned bars, or invalid OHLC/volume.

    Defect caught: Over-broad normalization masking genuine corrupted or out-of-session bars.
    """
    eff_now = int(datetime(2026, 12, 3, 1, 0, tzinfo=UTC).timestamp())
    prev_start = int(datetime(2026, 12, 1, 23, 0, tzinfo=UTC).timestamp())
    open_start = int(datetime(2026, 12, 2, 23, 0, tzinfo=UTC).timestamp())
    open_end = int(datetime(2026, 12, 3, 22, 0, tzinfo=UTC).timestamp())

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-1d-edge"})
            return httpx.Response(200, json={"success": True, "bars": []})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-1d-edge")
            rest = TopstepRestClient(settings, auth, client)
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=("1d", "5m")),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1d", "5m"),
                clock=lambda: eff_now,
            )
            try:
                key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
                bad_1d_bars = [
                    # future >= open_end
                    _wire_bar(open_end, 5950.0, 5952.0, 5949.0, 5951.0, 5.0),
                    # unaligned historical
                    _wire_bar(prev_start + 3600, 5940.0, 5942.0, 5939.0, 5941.0, 5.0),
                    # invalid OHLC
                    _wire_bar(open_start + 3600, 5950.0, 5940.0, 5949.0, 5945.0, 5.0),
                ]
                valid_1d, issues_1d = live_feed._validate_rest_bars(
                    bad_1d_bars,
                    key=key_1d,
                    tf="1d",
                    eff_now=eff_now,
                    eff_root="MES",
                    interval_start=prev_start,
                    interval_end=open_end + 3600,
                )
                assert valid_1d == []
                assert len(issues_1d) == 3

                key_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
                valid_5m, issues_5m = live_feed._validate_rest_bars(
                    [_wire_bar(eff_now + 60, 5950.0, 5952.0, 5949.0, 5951.0, 1.0)],
                    key=key_5m,
                    tf="5m",
                    eff_now=eff_now,
                    eff_root="MES",
                    interval_start=eff_now - 300,
                    interval_end=eff_now + 300,
                )
                assert valid_5m == []
                assert len(issues_5m) == 1
                assert issues_5m[0].issue_code == "unaligned_bar_timestamp"
            finally:
                await live_feed.stop()

            history_svc = HistoryBackfillService(settings, rest, parquet_store, sqlite_store)
            fake_page = type(
                "P",
                (),
                {
                    "raw_bars": [
                        _wire_bar(open_end, 5950.0, 5952.0, 5949.0, 5951.0, 5.0),
                        _wire_bar(prev_start + 3600, 5940.0, 5942.0, 5939.0, 5941.0, 5.0),
                        _wire_bar(open_start + 3600, 5950.0, 5940.0, 5949.0, 5945.0, 5.0),
                    ]
                },
            )()
            h_valid, h_issues = history_svc._validate_and_quarantine(
                cast(Any, fake_page),
                source_tf="1d",
                eff_now=eff_now,
                eff_root="MES",
                interval_start=prev_start,
                interval_end=open_end + 3600,
            )
            assert h_valid == []
            assert len(h_issues) == 3
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bug1_dst_and_early_close_1d_guards(tmp_path: Path) -> None:
    """Contract: EDT DST forming 1d bars (18:00-04:00 == 22:00 UTC) normalize midnight UTC
    to 22:00 UTC, and Day-After-Thanksgiving 13:15 ET early-close clamps open_1d_end so
    out-of-session timestamps >= 13:15 ET still quarantine.

    Defect caught: Hardcoding EST 23:00 UTC offset or ignoring CME early-close 13:15 ET clamp.
    """
    # EDT (UTC-4): 2026-06-15 18:00 EDT = 2026-06-15 22:00 UTC .. 2026-06-16 17:00 EDT = 21:00 UTC
    await _run_forming_1d_normalization_scenarios(
        tmp_path / "edt_dst",
        prev_start=int(datetime(2026, 6, 14, 22, 0, tzinfo=UTC).timestamp()),
        open_start=int(datetime(2026, 6, 15, 22, 0, tzinfo=UTC).timestamp()),
        open_end=int(datetime(2026, 6, 16, 21, 0, tzinfo=UTC).timestamp()),
        midnight_iso="2026-06-16T00:00:00+00:00",
        scenarios=[
            ("edt_22_10_utc", int(datetime(2026, 6, 15, 22, 10, tzinfo=UTC).timestamp())),
            ("edt_01_00_utc", int(datetime(2026, 6, 16, 1, 0, tzinfo=UTC).timestamp())),
        ],
        jwt_token="jwt-1d-edt",
    )

    # Day After Thanksgiving 2026-11-27 (EST UTC-5): early close 13:15 EST = 18:15 UTC
    tg_sub = tmp_path / "early_close_1315_et"
    tg_open_start = int(datetime(2026, 11, 26, 23, 0, tzinfo=UTC).timestamp())
    tg_early_close = int(datetime(2026, 11, 27, 18, 15, tzinfo=UTC).timestamp())
    tg_eff_now = int(datetime(2026, 11, 27, 18, 14, 30, tzinfo=UTC).timestamp())
    tg_post_close = int(datetime(2026, 11, 27, 19, 0, tzinfo=UTC).timestamp())

    settings = Settings(data_dir=tg_sub / "data", signalr_enabled=False)
    sqlite_store = SqliteStore(tg_sub / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tg_sub / "parquet", sqlite_store=sqlite_store)

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-1d-early"})
            return httpx.Response(200, json={"success": True, "bars": []})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-1d-early")
            rest = TopstepRestClient(settings, auth, client)
            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=("1d",)),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1d",),
                clock=lambda: tg_eff_now,
            )
            try:
                key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
                forming_ok, forming_issues = live_feed._validate_rest_bars(
                    [_wire_bar("2026-11-27T00:00:00+00:00", 5950.0, 5955.0, 5949.0, 5954.0, 10.0)],
                    key=key_1d,
                    tf="1d",
                    eff_now=tg_eff_now,
                    eff_root="MES",
                    interval_start=tg_open_start,
                    interval_end=tg_eff_now,
                )
                assert forming_issues == []
                assert len(forming_ok) == 1
                assert forming_ok[0].time == tg_open_start
                assert forming_ok[0].is_closed is False

                bad_early_bars = [
                    _wire_bar(tg_early_close, 5950.0, 5952.0, 5949.0, 5951.0, 5.0),
                    _wire_bar(tg_post_close, 5950.0, 5952.0, 5949.0, 5951.0, 5.0),
                ]
                bad_valid, bad_issues = live_feed._validate_rest_bars(
                    bad_early_bars,
                    key=key_1d,
                    tf="1d",
                    eff_now=tg_eff_now,
                    eff_root="MES",
                    interval_start=tg_open_start,
                    interval_end=tg_post_close + 3600,
                )
                assert bad_valid == []
                assert len(bad_issues) == 2
            finally:
                await live_feed.stop()

            history_svc = HistoryBackfillService(settings, rest, parquet_store, sqlite_store)
            fake_page = type(
                "P",
                (),
                {
                    "raw_bars": [
                        _wire_bar(tg_early_close, 5950.0, 5952.0, 5949.0, 5951.0, 5.0),
                        _wire_bar(tg_post_close, 5950.0, 5952.0, 5949.0, 5951.0, 5.0),
                    ]
                },
            )()
            h_valid, h_issues = history_svc._validate_and_quarantine(
                cast(Any, fake_page),
                source_tf="1d",
                eff_now=tg_eff_now,
                eff_root="MES",
                interval_start=tg_open_start,
                interval_end=tg_post_close + 3600,
            )
            assert h_valid == []
            assert len(h_issues) == 2
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bug1_forming_1d_closed_horizon_include_partial_false_quirk(
    tmp_path: Path,
) -> None:
    """Contract: When TopstepX leaks an active midnight-UTC forming 1d bar despite
    includePartialBar=False on closed-horizon 1d recovery (HistoryBackfillService and
    LiveFeedService), it normalizes to open_start (is_closed=False) without quarantine or
    CORRUPTED coverage.

    Defect caught: Rejecting or corrupting closed-horizon 1d recovery when upstream ignores
    includePartialBar=False and returns the forming session bar.
    """
    prev_start = int(datetime(2026, 12, 1, 23, 0, tzinfo=UTC).timestamp())
    open_start = int(datetime(2026, 12, 2, 23, 0, tzinfo=UTC).timestamp())
    eff_now = int(datetime(2026, 12, 3, 1, 0, tzinfo=UTC).timestamp())
    midnight_iso = "2026-12-03T00:00:00+00:00"
    include_partial_flags: list[bool] = []

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-1d-quirk"})
            if request.url.path == "/api/History/retrieveBars":
                payload = json.loads(request.content.decode("utf-8"))
                include_partial_flags.append(bool(payload.get("includePartialBar")))
                # Simulate TopstepX quirk: returns forming midnight-UTC bar even when
                # includePartialBar=False on closed-horizon [prev_start, open_start] or
                # LiveFeedService 1d recovery.
                bars = [
                    _wire_bar(prev_start, 5940.0, 5945.0, 5938.0, 5944.0, 100.0),
                    _wire_bar(midnight_iso, 5944.0, 5955.0, 5942.0, 5952.0, 42.0),
                ]
                return httpx.Response(200, json={"success": True, "bars": bars})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-1d-quirk")
            rest = TopstepRestClient(settings, auth, client)
            key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")

            rest_res = await rest.retrieve_bars_paginated(
                contract_id=CID_MES,
                live=False,
                timeframe="1d",
                start_ts=prev_start,
                end_ts=eff_now,
                include_partial_bar=False,
                root_symbol="MES",
            )
            assert include_partial_flags == [False]
            assert rest_res.provider_gap is False
            assert rest_res.truncated is False
            assert rest_res.latest_bar_time == open_start

            history_svc = HistoryBackfillService(settings, rest, parquet_store, sqlite_store)
            hist_res = await history_svc.sync_and_read_bars(
                contract_id=CID_MES,
                live=False,
                timeframe="1d",
                start_ts=prev_start,
                end_ts=open_start,
                include_partial=False,
                root_symbol="MES",
                now_utc=eff_now,
            )
            assert include_partial_flags == [False, False]
            assert hist_res.quarantined_count == 0
            assert [b.time for b in hist_res.bars] == [prev_start]
            assert await sqlite_store.is_interval_complete(key_1d, prev_start, open_start)
            assert all(
                iv.status != "CORRUPTED"
                for iv in await sqlite_store.get_coverage_intervals(key_1d)
            )

            live_feed = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=("1d",)),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1d",),
                initial_backfill_bars=2,
                clock=lambda: eff_now,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await live_feed.set_active_contracts([CID_MES], live_mode=False)
                live_feed._last_connected_utc = eff_now - 60
                live_feed._contracts[CID_MES].subscribed_at_utc = eff_now - 60
                await live_feed.trigger_recovery(now_utc=eff_now)
                assert include_partial_flags == [False, False, False]
                assert live_feed.feed_state == "LIVE"
                assert live_feed._contracts[CID_MES].unresolved_gaps == 0
                assert live_feed._contracts[CID_MES].watermarks.get("1d") == prev_start
                assert all(
                    iv.status != "CORRUPTED"
                    for iv in await sqlite_store.get_coverage_intervals(key_1d)
                )
            finally:
                await live_feed.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bug2_gateway_quote_skew_rollover_and_stale_suppression_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: When trades are active within 120s, GatewayQuote ticks in [open_1m+60, open_1m+65)
    must not prematurely close/roll over the 1m bar; intra-minute GatewayQuote still updates
    open_1m, quotes >= open_1m+65 or when trades are idle still roll over, and stale-bucket
    GatewayQuote ticks never trigger DEGRADED or stale_local_bucket quarantine while late
    GatewayTrade ticks still do.

    Defect caught: Zero-volume clock-skewed L1 GatewayQuote ticks closing active 1m bars early
    and driving the feed into DEGRADED on stale local buckets.
    """
    t0 = int(datetime(2026, 11, 10, 14, 0, tzinfo=UTC).timestamp())
    clock_ref = [t0 + 58]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-bug2"})
            )
        ) as auth_client:
            auth = TopstepAuthService(settings, auth_client)
            await auth.login("alice", "key-bug2")
            agg = BarAggregator(timeframes=("1m",))
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                aggregator=agg,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                c_state = svc._contracts[CID_MES]
                c_state.state = "LIVE"
                svc._feed_state = "LIVE"

                # 1. Active GatewayTrade opens t0 bar
                clock_ref[0] = t0 + 58
                ev_trade = svc._ingest_live_tick_sync(
                    SignalRTickEvent(CID_MES, False, t0 + 58, 5950.0, 2.0, "GatewayTrade", 100.0),
                    now_utc=clock_ref[0],
                )
                assert len(ev_trade) == 1
                assert ev_trade[0].bar.time == t0
                assert ev_trade[0].bar.is_closed is False

                # Intra-minute GatewayQuote updates open_1m
                clock_ref[0] = t0 + 59
                ev_intra = svc._ingest_live_tick_sync(
                    SignalRTickEvent(CID_MES, False, t0 + 59, 5951.5, 0.0, "GatewayQuote", 101.0),
                    now_utc=clock_ref[0],
                )
                assert len(ev_intra) == 1
                open_bar = agg.get_open_bar(CID_MES, False, "1m")
                assert open_bar is not None and open_bar.time == t0 and open_bar.high == 5951.5

                # 2. Clock-skewed GatewayQuote at t0 + 61 (< t0 + 65) MUST be suppressed
                clock_ref[0] = t0 + 61
                ev_skew = svc._ingest_live_tick_sync(
                    SignalRTickEvent(CID_MES, False, t0 + 61, 5952.0, 0.0, "GatewayQuote", 102.0),
                    now_utc=clock_ref[0],
                )
                assert ev_skew == [], (
                    f"Expected skewed GatewayQuote to be suppressed, got {ev_skew}"
                )
                open_after_skew = agg.get_open_bar(CID_MES, False, "1m")
                assert open_after_skew is not None and open_after_skew.time == t0, (
                    "Skewed GatewayQuote prematurely rolled over open_1m bar"
                )

                # 3. Same skew suppression works inside _process_live_tick (queued recovery path)
                await svc._process_live_tick(
                    SignalRTickEvent(CID_MES, False, t0 + 64, 5953.0, 0.0, "GatewayQuote", 102.5),
                    now_utc=t0 + 64,
                    expected_gen=svc._generation,
                )
                open_after_queued = agg.get_open_bar(CID_MES, False, "1m")
                assert open_after_queued is not None and open_after_queued.time == t0

                # 4. GatewayQuote at >= t0 + 65 rolls over t0 cleanly
                clock_ref[0] = t0 + 65
                ev_roll = svc._ingest_live_tick_sync(
                    SignalRTickEvent(CID_MES, False, t0 + 65, 5954.0, 0.0, "GatewayQuote", 103.0),
                    now_utc=clock_ref[0],
                )
                assert any(e.bar.time == t0 and e.bar.is_closed for e in ev_roll)
                open_next = agg.get_open_bar(CID_MES, False, "1m")
                assert open_next is not None and open_next.time == t0 + 60

                # 5. Late GatewayQuote for closed t0 triggers stale_local_buckets in aggregator
                #    but MUST NOT degrade LiveFeedService or quarantine stale_local_bucket.
                clock_ref[0] = t0 + 66
                ev_late_q = svc._ingest_live_tick_sync(
                    SignalRTickEvent(CID_MES, False, t0 + 30, 5949.0, 0.0, "GatewayQuote", 104.0),
                    now_utc=clock_ref[0],
                )
                assert ev_late_q == []
                await svc.flush_pending_tasks()
                assert c_state.state == "LIVE", (
                    f"Late GatewayQuote degraded contract to {c_state.state}"
                )
                assert c_state.unresolved_gaps == 0
                assert await sqlite_store.list_quality_issues(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                ) == []

                # 6. Idle trades (> 120s): GatewayQuote at t0 + 185 (< t0 + 120 + 65, >= t0 + 180)
                #    DOES roll over t0 + 60 when no trade arrived within 120s.
                clock_ref[0] = t0 + 182
                ev_idle_roll = svc._ingest_live_tick_sync(
                    SignalRTickEvent(CID_MES, False, t0 + 182, 5955.0, 0.0, "GatewayQuote", 105.0),
                    now_utc=clock_ref[0],
                )
                assert any(e.bar.time == t0 + 60 and e.bar.is_closed for e in ev_idle_roll)

                # 7. Genuine late GatewayTrade MUST still trigger DEGRADED + stale_local_bucket
                clock_ref[0] = t0 + 185
                svc._ingest_live_tick_sync(
                    SignalRTickEvent(CID_MES, False, t0 + 30, 5948.0, 3.0, "GatewayTrade", 106.0),
                    now_utc=clock_ref[0],
                )
                await svc.flush_pending_tasks()
                assert c_state.state == "DEGRADED"
                assert c_state.unresolved_gaps >= 1
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bug3_contiguous_provider_gap_and_nonblocking_old_1m_gap_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: Ancient (>15m) zero-trade 1m gaps write contiguous PROVIDER_GAP only on
    missing spans, heal clean spans to COMPLETE, mark overlapping HTF buckets PROVIDER_GAP
    while advancing clean trailing HTF coverage/watermarks, and never block LIVE. Recent (<15m)
    missing 1m bars and ancient CORRUPTED/TRUNCATED 1m gaps still block LIVE.

    Defect caught: Monolithic [missing_buckets[0], closed_end) PROVIDER_GAP coverage blocking
    LIVE forever on old zero-trade 1m gaps and preventing trailing COMPLETE/watermark updates.
    """
    t0 = int(datetime(2026, 11, 9, 12, 30, tzinfo=UTC).timestamp())
    old_gap = t0 + 120  # 2026-11-09 12:32 (inside [12:30, 14:45) 135m and [12:30, 19:15) 405m)
    # 2026-11-10 19:20:10 -> closed_end = 19:20 (>2*405m after old_gap so restart won't rewind)
    now_ts = int(datetime(2026, 11, 10, 19, 20, 10, tzinfo=UTC).timestamp())
    closed_end = int(datetime(2026, 11, 10, 19, 20, 0, tzinfo=UTC).timestamp())
    wm_135m_expected = int(datetime(2026, 11, 10, 17, 0, tzinfo=UTC).timestamp())
    wm_405m_expected = int(datetime(2026, 11, 10, 12, 30, tzinfo=UTC).timestamp())
    t135_clean_start = int(datetime(2026, 11, 9, 14, 45, tzinfo=UTC).timestamp())
    t405_clean_start = int(datetime(2026, 11, 9, 19, 15, tzinfo=UTC).timestamp())
    tfs = ("1m", "5m", "15m", "135m", "405m")

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)
        rest_calls: list[tuple[str, int, int]] = []

        class _ZeroTradeGapRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                rest_calls.append((tf, s_ts, e_ts))
                bars = [
                    _wire_bar(ts, 5950.0, 5952.0, 5949.0, 5951.0, 2.0)
                    for ts in range(s_ts - (s_ts % 60), min(e_ts, closed_end), 60)
                    if ts != old_gap
                    and has_open_session_in_range(ts, ts + 60, root_symbol="MES")
                ]
                return type(
                    "R",
                    (),
                    {"raw_bars": bars, "truncated": False, "provider_gap": False},
                )()

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-bug3"})
            )
        ) as auth_client:
            auth = TopstepAuthService(settings, auth_client)
            await auth.login("alice", "key-bug3")

            svc1 = LiveFeedService(
                settings,
                auth,
                _ZeroTradeGapRest(),
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=tfs),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=tfs,
                initial_backfill_bars=1852,
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc1.set_active_contracts([CID_MES], live_mode=False)
                svc1._last_connected_utc = now_ts - 60
                await svc1.trigger_recovery(now_utc=now_ts)

                assert svc1.feed_state == "LIVE", (
                    f"Ancient >15m zero-trade 1m gap blocked LIVE: {svc1.feed_state}"
                )
                assert svc1.get_status_snapshot()["unresolved_gaps"] == 0
                c_state = svc1._contracts[CID_MES]
                assert "1m" not in c_state.unhealed_gap_starts

                key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
                key_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
                key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
                key_135m = StorageDatasetKey("topstepx", False, CID_MES, "135m")
                key_405m = StorageDatasetKey("topstepx", False, CID_MES, "405m")

                # Contiguous PROVIDER_GAP only at [05:47, 05:48); clean spans are COMPLETE
                assert not await sqlite_store.is_interval_complete(
                    key_1m, old_gap, old_gap + 60
                )
                assert await sqlite_store.is_interval_complete(
                    key_1m, old_gap + 60, closed_end
                )
                wm_1m = await sqlite_store.get_watermark(key_1m)
                assert wm_1m is not None and wm_1m.last_closed_bar_time == closed_end - 60

                # Overlapping 5m, 15m, 135m, 405m buckets at t0 are PROVIDER_GAP
                assert not await sqlite_store.is_interval_complete(key_5m, t0, t0 + 300)
                assert not await sqlite_store.is_interval_complete(key_15m, t0, t0 + 900)
                assert not await sqlite_store.is_interval_complete(
                    key_135m, t0, t135_clean_start
                )
                assert not await sqlite_store.is_interval_complete(
                    key_405m, t0, t405_clean_start
                )
                # Trailing clean 5m, 15m, 135m, 405m buckets are COMPLETE & watermarked
                assert await sqlite_store.is_interval_complete(
                    key_5m, t0 + 300, closed_end
                )
                wm_5m = await sqlite_store.get_watermark(key_5m)
                assert wm_5m is not None and wm_5m.last_closed_bar_time == closed_end - 300
                assert await sqlite_store.is_interval_complete(
                    key_15m, t0 + 900, wm_135m_expected + (135 * 60)
                )
                wm_15m = await sqlite_store.get_watermark(key_15m)
                assert wm_15m is not None and wm_15m.last_closed_bar_time == closed_end - (20 * 60)
                assert await sqlite_store.is_interval_complete(
                    key_135m, t135_clean_start, wm_135m_expected + (135 * 60)
                )
                wm_135m = await sqlite_store.get_watermark(key_135m)
                assert wm_135m is not None and wm_135m.last_closed_bar_time == wm_135m_expected
                assert c_state.watermarks["135m"] == wm_135m_expected
                assert await sqlite_store.is_interval_complete(
                    key_405m, wm_405m_expected, wm_405m_expected + (405 * 60)
                )
                wm_405m = await sqlite_store.get_watermark(key_405m)
                assert wm_405m is not None and wm_405m.last_closed_bar_time == wm_405m_expected
                assert c_state.watermarks["405m"] == wm_405m_expected
            finally:
                await svc1.stop()

            # Restart with smaller backfill window: must NOT rewind to old_gap and must stay LIVE
            rest_calls.clear()
            svc2 = LiveFeedService(
                settings,
                auth,
                _ZeroTradeGapRest(),
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=tfs),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=tfs,
                initial_backfill_bars=5,
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc2.set_active_contracts([CID_MES], live_mode=False)
                svc2._last_connected_utc = now_ts - 60
                await svc2.trigger_recovery(now_utc=now_ts)
                assert svc2.feed_state == "LIVE"
                assert all(s > old_gap for _, s, _ in rest_calls)
            finally:
                await svc2.stop()

            # Ancient CORRUPTED 1m gap MUST still block LIVE
            await sqlite_store.record_coverage(
                key_1m, old_gap, old_gap + 60, status="CORRUPTED", quarantined_count=1
            )
            svc3 = LiveFeedService(
                settings,
                auth,
                _ZeroTradeGapRest(),
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=tfs),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=tfs,
                initial_backfill_bars=5,
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc3.set_active_contracts([CID_MES], live_mode=False)
                svc3._last_connected_utc = now_ts - 60
                await svc3.trigger_recovery(now_utc=now_ts)
                assert svc3.feed_state == "DEGRADED"
                assert svc3._contracts[CID_MES].unresolved_gaps >= 1
            finally:
                await svc3.stop()

            # Ancient TRUNCATED 1m gap MUST also block LIVE
            await sqlite_store.record_coverage(
                key_1m,
                old_gap,
                old_gap + 60,
                status="TRUNCATED",
                truncated=True,
                quarantined_count=0,
            )
            svc4 = LiveFeedService(
                settings,
                auth,
                _ZeroTradeGapRest(),
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=tfs),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=tfs,
                initial_backfill_bars=5,
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc4.set_active_contracts([CID_MES], live_mode=False)
                svc4._last_connected_utc = now_ts - 60
                await svc4.trigger_recovery(now_utc=now_ts)
                assert svc4.feed_state == "DEGRADED"
                assert svc4._contracts[CID_MES].unresolved_gaps >= 1
            finally:
                await svc4.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bug3_recent_900s_1m_gap_boundary_behavior(tmp_path: Path) -> None:
    """Contract: Exact 900s recent-gap cutoff separates blocking gaps
    (b >= closed_end - 900 -> DEGRADED) from non-blocking gaps (b < closed_end - 900 -> LIVE).

    Defect caught: Off-by-one boundary error around 900s recent-gap cutoff.
    """
    t0 = int(datetime(2026, 11, 10, 14, 0, tzinfo=UTC).timestamp())
    closed_end = t0 + (30 * 60)
    now_ts = closed_end + 10
    boundary_blocking_gap = closed_end - 900  # b == closed_end - 900 (blocking)
    boundary_nonblocking_gap = closed_end - 960  # b < closed_end - 900 (non-blocking)

    scenarios = [
        ("at_900s_blocking", boundary_blocking_gap, "DEGRADED"),
        ("beyond_900s_nonblocking", boundary_nonblocking_gap, "LIVE"),
    ]
    for label, missing_ts, expected_state in scenarios:
        sub = tmp_path / label
        settings = Settings(data_dir=sub / "data", signalr_enabled=True)
        sqlite_store = SqliteStore(sub / "meta.db")
        sqlite_store.initialize()
        try:
            parquet_store = ParquetStore(sub / "parquet", sqlite_store=sqlite_store)

            class _BoundaryRest:
                def __init__(self, gap_ts: int) -> None:
                    self._gap_ts = gap_ts

                async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                    s_ts = int(kw["start_ts"])
                    e_ts = int(kw["end_ts"])
                    bars = [
                        _wire_bar(ts, 5950.0, 5952.0, 5949.0, 5951.0, 2.0)
                        for ts in range(s_ts - (s_ts % 60), min(e_ts, closed_end), 60)
                        if ts != self._gap_ts
                        and has_open_session_in_range(ts, ts + 60, root_symbol="MES")
                    ]
                    return type(
                        "R",
                        (),
                        {"raw_bars": bars, "truncated": False, "provider_gap": False},
                    )()

            async with httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-900s"})
                )
            ) as auth_client:
                auth = TopstepAuthService(settings, auth_client)
                await auth.login("alice", "key-900s")

                svc = LiveFeedService(
                    settings,
                    auth,
                    _BoundaryRest(missing_ts),
                    parquet_store,
                    sqlite_store,
                    aggregator=BarAggregator(timeframes=("1m",)),
                    signalr_hub=cast(Any, _StubHub()),
                    recovery_timeframes=("1m",),
                    initial_backfill_bars=32,
                    clock=lambda: now_ts,
                    monotonic_clock=lambda: 100.0,
                )
                try:
                    await svc.set_active_contracts([CID_MES], live_mode=False)
                    svc._last_connected_utc = now_ts - 60
                    await svc.trigger_recovery(now_utc=now_ts)
                    assert svc.feed_state == expected_state
                    if expected_state == "DEGRADED":
                        assert svc._contracts[CID_MES].unresolved_gaps >= 1
                    else:
                        assert svc._contracts[CID_MES].unresolved_gaps == 0
                finally:
                    await svc.stop()

                # Restart verification: beyond 900s stays LIVE; at 900s stays DEGRADED
                svc_restart = LiveFeedService(
                    settings,
                    auth,
                    _BoundaryRest(missing_ts),
                    parquet_store,
                    sqlite_store,
                    aggregator=BarAggregator(timeframes=("1m",)),
                    signalr_hub=cast(Any, _StubHub()),
                    recovery_timeframes=("1m",),
                    initial_backfill_bars=5,
                    clock=lambda: now_ts,
                    monotonic_clock=lambda: 100.0,
                )
                try:
                    await svc_restart.set_active_contracts([CID_MES], live_mode=False)
                    svc_restart._last_connected_utc = now_ts - 60
                    await svc_restart.trigger_recovery(now_utc=now_ts)
                    assert svc_restart.feed_state == expected_state
                finally:
                    await svc_restart.stop()
        finally:
            sqlite_store.close()


@pytest.mark.asyncio
async def test_bug3_nonblocking_1m_gap_inside_open_htf_survives_rollover_and_135m_signal(
    tmp_path: Path,
) -> None:
    """Contract: A non-blocking (>15m) zero-trade 1m PROVIDER_GAP inside open 405m/1d
    buckets must not poison BarAggregator._incomplete_open_bars, allowing LIVE rollover at
    19:15 UTC and clean tag=None 135m signaling.

    Defect caught: reconcile_from_1m_bars marking open 405m/1d buckets incomplete across a
    non-blocking 1m PROVIDER_GAP and discarding them on rollover -> DEGRADED + suppressed
    135m alerts (P1-001).
    """
    session_open = int(datetime(2026, 11, 9, 23, 0, tzinfo=UTC).timestamp())
    old_gap = int(datetime(2026, 11, 10, 12, 32, tzinfo=UTC).timestamp())
    t_135m_open = int(datetime(2026, 11, 10, 17, 0, tzinfo=UTC).timestamp())
    t_405m_open = int(datetime(2026, 11, 10, 12, 30, tzinfo=UTC).timestamp())
    clock_ref = [int(datetime(2026, 11, 10, 19, 14, 10, tzinfo=UTC).timestamp())]
    closed_1m_end = int(datetime(2026, 11, 10, 19, 14, 0, tzinfo=UTC).timestamp())

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)

        class _OpenGapRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                bars = [
                    _wire_bar(ts, 5950.0, 5952.0, 5949.0, 5951.0, 2.0)
                    for ts in range(s_ts - (s_ts % 60), min(e_ts, closed_1m_end), 60)
                    if ts != old_gap
                    and has_open_session_in_range(ts, ts + 60, root_symbol="MES")
                ]
                return type(
                    "R",
                    (),
                    {"raw_bars": bars, "truncated": False, "provider_gap": False},
                )()

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-001"})
            )
        ) as auth_client:
            auth = TopstepAuthService(settings, auth_client)
            await auth.login("alice", "key-p1-001")
            agg = BarAggregator(timeframes=DEFAULT_AGGREGATION_TIMEFRAMES)
            signaled: list[tuple[str, int, str | None]] = []

            async def _spy_signal(evt: AggregatedBarEvent, tag: str | None) -> None:
                signaled.append((evt.timeframe, evt.bar.time, tag))

            svc = LiveFeedService(
                settings,
                auth,
                _OpenGapRest(),
                parquet_store,
                sqlite_store,
                aggregator=agg,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=DEFAULT_AGGREGATION_TIMEFRAMES,
                initial_backfill_bars=1220,
                on_bar_signal=_spy_signal,
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._last_connected_utc = clock_ref[0] - 60
                svc._contracts[CID_MES].subscribed_at_utc = clock_ref[0] - 60
                await svc.trigger_recovery(now_utc=clock_ref[0])

                c_state = svc._contracts[CID_MES]
                assert svc.feed_state == "LIVE"
                assert c_state.unresolved_gaps == 0
                assert (CID_MES, False, "405m") not in agg._incomplete_open_bars
                assert (CID_MES, False, "1d") not in agg._incomplete_open_bars
                assert (CID_MES, False, "135m") not in agg._incomplete_open_bars
                assert not await sqlite_store.is_interval_complete(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m"),
                    old_gap,
                    old_gap + 60,
                )

                signaled.clear()
                tick1_ts = int(datetime(2026, 11, 10, 19, 14, 30, tzinfo=UTC).timestamp())
                clock_ref[0] = tick1_ts
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, tick1_ts, 5955.0, 3.0, "GatewayTrade", 101.0)
                )
                tick2_ts = int(datetime(2026, 11, 10, 19, 15, 2, tzinfo=UTC).timestamp())
                clock_ref[0] = tick2_ts
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, tick2_ts, 5956.0, 2.0, "GatewayTrade", 102.0)
                )
                await svc.flush_pending_tasks()

                assert svc.feed_state == "LIVE"
                assert c_state.unresolved_gaps == 0
                assert ("135m", t_135m_open, None) in signaled
                assert ("405m", t_405m_open, None) in signaled
                assert session_open < old_gap < t_135m_open
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bug3_restart_with_1d_watermark_and_healed_overnight_1m_gap_no_rewind(
    tmp_path: Path,
) -> None:
    """Contract: Restarting with DEFAULT_AGGREGATION_TIMEFRAMES, a clean prior-week 1d
    watermark, and a persisted overnight >15m 1m PROVIDER_GAP must NOT rewind 1m REST
    backfill_start to the overnight gap or prior-week 1d watermark, and stays LIVE.

    Defect caught: Unclamped 1d/405m watermark overlap and raw compute_missing_ranges
    treating persisted non-blocking 1m PROVIDER_GAPs as unbackfilled gaps (P1-002).
    """
    prior_week_1d_open = int(datetime(2026, 11, 2, 23, 0, tzinfo=UTC).timestamp())
    prior_week_1d_end = int(datetime(2026, 11, 3, 22, 0, tzinfo=UTC).timestamp())
    session_open = int(datetime(2026, 11, 9, 23, 0, tzinfo=UTC).timestamp())
    overnight_gap = int(datetime(2026, 11, 10, 0, 5, tzinfo=UTC).timestamp())
    seeded_1m_end = int(datetime(2026, 11, 10, 19, 19, tzinfo=UTC).timestamp())
    seeded_1m_wm = seeded_1m_end - 60
    now_ts = int(datetime(2026, 11, 10, 19, 20, 10, tzinfo=UTC).timestamp())
    closed_end = int(datetime(2026, 11, 10, 19, 20, 0, tzinfo=UTC).timestamp())

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)
        key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
        key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")

        await parquet_store.upsert_bars(
            key_1d,
            [
                OHLCVBar(
                    time=prior_week_1d_open,
                    open=5900.0,
                    high=5910.0,
                    low=5895.0,
                    close=5905.0,
                    volume=500.0,
                    is_closed=True,
                )
            ],
            root_symbol="MES",
            now_utc=now_ts,
        )
        await sqlite_store.record_coverage(
            key_1d,
            prior_week_1d_open,
            prior_week_1d_end,
            status="COMPLETE",
        )
        await sqlite_store.upsert_watermark(key_1d, prior_week_1d_open)

        seeded_1m_bars = [
            OHLCVBar(
                time=ts,
                open=5950.0,
                high=5952.0,
                low=5949.0,
                close=5951.0,
                volume=2.0,
                is_closed=True,
            )
            for ts in range(session_open, seeded_1m_end, 60)
            if ts != overnight_gap
            and has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        await parquet_store.upsert_bars(
            key_1m, seeded_1m_bars, root_symbol="MES", now_utc=now_ts
        )
        await sqlite_store.record_coverage(
            key_1m, session_open, overnight_gap, status="COMPLETE"
        )
        await sqlite_store.record_coverage(
            key_1m,
            overnight_gap,
            overnight_gap + 60,
            status="PROVIDER_GAP",
            provider_gap=True,
        )
        await sqlite_store.record_coverage(
            key_1m, overnight_gap + 60, seeded_1m_end, status="COMPLETE"
        )
        await sqlite_store.upsert_watermark(key_1m, seeded_1m_wm)

        rest_calls: list[tuple[str, int, int]] = []

        class _TailRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                rest_calls.append((tf, s_ts, e_ts))
                bars = [
                    _wire_bar(ts, 5950.0, 5952.0, 5949.0, 5951.0, 2.0)
                    for ts in range(s_ts - (s_ts % 60), min(e_ts, closed_end), 60)
                    if ts != overnight_gap
                    and has_open_session_in_range(ts, ts + 60, root_symbol="MES")
                ]
                return type(
                    "R",
                    (),
                    {"raw_bars": bars, "truncated": False, "provider_gap": False},
                )()

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-002"})
            )
        ) as auth_client:
            auth = TopstepAuthService(settings, auth_client)
            await auth.login("alice", "key-p1-002")
            agg = BarAggregator(timeframes=DEFAULT_AGGREGATION_TIMEFRAMES)
            svc = LiveFeedService(
                settings,
                auth,
                _TailRest(),
                parquet_store,
                sqlite_store,
                aggregator=agg,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=DEFAULT_AGGREGATION_TIMEFRAMES,
                initial_backfill_bars=10,
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._last_connected_utc = now_ts - 60
                svc._contracts[CID_MES].subscribed_at_utc = now_ts - 60
                await svc.trigger_recovery(now_utc=now_ts)

                m1_starts = [s for tf, s, _ in rest_calls if tf == "1m"]
                assert m1_starts
                assert all(s >= seeded_1m_wm - 120 for s in m1_starts), (
                    f"1m backfill rewound unexpectedly: {rest_calls}"
                )
                assert all(s > overnight_gap and s > prior_week_1d_open for s in m1_starts)
                assert svc.feed_state == "LIVE"
                assert svc._contracts[CID_MES].unresolved_gaps == 0
                assert (CID_MES, False, "1d") not in agg._incomplete_open_bars
                assert (CID_MES, False, "405m") not in agg._incomplete_open_bars
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_bug4_per_contract_live_alerts_isolated_from_other_degraded_red_repro(
    tmp_path: Path,
) -> None:
    """Contract: A healthy LIVE contract (CID_MES) alerts independently (tag=None and
    AlertService enqueues alert_outbox) even when another contract (CID_MNQ) is DEGRADED,
    while aggregate live_alerts_enabled remains False and DEGRADED CID_MNQ stays SUPPRESSED.

    Defect caught: Aggregate feed_state == DEGRADED silencing actionable signals on healthy
    LIVE contracts in LiveFeedService._safe_persist_and_signal_events and main.py.
    """
    t0 = int(datetime(2026, 11, 10, 14, 0, tzinfo=UTC).timestamp())
    clock_ref = [t0 + 65]
    pw = "secret-bug4-pass"
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=PasswordHasher().hash(pw),
        signalr_enabled=True,
        alert_scanner_enabled=True,
        telegram_bot_token="123456:fake-token",
        telegram_chat_id="999999",
    )

    class _SelectiveRest:
        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            if kw["contract_id"] == CID_MNQ:
                raise httpx.ConnectError("MNQ unavailable")
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            cutoff = clock_ref[0] - (clock_ref[0] % 60)
            bars = [
                _wire_bar(ts, 5950.0, 5952.0, 5949.0, 5951.0, 2.0)
                for ts in range(s_ts - (s_ts % 60), min(e_ts, cutoff), 60)
                if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
            ]
            return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()

    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(
                200, json={"success": True, "errorCode": 0, "token": "jwt-b4"}
            )
        )
    )
    tg_calls: list[str] = []

    def _tg_handler(request: httpx.Request) -> httpx.Response:
        tg_calls.append(request.content.decode("utf-8"))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

    tg_client = httpx.AsyncClient(transport=httpx.MockTransport(_tg_handler))
    app = create_app(
        settings=settings,
        http_client=upstream,
        telegram_http_client=tg_client,
        clock=lambda: clock_ref[0],
    )
    try:
        async with app.router.lifespan_context(app):
            live_feed: LiveFeedService = app.state.live_feed_service
            alert_svc: AlertService = app.state.alert_service
            sqlite_store: SqliteStore = app.state.sqlite_store
            # Stop background dispatcher so process_once() runs deterministically
            await alert_svc.stop()

            # Swap rest client cleanly on app services for deterministic test
            live_feed._rest = _SelectiveRest()
            alert_svc.engine.register_evaluator(
                "per-contract-live-check",
                lambda evt: (
                    [
                        AlertCandidate(
                            strategy_id="per-contract-live-check",
                            strategy_version="1",
                            live_mode=evt.live_mode,
                            contract_id=evt.contract_id,
                            root_symbol=evt.root_symbol,
                            timeframe=evt.timeframe,
                            bar_time=evt.bar.time,
                            direction="LONG",
                            entry_price=evt.bar.close,
                            reason="LIVE contract alert check",
                        )
                    ]
                    if evt.timeframe == "1m" and evt.bar.is_closed
                    else []
                ),
            )
            emitted: list[tuple[str, int, str | None]] = []

            async def _spy_signal(evt: AggregatedBarEvent, tag: str | None) -> None:
                emitted.append((evt.contract_id, evt.bar.time, tag))
                await alert_svc.handle_bar_signal(evt, tag)

            live_feed._on_bar_signal = _spy_signal
            await app.state.topstep_auth.login("alice", "key-bug4", live=False)
            await live_feed.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            live_feed._last_connected_utc = t0
            await live_feed.trigger_recovery(now_utc=clock_ref[0])

            assert live_feed.feed_state == "DEGRADED"
            assert live_feed.live_alerts_enabled is False
            assert live_feed.is_contract_live_alerts_enabled(CID_MES) is True
            assert live_feed.is_contract_live_alerts_enabled(CID_MNQ) is False

            # Check AlertService directly via main.py's wired callback:
            assert alert_svc._is_live_alerts_allowed is not None
            assert alert_svc._is_live_alerts_allowed(CID_MES) is True, (
                "main.py live_alerts_check suppressed healthy LIVE contract CID_MES"
            )
            assert alert_svc._is_live_alerts_allowed(CID_MNQ) is False

            # Emit a live closed 1m bar on healthy CID_MES -> must NOT be SUPPRESSED
            emitted.clear()
            clock_ref[0] = t0 + 130
            live_feed.handle_hub_event(
                SignalRTickEvent(CID_MES, False, t0 + 130, 5955.0, 2.0, "GatewayTrade", 102.0)
            )
            clock_ref[0] = t0 + 185
            live_feed.handle_hub_event(
                SignalRTickEvent(CID_MES, False, t0 + 185, 5956.0, 1.0, "GatewayTrade", 103.0)
            )
            await live_feed.flush_pending_tasks()

            mes_closed = [item for item in emitted if item[0] == CID_MES and item[1] == t0 + 120]
            assert len(mes_closed) == 1
            assert mes_closed[0][2] is None, (
                f"Expected tag=None for healthy LIVE CID_MES, got {mes_closed[0][2]!r}"
            )

            await alert_svc.process_once()
            outbox_after_mes = await sqlite_store.list_outbox_alerts()
            assert len(outbox_after_mes) == 1
            assert outbox_after_mes[0].contract_id == CID_MES
            assert outbox_after_mes[0].bar_time == t0 + 120
            assert outbox_after_mes[0].status == "DELIVERED"
            assert len(tg_calls) == 1
            assert CID_MES in json.loads(tg_calls[0])["text"]

            # And fenced DEGRADED + RECOVERY_OWNED CID_MNQ routes incoming ticks into
            # recovery_queue (no live bar signal, no outbox row, no Telegram send)
            c_mnq = live_feed._contracts[CID_MNQ]
            assert c_mnq.state == "DEGRADED"
            assert c_mnq.write_owner_mode == "RECOVERY_OWNED"
            assert live_feed.is_contract_live_alerts_enabled(CID_MNQ) is False
            clock_ref[0] = t0 + 195
            live_feed.handle_hub_event(
                SignalRTickEvent(CID_MNQ, False, t0 + 195, 20000.0, 1.0, "GatewayTrade", 104.0)
            )
            clock_ref[0] = t0 + 245
            live_feed.handle_hub_event(
                SignalRTickEvent(CID_MNQ, False, t0 + 245, 20002.0, 1.0, "GatewayTrade", 105.0)
            )
            await live_feed.flush_pending_tasks()
            assert c_mnq.recovery_queue is not None
            assert c_mnq.recovery_queue.qsize() == 2
            mnq_closed = [item for item in emitted if item[0] == CID_MNQ and item[1] == t0 + 180]
            assert mnq_closed == []

            await alert_svc.process_once()
            outbox_after_mnq = await sqlite_store.list_outbox_alerts()
            assert len(outbox_after_mnq) == 1
            assert all(row.contract_id == CID_MES for row in outbox_after_mnq)
            assert len(tg_calls) == 1
    finally:
        await upstream.aclose()
        await tg_client.aclose()
