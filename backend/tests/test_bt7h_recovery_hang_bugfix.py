"""Regression and unit tests for bt7h recovery hang, HTTP 429 circuit-breaker, and lookback caps."""

from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path
from typing import Any, cast

import httpx
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.bar_aggregator import BarAggregator
from app.engine.instruments import StorageDatasetKey
from app.engine.session_calendar import NY_TZ
from app.main import create_app
from app.services.live_feed_service import ContractFeedRuntime, LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.errors import UpstreamHTTPError


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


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


async def test_recovery_hang_and_lookback_cap_red_repro(tmp_path: Path) -> None:
    """Contract: Enforce 180d chart-settings cap, 14d 1m GET /api/bars clamp, 429 short-circuit,
    and bounded <= 10,080 bucket restore on 280d 1m PROVIDER_GAP rows.

    Defect caught: Accepting 181d lookback, requesting 90d of 1m bars, continuing 429 recovery
    across remaining contracts/bootstrap, and expanding ~403k 1m gap buckets on the event loop.
    """
    pw = "secret-red-repro-pass"
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=PasswordHasher().hash(pw),
        signalr_enabled=False,
        alert_scanner_enabled=False,
    )

    def _upstream_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "errorCode": 0, "token": "jwt-red"})
        if request.url.path == "/api/History/retrieveBars":
            return httpx.Response(200, json={"success": True, "bars": []})
        return httpx.Response(404, json={})

    upstream = httpx.AsyncClient(transport=httpx.MockTransport(_upstream_handler))
    tg_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    app = create_app(settings=settings, http_client=upstream, telegram_http_client=tg_client)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi, base_url="http://127.0.0.1:8000"
            ) as client:
                login = await client.post("/api/auth/login", json={"password": pw})
                assert login.status_code == 200
                headers = {"X-CSRF-Token": login.json()["csrf_token"]}
                conn = await client.post(
                    "/api/connect",
                    json={"userName": "alice", "apiKey": "key-1"},
                    headers=headers,
                )
                assert conn.status_code == 200

                # 1) PUT /api/chart-settings must reject history_lookback_days=181 with 422.
                put_181 = await client.put(
                    "/api/chart-settings",
                    json={
                        "settings": {"symbol": {"precision": "default"}},
                        "history_lookback_days": 181,
                    },
                    headers=headers,
                )
                assert put_181.status_code == 422, (
                    f"Expected 422 for history_lookback_days=181, got {put_181.status_code}"
                )

                # 2) GET /api/bars 1m days=90 must clamp start_time span to <= 14 * 86400.
                bars_resp = await client.get(
                    "/api/bars",
                    params={
                        "contract_id": "CON.F.US.MES.Z26",
                        "timeframe": "1m",
                        "days": 90,
                    },
                )
                assert bars_resp.status_code == 200
                bars_body = bars_resp.json()
                span_sec = int(bars_body["end_time"]) - int(bars_body["start_time"])
                assert span_sec <= 14 * 86400, (
                    f"Expected 1m lookback span <= {14 * 86400}s, got {span_sec}s"
                )
    finally:
        await upstream.aclose()
        await tg_client.aclose()

    # 3) _run_recovery must short-circuit on the very first HTTP 429 across contracts & bootstrap.
    cid_mes = "CON.F.US.MES.Z26"
    cid_mnq = "CON.F.US.MNQ.Z26"
    now_ts = _et_ts(2026, 11, 11, 10, 0, 0)
    retrieve_calls = 0

    class _RateLimitedRest:
        async def retrieve_bars_paginated(self, **_kw: Any) -> Any:
            nonlocal retrieve_calls
            retrieve_calls += 1
            raise UpstreamHTTPError("429 Too Many Requests", status_code=429)

    sqlite_store = SqliteStore(tmp_path / "meta_repro.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet_repro", sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-repro"})
            )
        ) as auth_client:
            auth = TopstepAuthService(settings, auth_client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                _RateLimitedRest(),
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=("1m",)),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                degraded_retry_interval_sec=0.05,
                scanner_symbols=("MES", "MNQ"),
                scanner_enabled=True,
                scanner_bootstrap_days=2,
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )
            await svc.set_active_contracts([cid_mes, cid_mnq], live_mode=False)
            svc._scanner_contracts = {cid_mes: "MES", cid_mnq: "MNQ"}
            svc._running = True
            await svc._run_recovery(now_utc=now_ts)
            assert retrieve_calls == 1, (
                f"Expected immediate 429 short-circuit after 1 call, got {retrieve_calls}"
            )
            assert svc.feed_state == "DEGRADED"

            # 4) _restore_persisted_gap_buckets on a 280-day 1m PROVIDER_GAP row finishes in <0.5s
            # and bounds unhealed_gap_buckets["1m"] <= 10_080.
            gap_end = now_ts - (now_ts % 60)
            gap_start = gap_end - (280 * 86400)
            gap_key = StorageDatasetKey("topstepx", False, cid_mes, "1m")
            await sqlite_store.record_coverage(
                gap_key,
                gap_start,
                gap_end,
                status="PROVIDER_GAP",
                provider_gap=True,
            )
            c_state = ContractFeedRuntime(contract_id=cid_mes, live_mode=False, root_symbol="MES")
            t0 = time.perf_counter()
            await svc._restore_persisted_gap_buckets(
                c_state,
                "1m",
                closed_end=gap_end,
                expected_gen=svc._generation,
            )
            elapsed = time.perf_counter() - t0
            assert elapsed < 0.5, f"_restore_persisted_gap_buckets took {elapsed:.3f}s (>= 0.5s)"
            restored = c_state.unhealed_gap_buckets.get("1m", set())
            assert 0 < len(restored) <= 10_080, (
                f"Expected 1..10,080 restored 1m gap buckets, got {len(restored)}"
            )
            await svc.stop()
    finally:
        sqlite_store.close()


async def test_restore_persisted_gap_buckets_bounds_and_authoritative_cached_bars_bisect(
    tmp_path: Path,
) -> None:
    """Contract: _restore_persisted_gap_buckets skips stale intervals and caps <= 10,080 newest
    buckets per (cid, tf), while _load_authoritative_cached_bars excludes unhealed 1m/TF gaps
    via O(N log M) bisect_left in < 0.5s.

    Defect caught: Unbounded 280d gap expansion or O(N*M) synchronous scan stalling the event loop.
    """
    from app.engine.ohlcv import OHLCVBar
    from app.engine.session_calendar import bucket_bounds, has_open_session_in_range

    cid = "CON.F.US.MES.Z26"
    now_ts = _et_ts(2026, 11, 12, 12, 0, 0)
    closed_end = now_ts - (now_ts % 60)

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        alert_scanner_enabled=False,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-bisect"})
            )
        ) as auth_client:
            auth = TopstepAuthService(settings, auth_client)
            await auth.login("alice", "api-key")
            rest = httpx.AsyncClient()
            await rest.aclose()
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=("1m", "15m")),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: now_ts,
                monotonic_clock=lambda: 100.0,
            )

            key_1m = StorageDatasetKey("topstepx", False, cid, "1m")
            # Stale 1m gap older than 7d cutoff must be skipped completely.
            await sqlite_store.record_coverage(
                key_1m,
                closed_end - (30 * 86400),
                closed_end - (20 * 86400),
                status="PROVIDER_GAP",
                provider_gap=True,
            )
            c_stale = ContractFeedRuntime(contract_id=cid, live_mode=False, root_symbol="MES")
            await svc._restore_persisted_gap_buckets(
                c_stale, "1m", closed_end=closed_end, expected_gen=svc._generation
            )
            assert c_stale.unhealed_gap_buckets.get("1m", set()) == set()

            # 280d 1m PROVIDER_GAP must retain only newest <= 10,080 buckets in < 0.5s.
            await sqlite_store.record_coverage(
                key_1m,
                closed_end - (280 * 86400),
                closed_end,
                status="PROVIDER_GAP",
                provider_gap=True,
            )
            c_state = ContractFeedRuntime(contract_id=cid, live_mode=False, root_symbol="MES")
            t_start = time.perf_counter()
            await svc._restore_persisted_gap_buckets(
                c_state, "1m", closed_end=closed_end, expected_gen=svc._generation
            )
            restore_elapsed = time.perf_counter() - t_start
            assert restore_elapsed < 0.5
            restored_1m = c_state.unhealed_gap_buckets["1m"]
            assert len(restored_1m) <= 10_080
            assert len(restored_1m) > 9_000
            assert max(restored_1m) == closed_end - 60
            assert c_state.unhealed_gap_starts["1m"] == min(restored_1m)

            # Build 2,000 closed 15m bars under COMPLETE coverage and verify O(N log M) bisect_left
            # filters out exactly the 15m bars overlapping unhealed 1m or 15m buckets.
            key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
            bars_15m: list[OHLCVBar] = []
            cursor_15m = closed_end - (25 * 86400)
            cursor_15m -= cursor_15m % 900
            while len(bars_15m) < 2000 and cursor_15m + 900 <= closed_end:
                b_start, b_end = bucket_bounds(cursor_15m, "15m", root_symbol="MES")
                if has_open_session_in_range(b_start, b_end, root_symbol="MES"):
                    bars_15m.append(
                        OHLCVBar(b_start, 6000.0, 6002.0, 5999.0, 6001.0, 10.0, is_closed=True)
                    )
                cursor_15m = b_end
            assert len(bars_15m) >= 500
            await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MES", now_utc=now_ts)
            cov_start = bars_15m[0].time
            cov_end = bars_15m[-1].time + 900
            await sqlite_store.record_coverage(
                key_15m, cov_start, cov_end, status="COMPLETE", heal_existing=True
            )

            # Pick 3 specific 15m bars to taint via 1m unhealed buckets + 1 direct 15m gap bucket,
            # plus 10,080 total 1m gap buckets outside those bars to exercise M=10,080 scaling.
            tainted_1m_bars = {bars_15m[10].time, bars_15m[250].time, bars_15m[450].time}
            tainted_15m_direct = bars_15m[100].time
            unhealed_1m: set[int] = {
                bars_15m[10].time + 120,
                bars_15m[250].time,
                bars_15m[450].time + 840,
            }
            # Pad with 10,077 1m timestamps well after cov_end so total M == 10,080.
            pad_base = cov_end + 3600
            for idx in range(10_080 - len(unhealed_1m)):
                unhealed_1m.add(pad_base + idx * 60)
            c_state.unhealed_gap_buckets["1m"] = unhealed_1m
            c_state.unhealed_gap_buckets["15m"] = {tainted_15m_direct}

            t_scan = time.perf_counter()
            auth_bars = await svc._load_authoritative_cached_bars(
                key=key_15m,
                c_state=c_state,
                tf="15m",
                backfill_start=cov_start,
                closed_end=cov_end,
                expected_gen=svc._generation,
            )
            scan_elapsed = time.perf_counter() - t_scan
            assert scan_elapsed < 0.5
            excluded = tainted_1m_bars | {tainted_15m_direct}
            returned_times = {b.time for b in auth_bars}
            assert returned_times == {b.time for b in bars_15m} - excluded
            await svc.stop()
    finally:
        sqlite_store.close()


async def test_429_circuit_breaker_and_watchdog_cooldown_suppression(tmp_path: Path) -> None:
    """Contract: HTTP 429 during contract recovery or scanner 15m bootstrap aborts the burst,
    marks all contracts DEGRADED, clamps scanner_bootstrap_days <= 180, and suppresses watchdog
    retries until rate_limit_cooldown_sec elapses.

    Defect caught: Multi-contract 429 recovery/bootstrap cascade and immediate 0.5s retry storm.
    """
    cid_mes = "CON.F.US.MES.Z26"
    cid_mnq = "CON.F.US.MNQ.Z26"
    now_ts = _et_ts(2026, 11, 12, 12, 0, 0)
    mono_ref = [100.0]
    mode_ref = ["429_recovery"]  # "429_recovery" -> "429_bootstrap" -> "ok"
    calls: list[tuple[str, str]] = []

    class _ModeRest:
        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            cid = str(kw["contract_id"])
            tf = str(kw["timeframe"])
            calls.append((cid, tf))
            if mode_ref[0] == "429_recovery":
                raise UpstreamHTTPError("HTTP 429 rate limited", status_code=429)
            if mode_ref[0] == "429_bootstrap" and tf == "15m":
                raise UpstreamHTTPError("HTTP 429 scanner bootstrap", status_code=429)
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            step = 60 if tf == "1m" else 900
            cutoff = now_ts - (now_ts % step)
            bars = [
                {
                    "t": datetime.fromtimestamp(ts, tz=NY_TZ).isoformat(),
                    "o": 6000.0,
                    "h": 6002.0,
                    "l": 5999.0,
                    "c": 6001.0,
                    "v": 2.0,
                }
                for ts in range(s_ts - (s_ts % step), min(e_ts, cutoff), step)
            ]
            return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        alert_scanner_enabled=True,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-429"})
            )
        ) as auth_client:
            auth = TopstepAuthService(settings, auth_client)
            await auth.login("alice", "api-key")
            svc = LiveFeedService(
                settings,
                auth,
                _ModeRest(),
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(timeframes=("1m",)),
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                degraded_retry_interval_sec=0.05,
                rate_limit_cooldown_sec=5.0,
                scanner_symbols=("MES", "MNQ"),
                scanner_enabled=True,
                scanner_bootstrap_days=300,
                clock=lambda: now_ts,
                monotonic_clock=lambda: mono_ref[0],
            )
            assert svc._scanner_bootstrap_days == 180

            await svc.set_active_contracts([cid_mes, cid_mnq], live_mode=False)
            svc._scanner_contracts = {cid_mes: "MES", cid_mnq: "MNQ"}
            svc._running = True
            svc._last_scanner_refresh_mono = mono_ref[0]

            # 1) 429 on first contract recovery stops before MNQ or 15m scanner bootstrap.
            await svc._run_recovery(now_utc=now_ts)
            assert calls == [(cid_mes, "1m")]
            assert svc.feed_state == "DEGRADED"
            assert svc._contracts[cid_mes].state == "DEGRADED"
            assert svc._contracts[cid_mnq].state == "DEGRADED"
            assert svc._rate_limit_cooldown_until_mono == 105.0

            # 2) Watchdog tick past degraded_retry_interval_sec (0.05s) but inside 5.0s cooldown
            # must NOT start a new recovery attempt.
            mono_ref[0] = 102.0
            await svc.run_watchdog_tick()
            assert svc._recovery_task is None
            assert calls == [(cid_mes, "1m")]

            # 3) 429 during _bootstrap_scanner_15m_history on first contract also breaks before MNQ.
            calls.clear()
            mode_ref[0] = "429_bootstrap"
            mono_ref[0] = 106.0
            await svc.run_watchdog_tick()
            assert svc._recovery_task is not None
            await svc._recovery_task
            assert calls == [(cid_mes, "1m"), (cid_mes, "15m")]
            assert svc.feed_state == "DEGRADED"
            assert svc._contracts[cid_mes].state == "DEGRADED"
            assert svc._contracts[cid_mnq].state == "DEGRADED"
            assert svc._rate_limit_cooldown_until_mono == 111.0

            # 4) Once cooldown expires and upstream recovers, feed returns LIVE and clears cooldown.
            calls.clear()
            mode_ref[0] = "ok"
            mono_ref[0] = 112.0
            await svc.run_watchdog_tick()
            assert svc._recovery_task is not None
            await svc._recovery_task
            assert svc.feed_state == "LIVE"
            assert svc._rate_limit_cooldown_until_mono is None
            assert (cid_mes, "1m") in calls and (cid_mnq, "1m") in calls
            await svc.stop()
    finally:
        sqlite_store.close()


async def test_chart_settings_180_cap_and_bars_per_timeframe_clamping(tmp_path: Path) -> None:
    """Contract: PUT /api/chart-settings enforces 1..180|null (and sanitizes legacy 365 to null),
    while GET /api/bars enforces days <= 180 and clamps 1m<=14d, 5m<=45d, 405m<=180d.

    Defect caught: High-frequency 1m/5m bar requests spanning 180-365 days and triggering 429s.
    """
    pw = "secret-cap-clamp-pass"
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=PasswordHasher().hash(pw),
        signalr_enabled=False,
        alert_scanner_enabled=False,
    )

    def _upstream_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "errorCode": 0, "token": "jwt-cap"})
        if request.url.path == "/api/History/retrieveBars":
            return httpx.Response(200, json={"success": True, "bars": []})
        return httpx.Response(404, json={})

    upstream = httpx.AsyncClient(transport=httpx.MockTransport(_upstream_handler))
    tg_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    app = create_app(settings=settings, http_client=upstream, telegram_http_client=tg_client)
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi, base_url="http://127.0.0.1:8000"
            ) as client:
                login = await client.post("/api/auth/login", json={"password": pw})
                assert login.status_code == 200
                headers = {"X-CSRF-Token": login.json()["csrf_token"]}
                conn = await client.post(
                    "/api/connect",
                    json={"userName": "alice", "apiKey": "key-1"},
                    headers=headers,
                )
                assert conn.status_code == 200

                # Legacy 365 value in SQLite must sanitize to null on GET.
                await app.state.sqlite_store.upsert_user_preference(
                    "chart_settings_state",
                    {
                        "settings": {"symbol": {"precision": "default"}},
                        "history_lookback_days": 365,
                    },
                )
                legacy_get = await client.get("/api/chart-settings")
                assert legacy_get.status_code == 200
                assert legacy_get.json()["history_lookback_days"] is None

                # 180 accepted, 181 rejected with 422.
                put_180 = await client.put(
                    "/api/chart-settings",
                    json={"settings": {}, "history_lookback_days": 180},
                    headers=headers,
                )
                assert put_180.status_code == 200
                assert put_180.json()["history_lookback_days"] == 180

                put_181 = await client.put(
                    "/api/chart-settings",
                    json={"settings": {}, "history_lookback_days": 181},
                    headers=headers,
                )
                assert put_181.status_code == 422

                # GET /api/bars rejects days=181 with 422 and clamps 1m<=14d, 5m<=45d, 405m<=180d.
                bad_bars = await client.get(
                    "/api/bars",
                    params={"contract_id": "CON.F.US.MES.Z26", "timeframe": "405m", "days": 181},
                )
                assert bad_bars.status_code == 422

                for tf, req_days, expected_days in (
                    ("1m", 90, 14),
                    ("5m", 180, 45),
                    ("405m", 180, 180),
                ):
                    resp = await client.get(
                        "/api/bars",
                        params={
                            "contract_id": "CON.F.US.MES.Z26",
                            "timeframe": tf,
                            "days": req_days,
                        },
                    )
                    assert resp.status_code == 200
                    body = resp.json()
                    assert body["end_time"] - body["start_time"] == expected_days * 86400
    finally:
        await upstream.aclose()
        await tg_client.aclose()
