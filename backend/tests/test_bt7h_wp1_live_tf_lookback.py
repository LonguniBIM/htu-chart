"""Value-first tests for Milestone 1 WP1: live 45m/135m/405m aggregation and lookback."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.bar_aggregator import (
    DEFAULT_AGGREGATION_TIMEFRAMES,
    AggregatedBarEvent,
    BarAggregator,
    NormalizedTick,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    bucket_bounds,
    bucket_open_utc,
    has_open_session_in_range,
)
from app.main import create_app
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import TopstepRestClient
from app.topstep.signalr_hub import SignalRTickEvent


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


class _CaptureTransport:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.closed = False

    async def send_json(self, data: Any) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed = True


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

    async def stop(self) -> None:
        self.is_connected = False


def _wire_bar(ts: int, o: float, h: float, low: float, c: float, v: float) -> dict[str, Any]:
    return {
        "t": datetime.fromtimestamp(ts, tz=NY_TZ).isoformat(),
        "o": o,
        "h": h,
        "l": low,
        "c": c,
        "v": v,
    }


def test_default_aggregation_timeframes_and_ws_broadcaster_include_45m_135m_405m() -> None:
    """Contract: DEFAULT_AGGREGATION_TIMEFRAMES and WsBroadcaster support 45m, 135m, and 405m.

    Defect caught: Custom BT_7H timeframes missing from aggregator or WS subscribe allowlist.
    """
    expected = ("1m", "5m", "15m", "45m", "1h", "135m", "4h", "405m", "1d")
    assert DEFAULT_AGGREGATION_TIMEFRAMES == expected

    agg = BarAggregator()
    assert agg.timeframes == expected

    broadcaster = WsBroadcaster()
    assert broadcaster.supported_timeframes == expected
    assert {"45m", "135m", "405m"}.issubset(set(broadcaster.supported_timeframes))


def test_bar_aggregator_45m_135m_405m_globex_boundaries_and_ohlcv() -> None:
    """Contract: Live ticks aggregate into CME Globex 45m/135m/405m bars and close at 17:00 ET.

    Defect caught: Misaligned UTC bucketing or missing close transitions on 45m/135m/405m.
    """
    agg = BarAggregator()
    cid = "CON.F.US.MES.Z26"

    # Session opens 2026-11-10 18:00 ET.
    # Bucket 0: 45m=[18:00,18:45), 135m=[18:00,20:15), 405m=[18:00,00:45)
    t_open = _et_ts(2026, 11, 10, 18, 10, 0)
    t_cross_45 = _et_ts(2026, 11, 10, 18, 45, 5)
    t_cross_135 = _et_ts(2026, 11, 10, 20, 15, 5)
    t_cross_405 = _et_ts(2026, 11, 11, 0, 45, 5)

    r1 = agg.process_tick(NormalizedTick(cid, False, t_open, 6000.0, 4.0), now_utc=t_open)
    assert r1.accepted is True
    assert agg.get_open_bar(cid, False, "45m") == OHLCVBar(
        _et_ts(2026, 11, 10, 18, 0, 0), 6000.0, 6000.0, 6000.0, 6000.0, 4.0, is_closed=False
    )
    assert agg.get_open_bar(cid, False, "135m") == OHLCVBar(
        _et_ts(2026, 11, 10, 18, 0, 0), 6000.0, 6000.0, 6000.0, 6000.0, 4.0, is_closed=False
    )
    assert agg.get_open_bar(cid, False, "405m") == OHLCVBar(
        _et_ts(2026, 11, 10, 18, 0, 0), 6000.0, 6000.0, 6000.0, 6000.0, 4.0, is_closed=False
    )

    r2 = agg.process_tick(NormalizedTick(cid, False, t_cross_45, 6005.0, 3.0), now_utc=t_cross_45)
    closed_r2 = {e.timeframe: e.bar for e in r2.events if e.bar.is_closed}
    assert "45m" in closed_r2
    assert closed_r2["45m"].time == _et_ts(2026, 11, 10, 18, 0, 0)
    assert "135m" not in closed_r2
    assert "405m" not in closed_r2

    r3 = agg.process_tick(NormalizedTick(cid, False, t_cross_135, 5995.0, 2.0), now_utc=t_cross_135)
    closed_r3 = {e.timeframe: e.bar for e in r3.events if e.bar.is_closed}
    assert closed_r3["135m"] == OHLCVBar(
        _et_ts(2026, 11, 10, 18, 0, 0), 6000.0, 6005.0, 6000.0, 6005.0, 7.0, is_closed=True
    )
    assert "405m" not in closed_r3

    r4 = agg.process_tick(NormalizedTick(cid, False, t_cross_405, 6010.0, 1.0), now_utc=t_cross_405)
    closed_r4 = {e.timeframe: e.bar for e in r4.events if e.bar.is_closed}
    assert closed_r4["405m"] == OHLCVBar(
        _et_ts(2026, 11, 10, 18, 0, 0), 6000.0, 6005.0, 5995.0, 5995.0, 9.0, is_closed=True
    )
    assert agg.get_open_bar(cid, False, "405m") == OHLCVBar(
        _et_ts(2026, 11, 11, 0, 45, 0), 6010.0, 6010.0, 6010.0, 6010.0, 1.0, is_closed=False
    )

    # Final truncated 405m bucket of Globex day [14:15, 17:00) must close at 17:00 ET halt.
    t_late = _et_ts(2026, 11, 11, 16, 30, 0)
    agg.process_tick(NormalizedTick(cid, False, t_late, 6020.0, 5.0), now_utc=t_late)
    open_405m = agg.get_open_bar(cid, False, "405m")
    assert open_405m is not None
    assert open_405m.time == _et_ts(2026, 11, 11, 14, 15, 0)
    flushed = agg.flush_closed_bars(now_utc=_et_ts(2026, 11, 11, 17, 0, 0))
    flushed_by_tf = {e.timeframe: e.bar for e in flushed}
    assert flushed_by_tf["405m"].time == _et_ts(2026, 11, 11, 14, 15, 0)
    assert flushed_by_tf["405m"].is_closed is True


async def test_live_feed_service_recovers_persists_broadcasts_and_suppresses_f03_for_45m_135m_405m(
    tmp_path: Path,
) -> None:
    """Contract: LiveFeedService recovers watermarked 45m/135m/405m, enforces F03 suppression,
    and broadcasts live 45m/135m/405m bar updates over WsBroadcaster.

    Defect caught: KeyError on TIMEFRAME_SECONDS for 45m/135m/405m during watermarked recovery,
    missing WS broadcasts, or un-suppressed recovery alerts.
    """
    cid = "CON.F.US.MES.Z26"
    # Session open 18:00 ET -> 405m closes at 00:45 ET, 135m closes at 20:15/22:30/00:45 ET.
    session_open = _et_ts(2026, 11, 10, 18, 0, 0)
    second_405m_open = _et_ts(2026, 11, 11, 0, 45, 0)
    assert bucket_open_utc(second_405m_open, "405m") == second_405m_open
    # Contract subscribed at session_open; recovery runs at 00:46:00 ET after 00:45 1m bar closes.
    clock_ref = [session_open]
    recover_ts = second_405m_open + 60

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-wp1"})
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            req_start = int(
                datetime.fromisoformat(str(payload["startTime"]).replace("Z", "+00:00")).timestamp()
            )
            req_end = int(
                datetime.fromisoformat(str(payload["endTime"]).replace("Z", "+00:00")).timestamp()
            )
            bars: list[dict[str, Any]] = []
            ts = req_start - (req_start % 60)
            while ts < req_end and ts <= second_405m_open:
                if has_open_session_in_range(ts, ts + 60, root_symbol="MES"):
                    bars.append(_wire_bar(ts, 6000.0, 6002.0, 5999.0, 6001.0, 2.0))
                ts += 60
            return httpx.Response(200, json={"success": True, "bars": bars})
        return httpx.Response(404)

    settings = Settings(data_dir=tmp_path / "data")
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    broadcaster = WsBroadcaster()
    emitted_signals: list[tuple[AggregatedBarEvent, str | None]] = []

    async def on_signal(evt: AggregatedBarEvent, tag: str | None) -> None:
        emitted_signals.append((evt, tag))

    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        # Pre-seed watermarks for 45m/135m/405m to exercise wm_htf overlap path (no KeyError).
        for tf_seed, seed_ts in (
            ("1m", second_405m_open - 60),
            ("45m", _et_ts(2026, 11, 11, 0, 0, 0)),
            ("135m", _et_ts(2026, 11, 10, 22, 30, 0)),
            ("405m", session_open),
        ):
            seed_key = StorageDatasetKey("topstepx", False, cid, tf_seed)
            await sqlite_store.upsert_watermark(seed_key, seed_ts)
            _, seed_end = bucket_bounds(seed_ts, tf_seed, root_symbol="MES")
            await sqlite_store.record_coverage(
                seed_key, seed_ts, seed_end, status="COMPLETE"
            )

        client_transport = _CaptureTransport()
        ws_session = broadcaster.register(client_transport, defer_sender_start=True)
        for tf in ("45m", "135m", "405m"):
            sub_cid, sub_tf = broadcaster.subscribe(ws_session.client_id, cid, tf)
            assert (sub_cid, sub_tf) == (cid, tf)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "api-key")
            rest = TopstepRestClient(settings, auth, client)
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                aggregator=BarAggregator(),
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub()),
                on_bar_signal=on_signal,
                clock=lambda: clock_ref[0],
            )
            await svc.set_active_contracts([cid], live_mode=False)
            svc._last_connected_utc = session_open

            # 1) Recovery completes cleanly with F03 suppression on recovered historical bars.
            clock_ref[0] = recover_ts
            await svc.trigger_recovery(now_utc=recover_ts)
            assert svc.feed_state == "LIVE"
            assert any(
                evt.timeframe == "405m" and tag == "RECOVERED_HISTORICAL"
                for evt, tag in emitted_signals
            )
            assert any(
                evt.timeframe == "135m" and tag == "RECOVERED_HISTORICAL"
                for evt, tag in emitted_signals
            )
            assert all(tag == "RECOVERED_HISTORICAL" for _evt, tag in emitted_signals)

            # 2) Live tick in 00:45 bucket emits provisional updates for 45m/135m/405m.
            emitted_signals.clear()
            clock_ref[0] = second_405m_open + 65
            tick_live_1 = SignalRTickEvent(
                cid, False, second_405m_open + 65, 6010.0, 5.0, "GatewayTrade", 1.0
            )
            svc.handle_hub_event(tick_live_1)
            await svc.flush_pending_tasks()

            # Drain WS queue messages synchronously and verify exact provisional OHLCV payloads.
            provisional_by_tf: dict[str, dict[str, Any]] = {}
            while len(ws_session.queue) > 0:
                payload = await ws_session.queue.get()
                if payload and payload.get("type") == "bar_update":
                    provisional_by_tf[str(payload["timeframe"])] = payload
            expected_open_bar = {
                "time": second_405m_open,
                "open": 6000.0,
                "high": 6010.0,
                "low": 5999.0,
                "close": 6010.0,
                "volume": 7.0,
                "is_closed": False,
            }
            for custom_tf in ("45m", "135m", "405m"):
                assert custom_tf in provisional_by_tf
                assert provisional_by_tf[custom_tf]["bar"] == expected_open_bar

            # 3) Crossing next 405m boundary (07:30 ET) closes 45m/135m/405m with tag=None.
            bucket_0730 = _et_ts(2026, 11, 11, 7, 30, 0)
            clock_ref[0] = bucket_0730 + 5
            tick_live_close = SignalRTickEvent(
                cid, False, bucket_0730 + 5, 6015.0, 3.0, "GatewayTrade", 2.0
            )
            svc.handle_hub_event(tick_live_close)
            await svc.flush_pending_tasks()

            closed_ws_by_tf: dict[str, dict[str, Any]] = {}
            while len(ws_session.queue) > 0:
                payload = await ws_session.queue.get()
                if (
                    payload
                    and payload.get("type") == "bar_update"
                    and isinstance(payload.get("bar"), dict)
                    and payload["bar"].get("is_closed") is True
                ):
                    closed_ws_by_tf[str(payload["timeframe"])] = payload["bar"]
            expected_closed_bar = {
                "time": second_405m_open,
                "open": 6000.0,
                "high": 6010.0,
                "low": 5999.0,
                "close": 6010.0,
                "volume": 7.0,
                "is_closed": True,
            }
            for custom_tf in ("45m", "135m", "405m"):
                assert closed_ws_by_tf.get(custom_tf) == expected_closed_bar

            closed_live = {
                evt.timeframe: tag
                for evt, tag in emitted_signals
                if evt.bar.is_closed
            }
            assert closed_live.get("45m") is None
            assert closed_live.get("135m") is None
            assert closed_live.get("405m") is None
            assert "45m" in closed_live and "135m" in closed_live and "405m" in closed_live

            for custom_tf in ("45m", "135m", "405m"):
                persisted_bars = await parquet_store.read_bars(
                    StorageDatasetKey("topstepx", False, cid, custom_tf),
                    start_ts=second_405m_open,
                    end_ts=second_405m_open,
                    include_provisional=False,
                )
                assert len(persisted_bars) == 1
                assert persisted_bars[0].time == second_405m_open
                assert persisted_bars[0].open == 6000.0
                assert persisted_bars[0].high == 6010.0
                assert persisted_bars[0].low == 5999.0
                assert persisted_bars[0].close == 6010.0
                assert persisted_bars[0].volume == 7.0
                assert persisted_bars[0].is_closed is True

            await svc.stop()
    finally:
        await broadcaster.close_all()
        sqlite_store.close()


async def test_chart_settings_history_lookback_days_validation_and_persistence(
    tmp_path: Path,
) -> None:
    """Contract: PUT /api/chart-settings validates 1..180|null history_lookback_days and persists.

    Defect caught: Out-of-range lookback accepted, bool coerced to 1, or lookback lost on reload.
    """
    pw = "secret-wp1-pass"
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=PasswordHasher().hash(pw),
        signalr_enabled=False,
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(404, json={}))
    )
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

                for invalid_val in (0, -1, 181, True, 90.5, "90"):
                    bad = await client.put(
                        "/api/chart-settings",
                        json={
                            "settings": {"symbol": {"precision": "default"}},
                            "history_lookback_days": invalid_val,
                        },
                        headers=headers,
                    )
                    assert bad.status_code == 422, (
                        f"Expected 422 for {invalid_val!r}, got {bad.status_code}"
                    )

                put_ok = await client.put(
                    "/api/chart-settings",
                    json={
                        "settings": {"symbol": {"precision": "1/100"}},
                        "custom_timeframes": ["7h"],
                        "crosshair_magnet_locked": True,
                        "hide_bar_marks": True,
                        "history_lookback_days": 90,
                    },
                    headers=headers,
                )
                assert put_ok.status_code == 200
                assert put_ok.json()["history_lookback_days"] == 90

                get_ok = await client.get("/api/chart-settings")
                assert get_ok.status_code == 200
                assert get_ok.json()["history_lookback_days"] == 90

                # Omitting history_lookback_days preserves existing value & other flags.
                put_omit_lb = await client.put(
                    "/api/chart-settings",
                    json={
                        "settings": {"symbol": {"precision": "1/100"}},
                        "custom_timeframes": ["7h"],
                        "crosshair_magnet_locked": True,
                        "hide_bar_marks": True,
                    },
                    headers=headers,
                )
                assert put_omit_lb.status_code == 200
                assert put_omit_lb.json()["history_lookback_days"] == 90
                assert put_omit_lb.json()["custom_timeframes"] == ["7h"]
                assert put_omit_lb.json()["crosshair_magnet_locked"] is True
                assert put_omit_lb.json()["hide_bar_marks"] is True

                # Updating lookback while omitting custom_timeframes/flags preserves them all.
                put_omit_flags = await client.put(
                    "/api/chart-settings",
                    json={
                        "settings": {"symbol": {"precision": "1/100"}},
                        "history_lookback_days": 120,
                    },
                    headers=headers,
                )
                assert put_omit_flags.status_code == 200
                body_omit = put_omit_flags.json()
                assert body_omit["history_lookback_days"] == 120
                assert body_omit["custom_timeframes"] == ["7h"]
                assert body_omit["crosshair_magnet_locked"] is True
                assert body_omit["hide_bar_marks"] is True

                get_omit = await client.get("/api/chart-settings")
                assert get_omit.status_code == 200
                assert get_omit.json()["history_lookback_days"] == 120
                assert get_omit.json()["custom_timeframes"] == ["7h"]
                assert get_omit.json()["crosshair_magnet_locked"] is True
                assert get_omit.json()["hide_bar_marks"] is True

                # Explicit null clears back to Auto (None).
                put_null = await client.put(
                    "/api/chart-settings",
                    json={
                        "settings": {"symbol": {"precision": "1/100"}},
                        "history_lookback_days": None,
                    },
                    headers=headers,
                )
                assert put_null.status_code == 200
                assert put_null.json()["history_lookback_days"] is None
    finally:
        await upstream.aclose()
        await tg_client.aclose()


async def test_chart_settings_concurrent_puts_preserve_disjoint_fields(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Concurrent PUT /api/chart-settings serialize read-merge-write without lost updates.

    Defect caught: Two concurrent partial PUTs (one updating history_lookback_days, another
    updating hide_bar_marks) reading stale state and overwriting each other's changes (P1-R02).
    """
    pw = "secret-wp1-concurrent"
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=PasswordHasher().hash(pw),
        signalr_enabled=False,
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(404, json={}))
    )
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

                seed = await client.put(
                    "/api/chart-settings",
                    json={
                        "settings": {"symbol": {"precision": "1/100"}},
                        "custom_timeframes": ["7h"],
                        "crosshair_magnet_locked": True,
                        "hide_bar_marks": False,
                        "history_lookback_days": 30,
                    },
                    headers=headers,
                )
                assert seed.status_code == 200

                # Inject an async yield inside get_user_preference so unserialized PUTs overlap.
                store = app.state.sqlite_store
                orig_get_pref = store.get_user_preference

                async def slowed_get_pref(key: str) -> dict[str, Any] | None:
                    res = await orig_get_pref(key)
                    await asyncio.sleep(0.02)
                    return res

                monkeypatch.setattr(store, "get_user_preference", slowed_get_pref)
                resp_a, resp_b = await asyncio.gather(
                    client.put(
                        "/api/chart-settings",
                        json={
                            "settings": {"symbol": {"precision": "1/100"}},
                            "history_lookback_days": 180,
                        },
                        headers=headers,
                    ),
                    client.put(
                        "/api/chart-settings",
                        json={
                            "settings": {"symbol": {"precision": "1/100"}},
                            "hide_bar_marks": True,
                        },
                        headers=headers,
                    ),
                )
                assert resp_a.status_code == 200
                assert resp_b.status_code == 200

                final_get = await client.get("/api/chart-settings")
                assert final_get.status_code == 200
                final_body = final_get.json()
                assert final_body["history_lookback_days"] == 180
                assert final_body["hide_bar_marks"] is True
                assert final_body["custom_timeframes"] == ["7h"]
                assert final_body["crosshair_magnet_locked"] is True
    finally:
        await upstream.aclose()
        await tg_client.aclose()
