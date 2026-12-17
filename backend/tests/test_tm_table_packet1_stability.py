"""Packet 1 (Checkpoint 1A -> Checkpoint 1B Core) regression tests for TM Table stability."""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from argon2 import PasswordHasher
from fastapi.testclient import TestClient

from app.agent.context_service import ChartContextService, DataQualityError
from app.config import Settings
from app.engine.bar_aggregator import BarAggregator
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    bucket_bounds,
    latest_closed_bucket_end_utc,
)
from app.main import create_app
from app.services.command_service import CommandService
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import TopstepRestClient


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    password_hash = PasswordHasher().hash("packet1-pass-123")
    base = {
        "app_env": "development",
        "app_password_hash": password_hash,
        "app_session_secret": "packet1-session-secret-0123456789abcdef",
        "topstepx_username": "",
        "topstepx_api_key": "",
        "signalr_enabled": False,
        "alert_scanner_enabled": False,
        "alert_dispatcher_enabled": False,
        "agent_enabled": True,
        "data_dir": tmp_path,
    }
    base.update(overrides)
    return Settings(**base)


def _seed_closed_bars(
    start_ts: int,
    step_sec: int,
    count: int,
    base_price: float = 5000.0,
) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    for idx in range(count):
        t = start_ts + idx * step_sec
        px = base_price + (idx % 12) * 0.5
        bars.append(
            OHLCVBar(
                time=t,
                open=px,
                high=px + 2.0,
                low=px - 1.5,
                close=px + 0.75,
                volume=100.0 + idx,
                is_closed=True,
            )
        )
    return bars


def _seed_globex_closed_bars(
    now_utc: int,
    tf: str,
    count: int,
    *,
    root_symbol: str = "MES",
    base_price: float = 5000.0,
) -> tuple[list[OHLCVBar], int]:
    end_cutoff = latest_closed_bucket_end_utc(now_utc, tf, root_symbol=root_symbol)
    opens: list[int] = []
    cursor = end_cutoff - 1
    for _ in range(count):
        open_ts, _close_ts = bucket_bounds(cursor, tf, root_symbol=root_symbol)
        opens.append(open_ts)
        cursor = open_ts - 1
    opens.reverse()
    bars: list[OHLCVBar] = []
    for idx, t in enumerate(opens):
        px = base_price + (idx % 12) * 0.5
        bars.append(
            OHLCVBar(
                time=t,
                open=px,
                high=px + 2.0,
                low=px - 1.5,
                close=px + 0.75,
                volume=100.0 + idx,
                is_closed=True,
            )
        )
    return bars, end_cutoff


class _StubSignalRHub:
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


def _login_client(client: TestClient) -> str:
    login_resp = client.post(
        "/api/auth/login",
        json={"password": "packet1-pass-123"},
        headers={"Origin": "http://127.0.0.1:8000", "Host": "127.0.0.1:8000"},
    )
    assert login_resp.status_code == 200
    csrf_token = login_resp.json()["csrf_token"]
    assert isinstance(csrf_token, str) and csrf_token
    return csrf_token


def test_packet1b_optional_toggles_default_false() -> None:
    """Contract: Optional Packet 1B toggles and strict-stat rollback switch default False.

    Defect caught: Optional toggles accidentally enabled by default or missing from Settings.
    """
    settings = Settings()
    assert settings.parquet_lock_free_reads is False
    assert settings.agent_dedicated_compute_executor is False
    assert settings.agent_cache_strict_stat_bypass is False


def test_mtf_table_route_and_linearizable_token_ordering(tmp_path: Path) -> None:
    """Contract: GET /api/agent/indicators/mtf-table returns linearizable table_snapshot_token.

    Defect caught: Missing /api/agent/indicators/mtf-table route or non-linearizable
    (epoch 12, forming 5) snapshots receiving higher snapshot_order_id.
    """
    settings = _make_settings(tmp_path)
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    app = create_app(settings=settings, clock=lambda: t_now)
    with TestClient(app) as client:
        # Unauthenticated request must fail closed with 401
        unauth = client.get(
            "/api/agent/indicators/mtf-table?workspace_id=default&pane_id=pane-1",
            headers={"Host": "127.0.0.1:8000"},
        )
        assert unauth.status_code == 401

        csrf = _login_client(client)
        headers = {
            "Host": "127.0.0.1:8000",
            "Origin": "http://127.0.0.1:8000",
            "X-CSRF-Token": csrf,
        }

        # Seed Globex-aligned 15m/45m/135m/405m closed bars for pane-1 (MES @ 135m)
        parquet: ParquetStore = app.state.parquet_store
        sqlite: SqliteStore = app.state.sqlite_store
        cid = "CON.F.US.MES.Z26"
        for tf, cnt in (("15m", 120), ("45m", 60), ("135m", 40), ("405m", 35)):
            key = StorageDatasetKey("topstepx", False, cid, tf)
            bars, end_cutoff = _seed_globex_closed_bars(t_now, tf, cnt, root_symbol="MES")
            asyncio.run(parquet.upsert_bars(key, bars, root_symbol="MES", now_utc=t_now))
            asyncio.run(
                sqlite.record_coverage(
                    key,
                    bars[0].time,
                    end_cutoff,
                    status="COMPLETE",
                    heal_existing=True,
                )
            )

        ctx_resp = client.put(
            "/api/agent/context",
            json={
                "workspace_id": "default",
                "active_pane_id": "pane-1",
                "panes": [
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "135m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            },
            headers=headers,
        )
        assert ctx_resp.status_code == 200

        rule_spec = {
            "spec_version": "1.0",
            "indicator_id": "tm-1",
            "name": "Trend Magic",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {
                "kind": "trend_magic",
                "cci_period": 20,
                "atr_period": 5,
                "atr_multiplier": 1.0,
                "use_typical_price": True,
                "atr_smoothing": "sma",
                "show_mtf_table": True,
                "mtf_table_position": "top_right",
                "mtf_timeframes": ["405m", "135m", "45m", "15m"],
            },
        }
        val = client.post(
            "/api/agent/indicators/validate",
            json={"tier": "rule_spec", "rule_spec": rule_spec},
            headers=headers,
        )
        assert val.status_code == 200
        digest = val.json()["spec_digest"]
        prev = client.post(
            "/api/agent/indicators/preview",
            json={
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": rule_spec,
                "spec_digest": digest,
            },
            headers=headers,
        )
        assert prev.status_code == 200
        tok = prev.json()["preview_token"]
        app_res = client.post(
            "/api/agent/indicators/apply",
            json={
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": rule_spec,
                "spec_digest": digest,
                "preview_token": tok,
            },
            headers=headers,
        )
        assert app_res.status_code == 200

        mtf_resp = client.get(
            "/api/agent/indicators/mtf-table?workspace_id=default&pane_id=pane-1",
            headers={"Host": "127.0.0.1:8000"},
        )
        assert mtf_resp.status_code == 200
        mtf_body = mtf_resp.json()
        assert "table_snapshot_token" in mtf_body
        assert "status_by_indicator_id" in mtf_body
        assert mtf_body["status_by_indicator_id"]["tm-1"] == "ok"
        token1 = mtf_body["table_snapshot_token"]
        assert isinstance(token1["boot_id"], str) and len(token1["boot_id"]) > 8
        assert token1["context_revision"] == mtf_body["context_revision"]
        assert isinstance(token1["snapshot_order_id"], int) and token1["snapshot_order_id"] >= 1

        full_resp = client.get(
            "/api/agent/indicators?workspace_id=default&pane_id=pane-1",
            headers={"Host": "127.0.0.1:8000"},
        )
        assert full_resp.status_code == 200
        full_body = full_resp.json()
        assert "table_snapshot_token" in full_body
        token2 = full_body["table_snapshot_token"]
        assert token2["boot_id"] == token1["boot_id"]
        assert token2["snapshot_order_id"] > token1["snapshot_order_id"]

        # Verify LiveFeedService exposes capture_forming_snapshot + get_forming_rev
        live_feed: LiveFeedService = app.state.live_feed_service
        assert hasattr(live_feed, "capture_forming_snapshot")
        assert hasattr(live_feed, "get_forming_rev")
        rev0 = live_feed.get_forming_rev(cid, False)
        snap0, snap_rev0 = live_feed.capture_forming_snapshot(cid, False)
        assert snap_rev0 == rev0
        assert isinstance(snap0, dict)


def test_forming_rev_race_rejects_mixed_snapshot_and_fails_closed_after_max_attempts(
    tmp_path: Path,
) -> None:
    """Contract: Post-verify rejects snapshots whose forming_rev mutated and fails at 3 attempts.

    Defect caught: Mixed (epoch 12, forming 5) snapshot passing post-verify or getting an order_id.
    """
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)
    settings = _make_settings(tmp_path)
    cmd_service = CommandService(sqlite)

    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    cid = "CON.F.US.MES.Z26"
    agg = BarAggregator()
    live_feed = LiveFeedService(
        settings,
        TopstepAuthService(settings, httpx.AsyncClient()),
        TopstepRestClient(
            settings, TopstepAuthService(settings, httpx.AsyncClient()), httpx.AsyncClient()
        ),
        parquet,
        sqlite,
        aggregator=agg,
        signalr_hub=cast(Any, _StubSignalRHub()),
        clock=lambda: t_now,
    )

    async def _run_clean() -> None:
        key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
        bars_15m = _seed_closed_bars(t_now - 100 * 900, 900, 98)
        await parquet.upsert_bars(key_15m, bars_15m, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(
            key_15m,
            bars_15m[0].time,
            bars_15m[-1].time + 900,
            status="COMPLETE",
            heal_existing=True,
        )

        svc = ChartContextService(
            settings,
            parquet_store=parquet,
            sqlite_store=sqlite,
            command_service=cmd_service,
            clock=lambda: t_now,
            open_bar_provider=agg.get_open_bar,
            coordinator=coordinator,
            forming_snapshot_provider=live_feed.capture_forming_snapshot,
            forming_rev_provider=live_feed.get_forming_rev,
        )
        await svc.update_context(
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
        rule_spec = {
            "spec_version": "1.0",
            "indicator_id": "tm-race",
            "name": "Trend Magic",
            "mode": "live_indicator",
            "confirmation_timing": "intrabar",
            "repaint_allowed": True,
            "detection_rule": {
                "kind": "trend_magic",
                "mtf_timeframes": ["15m"],
                "show_mtf_table": True,
            },
        }
        val = await svc.validate_indicator(tier="rule_spec", rule_spec=rule_spec)
        prev = await svc.run_indicator_preview(
            workspace_id="default",
            pane_id="pane-1",
            tier="rule_spec",
            rule_spec=rule_spec,
            spec_digest=val["spec_digest"],
        )
        await svc.apply_indicator(
            workspace_id="default",
            pane_id="pane-1",
            tier="rule_spec",
            rule_spec=rule_spec,
            spec_digest=val["spec_digest"],
            preview_token=prev["preview_token"],
        )

        orig_eval = svc._evaluate_mtf_tables_only
        orig_pane_eval = svc._evaluate_indicator_records
        pane_eval_calls = 0
        eval_calls = 0
        fail_always = False

        async def _count_pane_eval(*args: Any, **kwargs: Any) -> Any:
            nonlocal pane_eval_calls
            pane_eval_calls += 1
            return await orig_pane_eval(*args, **kwargs)

        async def _mutating_eval(*args: Any, **kwargs: Any) -> Any:
            nonlocal eval_calls
            eval_calls += 1
            res = await orig_eval(*args, **kwargs)
            if fail_always or eval_calls == 1:
                live_feed.bump_forming_rev(cid, False)
            return res

        svc._evaluate_indicator_records = _count_pane_eval
        svc._evaluate_mtf_tables_only = _mutating_eval
        resp = await svc.get_mtf_table(workspace_id="default", pane_id="pane-1")
        assert eval_calls == 2
        assert pane_eval_calls == 0
        assert resp["table_snapshot_token"]["snapshot_order_id"] >= 1

        fail_always = True
        with pytest.raises(Exception) as exc_info:
            await svc.get_mtf_table(workspace_id="default", pane_id="pane-1")
        assert exc_info.type.__name__ in {
            "ServiceUnavailableError",
            "DataQualityError",
            "ExecutorOverloadError",
        }

    try:
        asyncio.run(_run_clean())
    finally:
        sqlite.close()


def test_executor_arbiter_slot_formula_inheritance_and_drain_timeout() -> None:
    """Contract: Arbiter enforces W=8/9/10 caps, 3:1 yield, 5s P1 timeout, P3 inheritance, drain.

    Defect caught: Executor saturation by forming/background work, P3->P0 escalation, or
    detaching active threads on drain timeout.
    """
    from app.storage import executor_arbiter as mod
    PriorityClass = mod.PriorityClass
    SharedExecutorArbiter = mod._SharedExecutorArbiter
    ExecutorOverloadError = mod.ExecutorOverloadError
    with_offload_class = mod.with_offload_class

    # 1. Universal slot formula at W=8, 9, 10
    assert mod.compute_slot_caps(8) == {
        PriorityClass.P3: 1,
        PriorityClass.P1: 2,
        PriorityClass.P2: 3,
        PriorityClass.P0: 7,
    }
    assert mod.compute_slot_caps(9) == {
        PriorityClass.P3: 1,
        PriorityClass.P1: 2,
        PriorityClass.P2: 4,
        PriorityClass.P0: 8,
    }
    assert mod.compute_slot_caps(10) == {
        PriorityClass.P3: 2,
        PriorityClass.P1: 3,
        PriorityClass.P2: 3,
        PriorityClass.P0: 9,
    }
    for w in (8, 9, 10, 12, 16):
        caps = mod.compute_slot_caps(w)
        assert caps[PriorityClass.P1] + caps[PriorityClass.P2] + caps[PriorityClass.P3] == w - 2
        assert caps[PriorityClass.P0] == w - 1

    # 2. Priority inheritance: P3 caller + P0 op_default_class stays P3
    with with_offload_class(PriorityClass.P3):
        assert mod.resolve_effective_class(PriorityClass.P0) == PriorityClass.P3
    with with_offload_class(PriorityClass.P0):
        assert mod.resolve_effective_class(PriorityClass.P0) == PriorityClass.P0
        assert mod.resolve_effective_class(PriorityClass.P2) == PriorityClass.P2

    async def _wait_until(
        predicate: Any,
        *,
        timeout_sec: float = 5.0,
        desc: str = "condition",
    ) -> None:
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            if predicate():
                return
            await asyncio.sleep(0.005)
        raise AssertionError(f"Timed out after {timeout_sec:.1f}s waiting for {desc}")

    async def _run() -> None:
        # 3. W=8: saturate P1(2), P2(3), P3(1) = 6 threads; P0 still gets 2 threads immediately
        arbiter = SharedExecutorArbiter(pool_size=8, interactive_wait_timeout_sec=0.15)
        gate = threading.Event()
        started_lower = threading.Event()
        active_lower = 0
        lock = threading.Lock()

        def _hold_lower() -> str:
            nonlocal active_lower
            with lock:
                active_lower += 1
                if active_lower == 6:
                    started_lower.set()
            gate.wait(timeout=10.0)
            return "lower-ok"

        lower_tasks: list[asyncio.Task[str]] = []
        q_p3_tasks: list[asyncio.Task[str]] = []
        try:
            lower_tasks = [
                asyncio.create_task(arbiter.run(_hold_lower, priority_class=PriorityClass.P3)),
                asyncio.create_task(arbiter.run(_hold_lower, priority_class=PriorityClass.P1)),
                asyncio.create_task(arbiter.run(_hold_lower, priority_class=PriorityClass.P1)),
                asyncio.create_task(arbiter.run(_hold_lower, priority_class=PriorityClass.P2)),
                asyncio.create_task(arbiter.run(_hold_lower, priority_class=PriorityClass.P2)),
                asyncio.create_task(arbiter.run(_hold_lower, priority_class=PriorityClass.P2)),
            ]
            assert await asyncio.to_thread(started_lower.wait, 5.0) is True

            # P0 dispatches immediately onto the 2 reserved threads!
            p0_res = await asyncio.wait_for(
                asyncio.gather(
                    arbiter.run(lambda: "p0-a", priority_class=PriorityClass.P0),
                    arbiter.run(lambda: "p0-b", priority_class=PriorityClass.P0),
                ),
                timeout=5.0,
            )
            assert p0_res == ["p0-a", "p0-b"]

            # P3 queue cap <= 4: enqueue 4 then 5th fails fast with ExecutorOverloadError
            q_p3_tasks = [
                asyncio.create_task(arbiter.run(_hold_lower, priority_class=PriorityClass.P3))
                for _ in range(4)
            ]
            await _wait_until(
                lambda: arbiter.queued_count(PriorityClass.P3) == 4,
                timeout_sec=5.0,
                desc="4 P3 tasks queued",
            )
            with pytest.raises(ExecutorOverloadError):
                await arbiter.run(lambda: "overflow", priority_class=PriorityClass.P3)
        finally:
            gate.set()
            if lower_tasks or q_p3_tasks:
                await asyncio.gather(*lower_tasks, *q_p3_tasks, return_exceptions=True)

        # 4. Continuous P0 backlog + 3:1 anti-starvation yield + P1 timeout -> ExecutorOverloadError
        # Occupy ALL W=8 threads (7 P0 + 1 P2), queue 2 P1 + 5 P0, release slots one-by-one.
        slot_evs = [threading.Event() for _ in range(7)]
        p2_slot_ev = threading.Event()
        init_entered = threading.Semaphore(0)
        dispatch_order: list[str] = []
        dispatch_lock = threading.Lock()
        queued_events = {
            name: threading.Event()
            for name in (
                "p1-first",
                "p0-q-0",
                "p0-q-1",
                "p0-q-2",
                "p1-second",
                "p0-q-3",
                "p0-q-4",
            )
        }
        q_step_evs = [threading.Event() for _ in range(5)]

        def _p0_hold(idx: int) -> str:
            init_entered.release()
            slot_evs[idx].wait(timeout=10.0)
            return f"p0-{idx}"

        def _p2_hold() -> str:
            init_entered.release()
            p2_slot_ev.wait(timeout=10.0)
            return "p2-hold"

        def _record_dispatch(name: str, hold_ev: threading.Event | None = None) -> str:
            with dispatch_lock:
                dispatch_order.append(name)
            queued_events[name].set()
            if hold_ev is not None:
                hold_ev.wait(timeout=10.0)
            return name

        arb_anti = SharedExecutorArbiter(pool_size=8, interactive_wait_timeout_sec=5.0)
        initial_p0: list[asyncio.Task[str]] = []
        initial_p2: asyncio.Task[str] | None = None
        queued_p0: list[asyncio.Task[str]] = []
        try:
            initial_p0 = [
                asyncio.create_task(arb_anti.run(_p0_hold, i, priority_class=PriorityClass.P0))
                for i in range(7)
            ]
            initial_p2 = asyncio.create_task(
                arb_anti.run(_p2_hold, priority_class=PriorityClass.P2)
            )
            for _ in range(8):
                assert await asyncio.to_thread(init_entered.acquire, timeout=5.0) is True

            queued_p0 = [
                asyncio.create_task(
                    arb_anti.run(
                        _record_dispatch,
                        f"p0-q-{i}",
                        q_step_evs[i],
                        priority_class=PriorityClass.P0,
                    )
                )
                for i in range(5)
            ]
            queued_p1_first = asyncio.create_task(
                arb_anti.run(_record_dispatch, "p1-first", None, priority_class=PriorityClass.P1)
            )
            queued_p1_second = asyncio.create_task(
                arb_anti.run(_record_dispatch, "p1-second", None, priority_class=PriorityClass.P1)
            )
            await _wait_until(
                lambda: (
                    arb_anti.queued_count(PriorityClass.P0) == 5
                    and arb_anti.queued_count(PriorityClass.P1) == 2
                ),
                timeout_sec=5.0,
                desc="5 P0 and 2 P1 tasks queued",
            )

            # Release slot 0 -> p1-first drains (resets P0 streak=0), then p0-q-0 takes slot 0.
            slot_evs[0].set()
            assert await asyncio.to_thread(queued_events["p1-first"].wait, 5.0) is True
            await queued_p1_first
            assert await asyncio.to_thread(queued_events["p0-q-0"].wait, 5.0) is True

            # Release slots 1 & 2 -> p0-q-1 and p0-q-2 dispatch (P0 streak reaches 3).
            slot_evs[1].set()
            assert await asyncio.to_thread(queued_events["p0-q-1"].wait, 5.0) is True
            slot_evs[2].set()
            assert await asyncio.to_thread(queued_events["p0-q-2"].wait, 5.0) is True

            # Release slot 3 -> 3:1 anti-starvation MUST dispatch p1-second BEFORE p0-q-3!
            slot_evs[3].set()
            assert await asyncio.to_thread(queued_events["p1-second"].wait, 5.0) is True
            await queued_p1_second

            # Release remaining P0 / queued P0 / P2 slots.
            for ev in slot_evs[4:]:
                ev.set()
            for ev in q_step_evs:
                ev.set()
            p2_slot_ev.set()
            await asyncio.gather(*initial_p0, initial_p2, *queued_p0)
            assert dispatch_order == [
                "p1-first",
                "p0-q-0",
                "p0-q-1",
                "p0-q-2",
                "p1-second",
                "p0-q-3",
                "p0-q-4",
            ]
        finally:
            for ev in slot_evs:
                ev.set()
            for ev in q_step_evs:
                ev.set()
            p2_slot_ev.set()
            pending_anti = [*initial_p0, *queued_p0]
            if initial_p2 is not None:
                pending_anti.append(initial_p2)
            if pending_anti:
                await asyncio.gather(*pending_anti, return_exceptions=True)

        # P1 timeout under blocked P0 saturation
        block_all = threading.Event()
        all_p0_started = threading.Semaphore(0)

        def _stuck_p0() -> str:
            all_p0_started.release()
            block_all.wait(timeout=10.0)
            return "done"

        arb_timeout = SharedExecutorArbiter(pool_size=8, interactive_wait_timeout_sec=0.1)
        stuck_tasks: list[asyncio.Task[str]] = []
        p2_task: asyncio.Task[Any] | None = None
        try:
            stuck_tasks = [
                asyncio.create_task(arb_timeout.run(_stuck_p0, priority_class=PriorityClass.P0))
                for _ in range(7)
            ]
            for _ in range(7):
                assert await asyncio.to_thread(all_p0_started.acquire, timeout=5.0) is True
            # Also occupy the 8th slot with P2 so pool is 8/8 full
            p2_started = threading.Event()
            p2_task = asyncio.create_task(
                arb_timeout.run(
                    lambda: (p2_started.set(), block_all.wait(timeout=10.0)),
                    priority_class=PriorityClass.P2,
                )
            )
            assert await asyncio.to_thread(p2_started.wait, 5.0) is True
            with pytest.raises(ExecutorOverloadError):
                await arb_timeout.run(lambda: "x", priority_class=PriorityClass.P1)

            # 5. Tracked worker shutdown returns DRAIN_TIMEOUT_ACTIVE_WORKERS
            # while workers stay stuck.
            drain_timeout_res = await arb_timeout.shutdown(timeout_sec=0.05)
            assert drain_timeout_res.status == "DRAIN_TIMEOUT_ACTIVE_WORKERS"
            assert len(drain_timeout_res.remaining_workers) == 8
            assert arb_timeout.active_worker_count == 8
            # New admissions rejected while draining
            with pytest.raises(ExecutorOverloadError):
                await arb_timeout.run(lambda: "nope", priority_class=PriorityClass.P0)

            block_all.set()
            await asyncio.gather(*stuck_tasks, p2_task)
            clean_res = await arb_timeout.shutdown(timeout_sec=5.0)
            assert clean_res.status == "QUIESCED_CLEAN"
            assert clean_res.remaining_workers == ()
        finally:
            block_all.set()
            pending_to = [*stuck_tasks]
            if p2_task is not None:
                pending_to.append(p2_task)
            if pending_to:
                await asyncio.gather(*pending_to, return_exceptions=True)
            await arb_timeout.shutdown(timeout_sec=5.0)
            await arbiter.shutdown(timeout_sec=5.0)
            await arb_anti.shutdown(timeout_sec=5.0)

    asyncio.run(_run())


def test_asgi_disconnect_cancels_queued_and_tracks_running_worker(tmp_path: Path) -> None:
    """Contract: Active ASGI disconnect cancels queued Lane 2 tasks and retains running worker slot.

    Defect caught: Disconnected clients consuming queued compute slots or releasing running
    worker slots prematurely.
    """
    from app.storage import executor_arbiter as mod
    PriorityClass = mod.PriorityClass
    settings = _make_settings(tmp_path)
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    app = create_app(settings=settings, clock=lambda: t_now)

    async def _run() -> None:
        async with app.router.lifespan_context(app):
            arbiter = app.state.executor_arbiter
            hold_event = threading.Event()
            running_started = threading.Event()
            queued_ran = False

            def _running_work() -> str:
                running_started.set()
                hold_event.wait(timeout=3.0)
                return "ran"

            def _queued_work() -> str:
                nonlocal queued_ran
                queued_ran = True
                return "should-not-run"

            # Saturate P3_max slots in arbiter
            p3_cap = arbiter.slot_caps[PriorityClass.P3]
            running_tasks = [
                asyncio.create_task(arbiter.run(_running_work, priority_class=PriorityClass.P3))
                for _ in range(p3_cap)
            ]
            await asyncio.to_thread(running_started.wait, 2.0)

            # Use routes_agent disconnect helper with an ASGI receive queue
            from app.api.routes_agent import _await_with_disconnect_watch

            async def _recv_disconnect_soon() -> dict[str, str]:
                await asyncio.sleep(0.03)
                return {"type": "http.disconnect"}

            class _FakeReq:
                async def receive(self) -> dict[str, str]:
                    return await _recv_disconnect_soon()

            queued_task = asyncio.create_task(
                arbiter.run(_queued_work, priority_class=PriorityClass.P3)
            )
            with pytest.raises(asyncio.CancelledError):
                await _await_with_disconnect_watch(cast(Any, _FakeReq()), queued_task)

            assert arbiter.active_count(PriorityClass.P3) == p3_cap
            hold_event.set()
            await asyncio.gather(*running_tasks)
            await asyncio.sleep(0.02)
            assert queued_ran is False
            assert arbiter.active_count(PriorityClass.P3) == 0

    asyncio.run(_run())


def test_two_writer_r10_aborts_before_replace_after_r11_commits(tmp_path: Path) -> None:
    """Contract: Stale R10 (seq=10) sees R11 (seq=11) committed and aborts before os.replace.

    Defect caught: Stale repair R10 overwriting newer completed repair R11 Parquet bytes or
    SQLite COMPLETE(11) status.
    """
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)

    t0 = _et_ts(2026, 11, 12, 9, 30, 0)
    t1 = t0 + 300
    key = StorageDatasetKey("topstepx", False, "CON.F.US.MES.Z26", "1m")
    r10_bars = [OHLCVBar(t0, 5000.0, 5001.0, 4999.0, 5000.5, 10.0, True)]
    r11_bars = [OHLCVBar(t0, 5010.0, 5012.0, 5009.0, 5011.5, 25.0, True)]

    async def _run() -> None:
        # R10 Step 0
        seq10 = await sqlite.begin_paired_repair(key, t0, t1)
        # R11 Step 0 + Step 1 + Step 2
        seq11 = await sqlite.begin_paired_repair(key, t0, t1)
        assert seq11 > seq10
        committed_11 = await sqlite.commit_paired_repair(
            key,
            t0,
            t1,
            fence_seq=seq11,
            parquet_write=lambda: parquet.upsert_bars(
                key, r11_bars, root_symbol="MES", now_utc=t1 + 60
            ),
        )
        assert committed_11 is True

        # R10 resumes Step 1+2 -> MUST abort BEFORE os.replace!
        replace_called = False

        async def _r10_write() -> None:
            nonlocal replace_called
            replace_called = True
            await parquet.upsert_bars(key, r10_bars, root_symbol="MES", now_utc=t1 + 60)

        committed_10 = await sqlite.commit_paired_repair(
            key,
            t0,
            t1,
            fence_seq=seq10,
            parquet_write=_r10_write,
        )
        assert committed_10 is False
        assert replace_called is False

        # R11 Parquet bytes & SQLite COMPLETE survive intact across restart
        sqlite.close()
        coord2 = pub._StoragePublicationCoordinator()
        sqlite2 = SqliteStore(tmp_path / "metadata.db", coordinator=coord2)
        sqlite2.initialize()
        parquet2 = ParquetStore(tmp_path, sqlite_store=sqlite2, coordinator=coord2)
        bars_disk = await parquet2.read_bars(key, include_provisional=False)
        assert len(bars_disk) == 1
        assert bars_disk[0].close == 5011.5
        assert await sqlite2.is_interval_complete(key, t0, t1) is True
        sqlite2.close()

    asyncio.run(_run())


def test_paired_repair_crash_between_step0_and_step2_fails_closed_after_restart(
    tmp_path: Path,
) -> None:
    """Contract: Crash between Step 0 and Step 2 fails closed across restart and bypass toggle.

    Defect caught: Partial repair leaving clean/incomplete SQLite coverage exposing stale/partial
    Parquet after restart.
    """
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)
    cid = "CON.F.US.MES.Z26"
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    t0 = t_now - 3600
    t1 = t_now - 1800
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")

    async def _run() -> None:
        bars = _seed_closed_bars(t_now - 40 * 900, 900, 38)
        await parquet.upsert_bars(key_15m, bars, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(
            key_15m, bars[0].time, bars[-1].time + 900, status="COMPLETE", heal_existing=True
        )

        seq = await sqlite.begin_paired_repair(key_15m, t0, t1)

        async def _crash_before_step2() -> None:
            raise RuntimeError("simulated crash after parquet replace before step 2")

        with pytest.raises(RuntimeError):
            await sqlite.commit_paired_repair(
                key_15m,
                t0,
                t1,
                fence_seq=seq,
                parquet_write=lambda: parquet.upsert_bars(
                    key_15m, bars, root_symbol="MES", now_utc=t_now
                ),
                post_parquet_hook=_crash_before_step2,
            )
        sqlite.close()

        # Restart with both bypass=False and bypass=True -> both fail closed!
        for bypass in (False, True):
            coord_restart = pub._StoragePublicationCoordinator()
            sqlite_r = SqliteStore(tmp_path / "metadata.db", coordinator=coord_restart)
            sqlite_r.initialize()
            parquet_r = ParquetStore(tmp_path, sqlite_store=sqlite_r, coordinator=coord_restart)
            settings_r = _make_settings(tmp_path, agent_cache_strict_stat_bypass=bypass)
            svc_r = ChartContextService(
                settings_r,
                parquet_store=parquet_r,
                sqlite_store=sqlite_r,
                command_service=CommandService(sqlite_r),
                clock=lambda: t_now,
                coordinator=coord_restart,
            )
            mtf_in = await svc_r._load_trend_magic_mtf_bars_for_tf(
                contract_id=cid,
                root_symbol="MES",
                live_mode=False,
                timeframe="15m",
                closed_limit=30,
                replay_cutoff_utc=None,
            )
            assert mtf_in.corrupted is True
            with pytest.raises(DataQualityError):
                await svc_r._load_causal_bars_for_indicator(
                    pane_snapshot={
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": cid,
                        "timeframe": "15m",
                        "live_mode": False,
                    },
                    contract_id=cid,
                    effective_cursor=None,
                    confirmation_timing="on_bar_close",
                    limit=30,
                    resample_from=None,
                )
            sqlite_r.close()

    asyncio.run(_run())


def test_cutoff_zero_and_out_of_cutoff_same_key_write_no_spurious_retry(tmp_path: Path) -> None:
    """Contract: _resolve_key_version preserves 0, ignores >=q_end writes, reads end_ts=q_end-1.

    Defect caught: `0 or tracker.version` fallback and live 1m append causing BT7H cache miss
    or spurious retry.
    """
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)
    settings = _make_settings(tmp_path)

    # 2026-11-12 18:10 ET (EST UTC-5) -> 18:00 ET Globex 405m boundary is 23:00:00 UTC.
    t_now = _et_ts(2026, 11, 12, 18, 10, 0)
    cid = "CON.F.US.MES.Z26"
    q_end = int(datetime(2026, 11, 12, 23, 0, 0, tzinfo=UTC).timestamp())
    key_1m = StorageDatasetKey("topstepx", False, cid, "1m")
    key_405m = StorageDatasetKey("topstepx", False, cid, "405m")

    # Simulate 7 committed writes at >= q_end so version==7 while version_before(q_end)==0
    for idx in range(7):
        ts = q_end + idx * 60
        coordinator.begin_write(key_1m, min_ts=ts)
        coordinator.end_write(key_1m, committed=True, min_ts=ts)

    tracker = coordinator.get_tracker(key_1m)
    assert tracker.version == 7
    assert tracker.version_before(q_end) == 0
    assert pub._resolve_key_version(tracker, q_end) == 0

    # In-flight 1m write at >= q_end must NOT conflict with cutoff q_end
    coordinator.begin_write(key_1m, min_ts=q_end + 420)
    assert coordinator.has_conflicting_in_flight(key_1m, q_end) is False
    stamp_during = coordinator.capture_scoped_stamp([(key_1m, q_end), (key_405m, q_end)])
    assert stamp_during is not None
    coordinator.end_write(key_1m, committed=True, min_ts=q_end + 420)
    stamp_after = coordinator.capture_scoped_stamp([(key_1m, q_end), (key_405m, q_end)])
    assert stamp_after == stamp_during

    # Verify BT7H live loader passes end_ts = q_end - 1 and hits cache on out-of-cutoff 1m write
    async def _run() -> None:
        bars_405 = _seed_closed_bars(q_end - 25 * 24300, 24300, 24)
        await parquet.upsert_bars(key_405m, bars_405, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_405m, 0, q_end, status="COMPLETE", heal_existing=True)

        svc = ChartContextService(
            settings,
            parquet_store=parquet,
            sqlite_store=sqlite,
            command_service=CommandService(sqlite),
            clock=lambda: t_now,
            coordinator=coordinator,
        )
        observed_end_ts: list[int | None] = []
        orig_read = parquet.read_bars

        async def _spy_read(key: StorageDatasetKey, **kwargs: Any) -> list[OHLCVBar]:
            observed_end_ts.append(kwargs.get("end_ts"))
            return await orig_read(key, **kwargs)

        parquet.read_bars = _spy_read
        await svc._prepare_bt7h_eval_inputs(
            contract_id=cid, root_symbol="MES", live_mode=False, effective_cursor=None, limit=None
        )
        assert len(observed_end_ts) > 0 and all(et == q_end - 1 for et in observed_end_ts)
        reads_after_cold = len(observed_end_ts)

        # Out-of-cutoff 1m write at q_end + 480 must NOT invalidate BT7H cache
        await parquet.upsert_bars(
            key_1m,
            [OHLCVBar(q_end + 480, 5000.0, 5001.0, 4999.0, 5000.5, 5.0, True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await svc._prepare_bt7h_eval_inputs(
            contract_id=cid, root_symbol="MES", live_mode=False, effective_cursor=None, limit=None
        )
        assert len(observed_end_ts) == reads_after_cold

        # Conflicting write < q_end DOES invalidate cache
        await parquet.upsert_bars(
            key_1m,
            [OHLCVBar(q_end - 60, 5000.0, 5001.0, 4999.0, 5000.5, 5.0, True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await svc._prepare_bt7h_eval_inputs(
            contract_id=cid, root_symbol="MES", live_mode=False, effective_cursor=None, limit=None
        )
        assert len(observed_end_ts) > reads_after_cold

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_cache_entry_stamp_mismatch_and_upsert_end_write_ordering(tmp_path: Path) -> None:
    """Contract: Mismatched entry_scoped_stamp recomputes; end_write runs before metadata upsert.

    Defect caught: Stale entry_scoped_stamp served on cache hit or metadata failure leaving
    in_flight_writes dangling.
    """
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)
    settings = _make_settings(tmp_path)
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    cid = "CON.F.US.MES.Z26"
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")

    async def _run() -> None:
        bars = _seed_closed_bars(t_now - 40 * 900, 900, 38)
        events: list[str] = []
        orig_end_write = coordinator.end_write
        orig_upsert_meta = sqlite.upsert_dataset_metadata

        def _spy_end_write(
            k: StorageDatasetKey,
            *,
            committed: bool,
            min_ts: int | None = None,
            **kwargs: Any,
        ) -> None:
            events.append("end_write")
            orig_end_write(k, committed=committed, min_ts=min_ts, **kwargs)

        async def _spy_upsert_meta(*args: Any, **kwargs: Any) -> None:
            events.append("upsert_dataset_metadata")
            await orig_upsert_meta(*args, **kwargs)

        coordinator.end_write = _spy_end_write
        sqlite.upsert_dataset_metadata = _spy_upsert_meta
        await parquet.upsert_bars(key_15m, bars, root_symbol="MES", now_utc=t_now)
        assert events == ["end_write", "upsert_dataset_metadata"]
        await sqlite.record_coverage(
            key_15m, bars[0].time, bars[-1].time + 900, status="COMPLETE", heal_existing=True
        )

        svc = ChartContextService(
            settings,
            parquet_store=parquet,
            sqlite_store=sqlite,
            command_service=CommandService(sqlite),
            clock=lambda: t_now,
            coordinator=coordinator,
        )
        await svc._load_trend_magic_mtf_bars_for_tf(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            timeframe="15m",
            closed_limit=30,
            replay_cutoff_utc=None,
        )
        assert len(svc._mtf_closed_bar_cache) == 1
        k0 = next(iter(svc._mtf_closed_bar_cache))
        entry = svc._mtf_closed_bar_cache[k0]
        # Mutate stored entry_scoped_stamp on cached tuple/entry -> hit MUST reject & recompute
        assert len(entry) >= 7
        corrupted_stamp = ((key_15m, 999999),)
        svc._mtf_closed_bar_cache[k0] = (*entry[:-1], corrupted_stamp)

        read_calls = 0
        orig_read = parquet.read_bars

        async def _count_read(k: StorageDatasetKey, **kw: Any) -> list[OHLCVBar]:
            nonlocal read_calls
            read_calls += 1
            return await orig_read(k, **kw)

        parquet.read_bars = _count_read
        await svc._load_trend_magic_mtf_bars_for_tf(
            contract_id=cid,
            root_symbol="MES",
            live_mode=False,
            timeframe="15m",
            closed_limit=30,
            replay_cutoff_utc=None,
        )
        assert read_calls >= 1

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_4pane_minute_cohort_metrics_with_toggles_off(tmp_path: Path) -> None:
    """Contract: 4-pane :00..:05 cohort (toggles OFF) hits 100% BT7H, >99% MTF, 0 retries.

    Defect caught: Unrelated contract writes or live 1m appends degrading 4-pane cache
    stability with optional toggles OFF.
    """
    from app.storage import publication as pub
    settings = _make_settings(tmp_path)
    assert settings.parquet_lock_free_reads is False
    assert settings.agent_dedicated_compute_executor is False

    t_now = _et_ts(2026, 11, 12, 18, 10, 0)
    q_end = latest_closed_bucket_end_utc(t_now, "405m", root_symbol="MES")
    clock_box = [t_now]
    app = create_app(settings=settings, clock=lambda: clock_box[0])
    symbols = [
        ("pane-1", "MES", "CON.F.US.MES.Z26"),
        ("pane-2", "MNQ", "CON.F.US.MNQ.Z26"),
        ("pane-3", "MYM", "CON.F.US.MYM.Z26"),
        ("pane-4", "MGC", "CON.F.US.MGC.Z26"),
    ]

    with TestClient(app) as client:
        csrf = _login_client(client)
        headers = {
            "Host": "127.0.0.1:8000",
            "Origin": "http://127.0.0.1:8000",
            "X-CSRF-Token": csrf,
        }
        parquet: ParquetStore = app.state.parquet_store
        sqlite: SqliteStore = app.state.sqlite_store
        svc: ChartContextService = app.state.chart_context_service

        panes_payload = []
        for pid, sym, cid in symbols:
            panes_payload.append(
                {
                    "pane_id": pid,
                    "root_symbol": sym,
                    "contract_id": cid,
                    "timeframe": "135m",
                    "live_mode": False,
                    "playback_mode": "live",
                }
            )
            for tf, step, cnt in (
                ("15m", 900, 100),
                ("45m", 2700, 50),
                ("135m", 8100, 35),
                ("405m", 24300, 20),
            ):
                key = StorageDatasetKey("topstepx", False, cid, tf)
                bars = _seed_closed_bars(q_end - cnt * step, step, cnt)
                asyncio.run(parquet.upsert_bars(key, bars, root_symbol=sym, now_utc=t_now))
                asyncio.run(
                    sqlite.record_coverage(key, 0, q_end, status="COMPLETE", heal_existing=True)
                )

        assert (
            client.put(
                "/api/agent/context",
                json={
                    "workspace_id": "default",
                    "active_pane_id": "pane-1",
                    "panes": panes_payload,
                },
                headers=headers,
            ).status_code
            == 200
        )

        # Apply BT7H + TM on all 4 panes
        for pid, _sym, _cid in symbols:
            for _ind_id, rule in (
                (
                    f"bt7h-{pid}",
                    {
                        "spec_version": "1.0",
                        "indicator_id": f"bt7h-{pid}",
                        "name": "BT7H",
                        "mode": "live_indicator",
                        "confirmation_timing": "on_bar_close",
                        "repaint_allowed": False,
                        "detection_rule": {"kind": "bt7h"},
                    },
                ),
                (
                    f"tm-{pid}",
                    {
                        "spec_version": "1.0",
                        "indicator_id": f"tm-{pid}",
                        "name": "TM",
                        "mode": "live_indicator",
                        "confirmation_timing": "on_bar_close",
                        "repaint_allowed": False,
                        "detection_rule": {
                            "kind": "trend_magic",
                            "show_mtf_table": True,
                            "mtf_timeframes": ["405m", "135m", "45m", "15m"],
                        },
                    },
                ),
            ):
                val = client.post(
                    "/api/agent/indicators/validate",
                    json={"tier": "rule_spec", "rule_spec": rule},
                    headers=headers,
                )
                assert val.status_code == 200
                dig = val.json()["spec_digest"]
                prev = client.post(
                    "/api/agent/indicators/preview",
                    json={
                        "workspace_id": "default",
                        "pane_id": pid,
                        "tier": "rule_spec",
                        "rule_spec": rule,
                        "spec_digest": dig,
                    },
                    headers=headers,
                )
                assert prev.status_code == 200
                app_r = client.post(
                    "/api/agent/indicators/apply",
                    json={
                        "workspace_id": "default",
                        "pane_id": pid,
                        "tier": "rule_spec",
                        "rule_spec": rule,
                        "spec_digest": dig,
                        "preview_token": prev.json()["preview_token"],
                    },
                    headers=headers,
                )
                assert app_r.status_code == 200

        # Warm pass on all 4 panes
        for pid, _sym, _cid in symbols:
            r = client.get(
                f"/api/agent/indicators/mtf-table?workspace_id=default&pane_id={pid}",
                headers={"Host": "127.0.0.1:8000"},
            )
            assert r.status_code == 200

        import time

        # Simulate :00..:05 1m closes across all 4 contracts while polling mtf-table
        bt7h_hits = 0
        bt7h_total = 0
        mtf_hits = 0
        mtf_total = 0
        mtf_latencies_ms: list[float] = []
        sqlite_write_latencies_ms: list[float] = []
        read_counter = 0
        orig_read = parquet.read_bars
        snapshot_verify_calls = 0
        coord = app.state.storage_coordinator
        orig_verify = coord.verify_and_assign_snapshot_order

        async def _count_reads(key: StorageDatasetKey, **kwargs: Any) -> list[OHLCVBar]:
            nonlocal read_counter
            read_counter += 1
            return await orig_read(key, **kwargs)

        def _count_verify(*args: Any, **kwargs: Any) -> Any:
            nonlocal snapshot_verify_calls
            snapshot_verify_calls += 1
            return orig_verify(*args, **kwargs)

        parquet.read_bars = _count_reads
        coord.verify_and_assign_snapshot_order = _count_verify

        for minute_idx in range(6):
            clock_box[0] = q_end + minute_idx * 60 + 5
            for pid, sym, cid in symbols:
                key_1m = StorageDatasetKey("topstepx", False, cid, "1m")
                bar_ts = q_end + minute_idx * 60
                bar_1m = OHLCVBar(bar_ts, 5000.0, 5001.0, 4999.0, 5000.5, 10.0, True)
                asyncio.run(
                    parquet.upsert_bars(key_1m, [bar_1m], root_symbol=sym, now_utc=clock_box[0])
                )
                t_w0 = time.perf_counter()
                asyncio.run(
                    sqlite.record_coverage(
                        key_1m,
                        bar_ts,
                        bar_ts + 60,
                        status="COMPLETE",
                    )
                )
                sqlite_write_latencies_ms.append((time.perf_counter() - t_w0) * 1000.0)

                before_reads = read_counter
                t_m0 = time.perf_counter()
                r_mtf = client.get(
                    f"/api/agent/indicators/mtf-table?workspace_id=default&pane_id={pid}",
                    headers={"Host": "127.0.0.1:8000"},
                )
                mtf_latencies_ms.append((time.perf_counter() - t_m0) * 1000.0)
                assert r_mtf.status_code == 200
                mtf_payload = r_mtf.json()
                tm_tables = mtf_payload["tables_by_indicator_id"][f"tm-{pid}"]
                assert len(tm_tables) == 1
                assert len(tm_tables[0]["rows"]) > 0
                mtf_total += 1
                if read_counter == before_reads:
                    mtf_hits += 1

                before_bt = read_counter
                asyncio.run(
                    svc._prepare_bt7h_eval_inputs(
                        contract_id=cid,
                        root_symbol=sym,
                        live_mode=False,
                        effective_cursor=None,
                        limit=None,
                    )
                )
                bt7h_total += 1
                if read_counter == before_bt:
                    bt7h_hits += 1

        mtf_sorted = sorted(mtf_latencies_ms)
        mtf_p95 = mtf_sorted[min(len(mtf_sorted) - 1, int(0.95 * len(mtf_sorted)))]
        sqlite_max = max(sqlite_write_latencies_ms)
        print(
            f"PACKET1B_COHORT_METRICS bt7h={bt7h_hits}/{bt7h_total} "
            f"mtf={mtf_hits}/{mtf_total} mtf_p95_ms={mtf_p95:.2f} "
            f"sqlite_write_max_ms={sqlite_max:.2f}"
        )
        assert bt7h_total == 24 and bt7h_hits == bt7h_total
        assert mtf_total == 24 and (mtf_hits / mtf_total) > 0.99
        assert snapshot_verify_calls == 24
        assert mtf_p95 < 150.0
        assert (
            pub._resolve_key_version(
                app.state.storage_coordinator.get_tracker(
                    StorageDatasetKey("topstepx", False, "CON.F.US.MES.Z26", "1m")
                ),
                q_end,
            )
            == 0
        )


def test_route_level_mtf_table_disconnect_cancels_queued_parquet_read(tmp_path: Path) -> None:
    """Contract: Real ASGI disconnect on /mtf-table cancels queued unshielded Parquet reads."""
    from app.storage import executor_arbiter as mod
    PriorityClass = mod.PriorityClass
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    settings = _make_settings(tmp_path)
    app = create_app(settings=settings, clock=lambda: t_now)
    cid = "CON.F.US.MES.Z26"

    async def _run() -> None:
        async with app.router.lifespan_context(app):
            parquet: ParquetStore = app.state.parquet_store
            sqlite: SqliteStore = app.state.sqlite_store
            svc: ChartContextService = app.state.chart_context_service
            arbiter = app.state.executor_arbiter

            key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
            bars_15m = _seed_closed_bars(t_now - 100 * 900, 900, 98)
            await parquet.upsert_bars(key_15m, bars_15m, root_symbol="MES", now_utc=t_now)
            await sqlite.record_coverage(
                key_15m,
                bars_15m[0].time,
                bars_15m[-1].time + 900,
                status="COMPLETE",
                heal_existing=True,
            )
            await svc.update_context(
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
            rule_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-disc-1",
                "name": "Trend Magic",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "mtf_timeframes": ["15m"],
                    "show_mtf_table": True,
                },
            }
            val = await svc.validate_indicator(tier="rule_spec", rule_spec=rule_spec)
            prev = await svc.run_indicator_preview(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=rule_spec,
                spec_digest=val["spec_digest"],
            )
            await svc.apply_indicator(
                workspace_id="default",
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=rule_spec,
                spec_digest=val["spec_digest"],
                preview_token=prev["preview_token"],
            )

            # Authenticate via ASGI login to obtain a valid session cookie.
            import json

            login_body = json.dumps({"password": "packet1-pass-123"}).encode("utf-8")
            login_sent = False
            cookie_pair = b""

            async def _login_recv() -> dict[str, Any]:
                nonlocal login_sent
                if not login_sent:
                    login_sent = True
                    return {"type": "http.request", "body": login_body, "more_body": False}
                return {"type": "http.disconnect"}

            async def _login_send(msg: dict[str, Any]) -> None:
                nonlocal cookie_pair
                if msg["type"] == "http.response.start":
                    for hk, hv in msg.get("headers", []):
                        if hk.lower() == b"set-cookie" and b"topstep_session=" in hv:
                            cookie_pair = hv.split(b";", 1)[0]

            await app(
                {
                    "type": "http",
                    "asgi": {"version": "3.0"},
                    "http_version": "1.1",
                    "method": "POST",
                    "scheme": "http",
                    "path": "/api/auth/login",
                    "raw_path": b"/api/auth/login",
                    "query_string": b"",
                    "headers": [
                        (b"host", b"127.0.0.1:8000"),
                        (b"origin", b"http://127.0.0.1:8000"),
                        (b"content-type", b"application/json"),
                    ],
                    "client": ("127.0.0.1", 12345),
                    "server": ("127.0.0.1", 8000),
                },
                _login_recv,
                _login_send,
            )
            assert cookie_pair

            # Saturate P3 worker slots before invoking GET /api/agent/indicators/mtf-table.
            hold_ev = threading.Event()
            started_ev = threading.Event()
            started_lock = threading.Lock()
            started_count = 0
            p3_cap = arbiter.slot_caps[PriorityClass.P3]

            def _hold_worker() -> None:
                nonlocal started_count
                with started_lock:
                    started_count += 1
                    if started_count >= p3_cap:
                        started_ev.set()
                hold_ev.wait(timeout=3.0)

            blockers = [
                asyncio.create_task(arbiter.run(_hold_worker, priority_class=PriorityClass.P3))
                for _ in range(p3_cap)
            ]
            await asyncio.to_thread(started_ev.wait, 2.0)

            sync_read_calls = 0
            orig_sync_read = parquet._read_bars_sync

            def _wrapped_sync_read(*args: Any, **kwargs: Any) -> list[OHLCVBar]:
                nonlocal sync_read_calls
                sync_read_calls += 1
                return orig_sync_read(*args, **kwargs)

            parquet._read_bars_sync = _wrapped_sync_read

            disconnect_sent = False
            responses: list[dict[str, Any]] = []

            async def _mtf_recv() -> dict[str, Any]:
                nonlocal disconnect_sent
                if not disconnect_sent:
                    disconnect_sent = True
                    await asyncio.sleep(0.05)
                    return {"type": "http.disconnect"}
                await asyncio.sleep(1.0)
                return {"type": "http.disconnect"}

            async def _mtf_send(msg: dict[str, Any]) -> None:
                responses.append(msg)

            await app(
                {
                    "type": "http",
                    "asgi": {"version": "3.0"},
                    "http_version": "1.1",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/api/agent/indicators/mtf-table",
                    "raw_path": b"/api/agent/indicators/mtf-table",
                    "query_string": b"workspace_id=default&pane_id=pane-1",
                    "headers": [
                        (b"host", b"127.0.0.1:8000"),
                        (b"cookie", cookie_pair),
                    ],
                    "client": ("127.0.0.1", 12346),
                    "server": ("127.0.0.1", 8000),
                },
                _mtf_recv,
                _mtf_send,
            )

            hold_ev.set()
            await asyncio.gather(*blockers)
            await asyncio.sleep(0.02)
            assert sync_read_calls == 0

    asyncio.run(_run())


def test_history_backfill_two_rest_barrier_b_survives_slow_a(tmp_path: Path) -> None:
    """Contract: Backfill fence claimed before REST lets faster B survive slow A."""
    from app.services.history_service import HistoryBackfillService
    from app.topstep.rest_client import PaginatedBarsResult

    sqlite = SqliteStore(tmp_path / "metadata.db")
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite)
    t_now = _et_ts(2026, 11, 12, 10, 0, 0)
    r_start = t_now - 900
    r_end = t_now
    cid = "CON.F.US.MES.Z26"
    key = StorageDatasetKey("topstepx", False, cid, "15m")

    async def _run() -> None:
        release_a = asyncio.Event()
        a_at_rest = asyncio.Event()
        call_num = 0

        class _BarrierRest:
            @staticmethod
            def active_redaction_secrets() -> tuple[str, ...]:
                return ()

            @staticmethod
            def redaction_scope() -> Any:
                import contextlib

                @contextlib.contextmanager
                def _ctx() -> Any:
                    class _Scope:
                        @staticmethod
                        def secrets() -> tuple[str, ...]:
                            return ()

                    yield _Scope()

                return _ctx()

            async def retrieve_bars_paginated(self, **_kwargs: Any) -> PaginatedBarsResult:
                nonlocal call_num
                call_num += 1
                if call_num == 1:
                    a_at_rest.set()
                    await release_a.wait()
                    raw = [
                        {
                            "t": "2026-11-12T14:45:00Z",
                            "o": 4900.0,
                            "h": 4902.0,
                            "l": 4899.0,
                            "c": 4901.0,
                            "v": 10.0,
                        }
                    ]
                    return PaginatedBarsResult(
                        raw_bars=raw,
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=r_start,
                        latest_bar_time=r_start,
                    )
                raw = [
                    {
                        "t": "2026-11-12T14:45:00Z",
                        "o": 5120.0,
                        "h": 5125.0,
                        "l": 5119.0,
                        "c": 5123.0,
                        "v": 25.0,
                    }
                ]
                return PaginatedBarsResult(
                    raw_bars=raw,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=r_start,
                    latest_bar_time=r_start,
                )

        svc = HistoryBackfillService(
            _make_settings(tmp_path), cast(Any, _BarrierRest()), parquet, sqlite
        )
        task_a = asyncio.create_task(
            svc.sync_and_read_bars(
                contract_id=cid,
                live=False,
                timeframe="15m",
                start_ts=r_start,
                end_ts=r_end,
                root_symbol="MES",
                now_utc=t_now,
            )
        )
        await a_at_rest.wait()
        # B starts while A is blocked at REST, commits fresher bar c=5123.0 cleanly.
        await svc.sync_and_read_bars(
            contract_id=cid,
            live=False,
            timeframe="15m",
            start_ts=r_start,
            end_ts=r_end,
            root_symbol="MES",
            now_utc=t_now,
        )
        release_a.set()
        await task_a

        final_bars = await parquet.read_bars(key, start_ts=r_start, end_ts=r_end)
        assert len(final_bars) == 1
        assert final_bars[0].close == 5123.0
        cov = await sqlite.get_coverage_intervals(key)
        assert len(cov) == 1 and cov[0].status == "COMPLETE"

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_disjoint_interval_repair_isolation_r11_b_does_not_block_r10_a(tmp_path: Path) -> None:
    """Contract: Disjoint repair R11 on interval B does not supersede or block R10 on A."""
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    cid = "CON.F.US.MES.Z26"
    key = StorageDatasetKey("topstepx", False, cid, "15m")
    a_start, a_end = t_now - 2700, t_now - 1800
    b_start, b_end = t_now - 900, t_now

    async def _run() -> None:
        seq_a = await sqlite.begin_paired_repair(key, a_start, a_end)
        seq_b = await sqlite.begin_paired_repair(key, b_start, b_end)
        assert seq_b > seq_a

        bar_a = OHLCVBar(a_start, 5010.0, 5012.0, 5009.0, 5011.0, 10.0, True)
        bar_b = OHLCVBar(b_start, 5020.0, 5022.0, 5019.0, 5021.0, 12.0, True)

        ok_b = await sqlite.commit_paired_repair(
            key,
            b_start,
            b_end,
            fence_seq=seq_b,
            parquet_write=lambda: parquet.upsert_bars(
                key, [bar_b], root_symbol="MES", now_utc=t_now
            ),
        )
        ok_a = await sqlite.commit_paired_repair(
            key,
            a_start,
            a_end,
            fence_seq=seq_a,
            parquet_write=lambda: parquet.upsert_bars(
                key, [bar_a], root_symbol="MES", now_utc=t_now
            ),
        )
        assert ok_b is True
        assert ok_a is True

        bars = await parquet.read_bars(key, start_ts=a_start, end_ts=b_end)
        assert [b.close for b in bars] == [5011.0, 5021.0]
        cov = await sqlite.get_coverage_intervals(key)
        assert all(iv.status == "COMPLETE" for iv in cov)

        # Overlapping newer Rule A quarantine on A MUST block stale R10 and survive intact.
        seq_a2 = await sqlite.begin_paired_repair(key, a_start, a_end)
        await sqlite.commit_quarantine_rule_a(key, a_start, a_start + 300, quarantined_count=1)
        ok_a2 = await sqlite.commit_paired_repair(
            key,
            a_start,
            a_end,
            fence_seq=seq_a2,
            parquet_write=None,
        )
        assert ok_a2 is False
        cov_after = await sqlite.get_coverage_intervals(key)
        assert any(iv.status == "CORRUPTED" and iv.start_ts == a_start for iv in cov_after)

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_mtf_table_overload_returns_503_not_200_corrupted(tmp_path: Path) -> None:
    """Contract: ExecutorOverloadError during MTF read returns HTTP 503, not 200 corrupted."""
    from app.storage import executor_arbiter as mod
    ExecutorOverloadError = mod.ExecutorOverloadError
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    settings = _make_settings(tmp_path)
    app = create_app(settings=settings, clock=lambda: t_now)
    cid = "CON.F.US.MES.Z26"

    with TestClient(app) as client:
        csrf = _login_client(client)
        headers = {
            "Host": "127.0.0.1:8000",
            "Origin": "http://127.0.0.1:8000",
            "X-CSRF-Token": csrf,
        }
        parquet: ParquetStore = app.state.parquet_store
        sqlite: SqliteStore = app.state.sqlite_store
        key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
        bars_15m = _seed_closed_bars(t_now - 100 * 900, 900, 98)
        asyncio.run(parquet.upsert_bars(key_15m, bars_15m, root_symbol="MES", now_utc=t_now))
        asyncio.run(
            sqlite.record_coverage(key_15m, 0, t_now, status="COMPLETE", heal_existing=True)
        )

        assert (
            client.put(
                "/api/agent/context",
                json={
                    "workspace_id": "default",
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": cid,
                            "timeframe": "15m",
                            "live_mode": False,
                            "playback_mode": "live",
                        }
                    ],
                },
                headers=headers,
            ).status_code
            == 200
        )
        rule = {
            "spec_version": "1.0",
            "indicator_id": "tm-503",
            "name": "TM",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {
                "kind": "trend_magic",
                "mtf_timeframes": ["15m"],
                "show_mtf_table": True,
            },
        }
        val = client.post(
            "/api/agent/indicators/validate",
            json={"tier": "rule_spec", "rule_spec": rule},
            headers=headers,
        )
        dig = val.json()["spec_digest"]
        prev = client.post(
            "/api/agent/indicators/preview",
            json={
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": rule,
                "spec_digest": dig,
            },
            headers=headers,
        )
        assert (
            client.post(
                "/api/agent/indicators/apply",
                json={
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": rule,
                    "spec_digest": dig,
                    "preview_token": prev.json()["preview_token"],
                },
                headers=headers,
            ).status_code
            == 200
        )

        # Bump SQLite key version so MTF cache stamp misses and reads Parquet.
        asyncio.run(
            sqlite.record_coverage(
                key_15m,
                t_now - 900,
                t_now,
                status="COMPLETE",
                heal_existing=True,
            )
        )

        async def _raise_overload(*_args: Any, **_kwargs: Any) -> list[OHLCVBar]:
            raise ExecutorOverloadError("simulated P3 overload")

        parquet.read_bars = _raise_overload
        resp = client.get(
            "/api/agent/indicators/mtf-table?workspace_id=default&pane_id=pane-1",
            headers={"Host": "127.0.0.1:8000"},
        )
        assert resp.status_code == 503


def test_warm_mtf_table_hit_performs_zero_pane_reads_and_resamples(tmp_path: Path) -> None:
    """Contract: Warm /mtf-table hit does 0 read_bars, 0 resamples, and 0 pane evaluations."""
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    settings = _make_settings(tmp_path)
    app = create_app(settings=settings, clock=lambda: t_now)
    cid = "CON.F.US.MES.Z26"

    with TestClient(app) as client:
        csrf = _login_client(client)
        headers = {
            "Host": "127.0.0.1:8000",
            "Origin": "http://127.0.0.1:8000",
            "X-CSRF-Token": csrf,
        }
        parquet: ParquetStore = app.state.parquet_store
        sqlite: SqliteStore = app.state.sqlite_store
        svc: ChartContextService = app.state.chart_context_service
        for tf, step, cnt in (("15m", 900, 100), ("45m", 2700, 50), ("135m", 8100, 35)):
            key = StorageDatasetKey("topstepx", False, cid, tf)
            bars = _seed_closed_bars(t_now - cnt * step, step, cnt)
            asyncio.run(parquet.upsert_bars(key, bars, root_symbol="MES", now_utc=t_now))
            asyncio.run(
                sqlite.record_coverage(key, 0, t_now, status="COMPLETE", heal_existing=True)
            )

        assert (
            client.put(
                "/api/agent/context",
                json={
                    "workspace_id": "default",
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": cid,
                            "timeframe": "15m",
                            "live_mode": False,
                            "playback_mode": "live",
                        }
                    ],
                },
                headers=headers,
            ).status_code
            == 200
        )
        rule = {
            "spec_version": "1.0",
            "indicator_id": "tm-warm",
            "name": "TM",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {
                "kind": "trend_magic",
                "mtf_timeframes": ["135m", "45m", "15m"],
                "show_mtf_table": True,
            },
        }
        val = client.post(
            "/api/agent/indicators/validate",
            json={"tier": "rule_spec", "rule_spec": rule},
            headers=headers,
        )
        dig = val.json()["spec_digest"]
        prev = client.post(
            "/api/agent/indicators/preview",
            json={
                "workspace_id": "default",
                "pane_id": "pane-1",
                "tier": "rule_spec",
                "rule_spec": rule,
                "spec_digest": dig,
            },
            headers=headers,
        )
        assert (
            client.post(
                "/api/agent/indicators/apply",
                json={
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": rule,
                    "spec_digest": dig,
                    "preview_token": prev.json()["preview_token"],
                },
                headers=headers,
            ).status_code
            == 200
        )

        # Warm first call
        warm_r = client.get(
            "/api/agent/indicators/mtf-table?workspace_id=default&pane_id=pane-1",
            headers={"Host": "127.0.0.1:8000"},
        )
        assert warm_r.status_code == 200

        read_calls = 0
        resample_calls = 0
        pane_eval_calls = 0
        orig_read = parquet.read_bars
        orig_resample = parquet.resample_with_issues
        orig_eval = svc._evaluate_indicator_records

        async def _count_read(*args: Any, **kwargs: Any) -> Any:
            nonlocal read_calls
            read_calls += 1
            return await orig_read(*args, **kwargs)

        async def _count_resample(*args: Any, **kwargs: Any) -> Any:
            nonlocal resample_calls
            resample_calls += 1
            return await orig_resample(*args, **kwargs)

        async def _count_eval(*args: Any, **kwargs: Any) -> Any:
            nonlocal pane_eval_calls
            pane_eval_calls += 1
            return await orig_eval(*args, **kwargs)

        parquet.read_bars = _count_read
        parquet.resample_with_issues = _count_resample
        svc._evaluate_indicator_records = _count_eval

        hit_r = client.get(
            "/api/agent/indicators/mtf-table?workspace_id=default&pane_id=pane-1",
            headers={"Host": "127.0.0.1:8000"},
        )
        assert hit_r.status_code == 200
        assert read_calls == 0
        assert resample_calls == 0
        assert pane_eval_calls == 0


def test_lifespan_shutdown_lock_holder_returns_drain_timeout_nonblocking(tmp_path: Path) -> None:
    """Contract: Lifespan shutdown returns DRAIN_TIMEOUT_ACTIVE_WORKERS without blocking."""
    import time

    from app.storage import executor_arbiter as mod
    PriorityClass = mod.PriorityClass
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    settings = _make_settings(tmp_path)
    app = create_app(settings=settings, clock=lambda: t_now)
    release_ev = threading.Event()
    lock_acquired = threading.Event()
    observed_status: str | None = None

    async def _run() -> None:
        nonlocal observed_status
        ctx = app.router.lifespan_context(app)
        await ctx.__aenter__()
        sqlite: SqliteStore = app.state.sqlite_store
        arbiter = app.state.executor_arbiter

        orig_shutdown = arbiter.shutdown

        async def _wrapped_shutdown(*args: Any, **kwargs: Any) -> Any:
            nonlocal observed_status
            res = await orig_shutdown(*args, **kwargs)
            observed_status = res.status
            return res

        arbiter.shutdown = _wrapped_shutdown

        def _hold_sqlite_lock() -> None:
            with sqlite._lock:
                lock_acquired.set()
                release_ev.wait(timeout=10.0)

        holder = asyncio.create_task(
            arbiter.run(_hold_sqlite_lock, priority_class=PriorityClass.P3)
        )
        await asyncio.to_thread(lock_acquired.wait, 2.0)
        assert lock_acquired.is_set()

        t0 = time.monotonic()
        await asyncio.wait_for(ctx.__aexit__(None, None, None), timeout=7.5)
        elapsed = time.monotonic() - t0
        assert observed_status == "DRAIN_TIMEOUT_ACTIVE_WORKERS"
        assert elapsed < 7.5
        release_ev.set()
        await holder

    try:
        asyncio.run(_run())
    finally:
        release_ev.set()


def test_lifespan_shutdown_stuck_recovery_worker_hits_shared_5s_deadline(tmp_path: Path) -> None:
    """Contract: Recovery task stuck in _await_shielded honors shared 5s deadline on shutdown."""
    import time

    from app.storage import executor_arbiter as mod
    PriorityClass = mod.PriorityClass
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    settings = _make_settings(tmp_path)
    app = create_app(settings=settings, clock=lambda: t_now)
    release_ev = threading.Event()
    lock_acquired = threading.Event()
    observed_status: str | None = None

    async def _run() -> None:
        nonlocal observed_status
        ctx = app.router.lifespan_context(app)
        await ctx.__aenter__()
        sqlite: SqliteStore = app.state.sqlite_store
        live_feed: LiveFeedService = app.state.live_feed_service
        arbiter = app.state.executor_arbiter

        orig_shutdown = arbiter.shutdown

        async def _wrapped_shutdown(*args: Any, **kwargs: Any) -> Any:
            nonlocal observed_status
            res = await orig_shutdown(*args, **kwargs)
            observed_status = res.status
            return res

        arbiter.shutdown = _wrapped_shutdown

        def _hold_sqlite_lock() -> None:
            with sqlite._lock:
                lock_acquired.set()
                release_ev.wait(timeout=10.0)

        async def _stuck_recovery() -> None:
            await live_feed._await_shielded(
                arbiter.run(_hold_sqlite_lock, priority_class=PriorityClass.P2)
            )

        live_feed._recovery_task = asyncio.create_task(_stuck_recovery())
        await asyncio.to_thread(lock_acquired.wait, 2.0)
        assert lock_acquired.is_set()

        t0 = time.monotonic()
        await asyncio.wait_for(ctx.__aexit__(None, None, None), timeout=7.5)
        elapsed = time.monotonic() - t0
        assert observed_status == "DRAIN_TIMEOUT_ACTIVE_WORKERS"
        assert elapsed < 7.5
        release_ev.set()
        if live_feed._recovery_task is not None:
            with pytest.raises((asyncio.CancelledError, Exception)):
                await live_feed._recovery_task

    try:
        asyncio.run(_run())
    finally:
        release_ev.set()


def test_history_backfill_enforces_half_open_interval_end_boundary(tmp_path: Path) -> None:
    """Contract: Backfill for [a, b) rejects bar at exact timestamp b owned by [b, c)."""
    from app.services.history_service import HistoryBackfillService
    from app.topstep.rest_client import PaginatedBarsResult

    sqlite = SqliteStore(tmp_path / "metadata.db")
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite)
    a_start = _et_ts(2026, 11, 12, 9, 30, 0)  # 14:30Z
    b_bound = _et_ts(2026, 11, 12, 9, 45, 0)  # 14:45Z
    c_end = _et_ts(2026, 11, 12, 10, 0, 0)  # 15:00Z
    cid = "CON.F.US.MES.Z26"
    key = StorageDatasetKey("topstepx", False, cid, "15m")

    async def _run() -> None:
        # Seed authoritative bar at b_bound owned by [b_bound, c_end)
        await parquet.upsert_bars(
            key,
            [OHLCVBar(b_bound, 5500.0, 5502.0, 5499.0, 5501.0, 40.0, True)],
            root_symbol="MES",
            now_utc=c_end,
        )
        await sqlite.record_coverage(
            key, b_bound, c_end, status="COMPLETE", heal_existing=True
        )

        class _BoundaryRest:
            @staticmethod
            def active_redaction_secrets() -> tuple[str, ...]:
                return ()

            @staticmethod
            def redaction_scope() -> Any:
                import contextlib

                @contextlib.contextmanager
                def _ctx() -> Any:
                    class _Scope:
                        @staticmethod
                        def secrets() -> tuple[str, ...]:
                            return ()

                    yield _Scope()

                return _ctx()

            async def retrieve_bars_paginated(self, **_kwargs: Any) -> PaginatedBarsResult:
                raw = [
                    {
                        "t": "2026-11-12T14:30:00Z",
                        "o": 5000.0,
                        "h": 5002.0,
                        "l": 4999.0,
                        "c": 5001.0,
                        "v": 15.0,
                    },
                    {
                        # Exact right boundary b_bound MUST be rejected for [a_start, b_bound)!
                        "t": "2026-11-12T14:45:00Z",
                        "o": 4000.0,
                        "h": 4002.0,
                        "l": 3999.0,
                        "c": 4001.0,
                        "v": 99.0,
                    },
                ]
                return PaginatedBarsResult(
                    raw_bars=raw,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=a_start,
                    latest_bar_time=b_bound,
                )

        svc = HistoryBackfillService(
            _make_settings(tmp_path), cast(Any, _BoundaryRest()), parquet, sqlite
        )
        await svc.sync_and_read_bars(
            contract_id=cid,
            live=False,
            timeframe="15m",
            start_ts=a_start,
            end_ts=c_end,
            root_symbol="MES",
            now_utc=c_end,
        )
        bars_a = await parquet.read_bars(key, start_ts=a_start, end_ts=b_bound - 1)
        assert len(bars_a) == 1 and bars_a[0].close == 5001.0
        bars_b = await parquet.read_bars(key, start_ts=b_bound, end_ts=b_bound)
        assert len(bars_b) == 1
        assert bars_b[0].close == 5501.0
        cov = await sqlite.get_coverage_intervals(key)
        assert cov and all(iv.status == "COMPLETE" for iv in cov)

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_history_quarantine_plus_valid_bars_race_does_not_overwrite_newer_b(tmp_path: Path) -> None:
    """Contract: Slow backfill A with q_count>0 + valid_bars aborts under lock after B wins."""
    from app.services.history_service import HistoryBackfillService
    from app.topstep.rest_client import PaginatedBarsResult

    sqlite = SqliteStore(tmp_path / "metadata.db")
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite)
    r_start = _et_ts(2026, 11, 12, 9, 30, 0)  # 14:30Z
    r_end = _et_ts(2026, 11, 12, 10, 0, 0)  # 15:00Z
    cid = "CON.F.US.MES.Z26"
    key = StorageDatasetKey("topstepx", False, cid, "15m")

    async def _run() -> None:
        release_a = asyncio.Event()
        a_at_rest = asyncio.Event()
        call_num = 0

        class _QuarantineRaceRest:
            @staticmethod
            def active_redaction_secrets() -> tuple[str, ...]:
                return ()

            @staticmethod
            def redaction_scope() -> Any:
                import contextlib

                @contextlib.contextmanager
                def _ctx() -> Any:
                    class _Scope:
                        @staticmethod
                        def secrets() -> tuple[str, ...]:
                            return ()

                    yield _Scope()

                return _ctx()

            async def retrieve_bars_paginated(self, **_kwargs: Any) -> PaginatedBarsResult:
                nonlocal call_num
                call_num += 1
                if call_num == 1:
                    a_at_rest.set()
                    await release_a.wait()
                    # Slow A returns 1 valid bar (14:30Z) + 1 invalid bar (14:45Z high < low)
                    raw = [
                        {
                            "t": "2026-11-12T14:30:00Z",
                            "o": 4900.0,
                            "h": 4902.0,
                            "l": 4899.0,
                            "c": 4901.0,
                            "v": 10.0,
                        },
                        {
                            "t": "2026-11-12T14:45:00Z",
                            "o": 4900.0,
                            "h": 4890.0,
                            "l": 4910.0,
                            "c": 4900.0,
                            "v": 10.0,
                        },
                    ]
                    return PaginatedBarsResult(
                        raw_bars=raw,
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=r_start,
                        latest_bar_time=r_start + 900,
                    )
                # Fast B returns clean bars for both 14:30Z and 14:45Z
                raw = [
                    {
                        "t": "2026-11-12T14:30:00Z",
                        "o": 5200.0,
                        "h": 5202.0,
                        "l": 5199.0,
                        "c": 5201.0,
                        "v": 25.0,
                    },
                    {
                        "t": "2026-11-12T14:45:00Z",
                        "o": 5210.0,
                        "h": 5212.0,
                        "l": 5209.0,
                        "c": 5211.0,
                        "v": 30.0,
                    },
                ]
                return PaginatedBarsResult(
                    raw_bars=raw,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=r_start,
                    latest_bar_time=r_start + 900,
                )

        svc = HistoryBackfillService(
            _make_settings(tmp_path), cast(Any, _QuarantineRaceRest()), parquet, sqlite
        )
        task_a = asyncio.create_task(
            svc.sync_and_read_bars(
                contract_id=cid,
                live=False,
                timeframe="15m",
                start_ts=r_start,
                end_ts=r_end,
                root_symbol="MES",
                now_utc=r_end,
            )
        )
        await a_at_rest.wait()
        await svc.sync_and_read_bars(
            contract_id=cid,
            live=False,
            timeframe="15m",
            start_ts=r_start,
            end_ts=r_end,
            root_symbol="MES",
            now_utc=r_end,
        )
        release_a.set()
        await task_a

        bars = await parquet.read_bars(key, start_ts=r_start, end_ts=r_end)
        assert [b.close for b in bars] == [5201.0, 5211.0]
        cov = await sqlite.get_coverage_intervals(key)
        assert len(cov) == 1 and cov[0].status == "COMPLETE"

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_forming_indicators_single_flight_and_replay_ignores_forming_rev(tmp_path: Path) -> None:
    """Contract: trigger=forming dedups single-flight (cancel on 0 waiters) & Replay ignores rev."""
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)
    settings = _make_settings(tmp_path)
    t_now = _et_ts(2026, 11, 12, 10, 5, 0)
    cid = "CON.F.US.MES.Z26"
    agg = BarAggregator()
    live_feed = LiveFeedService(
        settings,
        TopstepAuthService(settings, httpx.AsyncClient()),
        TopstepRestClient(
            settings, TopstepAuthService(settings, httpx.AsyncClient()), httpx.AsyncClient()
        ),
        parquet,
        sqlite,
        aggregator=agg,
        signalr_hub=cast(Any, _StubSignalRHub()),
        clock=lambda: t_now,
    )

    async def _run() -> None:
        key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
        bars_15m = _seed_closed_bars(t_now - 100 * 900, 900, 98)
        await parquet.upsert_bars(key_15m, bars_15m, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(
            key_15m,
            bars_15m[0].time,
            bars_15m[-1].time + 900,
            status="COMPLETE",
            heal_existing=True,
        )
        svc = ChartContextService(
            settings,
            parquet_store=parquet,
            sqlite_store=sqlite,
            command_service=CommandService(sqlite),
            clock=lambda: t_now,
            open_bar_provider=agg.get_open_bar,
            coordinator=coordinator,
            forming_snapshot_provider=live_feed.capture_forming_snapshot,
            forming_rev_provider=live_feed.get_forming_rev,
        )
        await svc.update_context(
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
        rule_spec = {
            "spec_version": "1.0",
            "indicator_id": "tm-sf",
            "name": "Trend Magic",
            "mode": "live_indicator",
            "confirmation_timing": "on_bar_close",
            "repaint_allowed": False,
            "detection_rule": {
                "kind": "trend_magic",
                "mtf_timeframes": ["15m"],
                "show_mtf_table": True,
            },
        }
        val = await svc.validate_indicator(tier="rule_spec", rule_spec=rule_spec)
        prev = await svc.run_indicator_preview(
            workspace_id="default",
            pane_id="pane-1",
            tier="rule_spec",
            rule_spec=rule_spec,
            spec_digest=val["spec_digest"],
        )
        await svc.apply_indicator(
            workspace_id="default",
            pane_id="pane-1",
            tier="rule_spec",
            rule_spec=rule_spec,
            spec_digest=val["spec_digest"],
            preview_token=prev["preview_token"],
        )

        # 1) Single-flight deduplication for trigger="forming" + cancel when 0 waiters.
        eval_entered = asyncio.Event()
        release_eval = asyncio.Event()
        eval_calls = 0
        orig_eval = svc._evaluate_indicator_records

        async def _gated_eval(*args: Any, **kwargs: Any) -> Any:
            nonlocal eval_calls
            eval_calls += 1
            eval_entered.set()
            await release_eval.wait()
            return await orig_eval(*args, **kwargs)

        svc._evaluate_indicator_records = _gated_eval
        t1 = asyncio.create_task(
            svc.list_indicators(workspace_id="default", pane_id="pane-1", trigger="forming")
        )
        t2 = asyncio.create_task(
            svc.list_indicators(workspace_id="default", pane_id="pane-1", trigger="forming")
        )
        await eval_entered.wait()
        release_eval.set()
        r1, r2 = await asyncio.gather(t1, t2)
        assert eval_calls == 1
        assert r1["table_snapshot_token"] == r2["table_snapshot_token"]

        # Cancelling all waiters cancels shared forming task cleanly.
        eval_entered.clear()
        release_eval.clear()
        t3 = asyncio.create_task(
            svc.list_indicators(workspace_id="default", pane_id="pane-1", trigger="forming")
        )
        await eval_entered.wait()
        t3.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t3
        await asyncio.sleep(0.01)
        assert not svc._forming_indicators_inflight

        # 2) Replay mode (F08) ignores live forming_rev ticks for both list_indicators & mtf-table.
        replay_cursor = bars_15m[-5].time
        await svc.update_context(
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
                    "replay_cursor_time": replay_cursor,
                }
            ],
        )

        async def _bump_rev_eval(*args: Any, **kwargs: Any) -> Any:
            live_feed.bump_forming_rev(cid, False)
            return await orig_eval(*args, **kwargs)

        orig_mtf_eval = svc._evaluate_mtf_tables_only

        async def _bump_rev_mtf(*args: Any, **kwargs: Any) -> Any:
            live_feed.bump_forming_rev(cid, False)
            return await orig_mtf_eval(*args, **kwargs)

        svc._evaluate_indicator_records = _bump_rev_eval
        svc._evaluate_mtf_tables_only = _bump_rev_mtf
        rep_ind = await svc.list_indicators(workspace_id="default", pane_id="pane-1")
        rep_mtf = await svc.get_mtf_table(workspace_id="default", pane_id="pane-1")
        assert rep_ind["table_snapshot_token"]["snapshot_order_id"] >= 1
        assert rep_mtf["table_snapshot_token"]["snapshot_order_id"] >= 1

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_queued_p3_read_does_not_block_p0_write_on_same_key(tmp_path: Path) -> None:
    """Contract: Queued P3 read_bars does not hold dataset lock or block P0 upsert_bars."""
    from app.storage import executor_arbiter as mod
    PriorityClass = mod.PriorityClass
    with_offload_class = mod.with_offload_class
    SharedExecutorArbiter = mod._SharedExecutorArbiter
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    arbiter = SharedExecutorArbiter(pool_size=8)
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator, arbiter=arbiter)
    sqlite.initialize()
    parquet = ParquetStore(
        tmp_path, sqlite_store=sqlite, coordinator=coordinator, arbiter=arbiter
    )
    t0 = _et_ts(2026, 11, 12, 9, 30, 0)
    cid = "CON.F.US.MES.Z26"
    key = StorageDatasetKey("topstepx", False, cid, "15m")

    async def _run() -> None:
        bar1 = OHLCVBar(t0, 5000.0, 5002.0, 4999.0, 5001.0, 10.0, True)
        bar2 = OHLCVBar(t0 + 900, 5010.0, 5012.0, 5009.0, 5011.0, 20.0, True)
        await parquet.upsert_bars(key, [bar1], root_symbol="MES", now_utc=t0 + 1800)

        # Saturate P3_max slot so subsequent P3 read_bars stays queued in arbiter.
        hold_p3 = threading.Event()
        p3_started = threading.Event()

        def _hold_p3() -> None:
            p3_started.set()
            hold_p3.wait(timeout=3.0)

        p3_cap = arbiter.slot_caps[PriorityClass.P3]
        p3_blockers = [
            asyncio.create_task(arbiter.run(_hold_p3, priority_class=PriorityClass.P3))
            for _ in range(p3_cap)
        ]
        await asyncio.to_thread(p3_started.wait, 2.0)

        with with_offload_class(PriorityClass.P3):
            queued_p3_read = asyncio.create_task(parquet.read_bars(key))
        await asyncio.sleep(0.02)
        assert not queued_p3_read.done()

        # P0 write on the SAME key MUST complete without waiting on queued P3 read!
        await asyncio.wait_for(
            parquet.upsert_bars(key, [bar2], root_symbol="MES", now_utc=t0 + 1800),
            timeout=1.5,
        )
        assert not queued_p3_read.done()

        hold_p3.set()
        await asyncio.gather(*p3_blockers)
        bars_read = await queued_p3_read
        assert [b.time for b in bars_read] == [t0, t0 + 900]

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_parquet_preserve_existing_closed_noop_does_not_bump_version(tmp_path: Path) -> None:
    """Contract: preserve_existing_closed no-op passes committed=False without bumping version."""
    from app.storage import publication as pub
    coordinator = pub._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coordinator)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path, sqlite_store=sqlite, coordinator=coordinator)
    t0 = _et_ts(2026, 11, 12, 9, 30, 0)
    cid = "CON.F.US.MES.Z26"
    key = StorageDatasetKey("topstepx", False, cid, "15m")

    async def _run() -> None:
        bar1 = OHLCVBar(t0, 5000.0, 5002.0, 4999.0, 5001.0, 10.0, True)
        await parquet.upsert_bars(key, [bar1], root_symbol="MES", now_utc=t0 + 1800)
        v1 = coordinator.get_tracker(key).version
        assert v1 == 1

        # Re-upserting identical closed timestamp with preserve_existing_closed=True is a no-op.
        noop_res = await parquet.upsert_bars(
            key,
            [OHLCVBar(t0, 4900.0, 4905.0, 4895.0, 4901.0, 99.0, True)],
            root_symbol="MES",
            now_utc=t0 + 1800,
            preserve_existing_closed=True,
        )
        assert noop_res.preserved_existing_closed_times == (t0,)
        assert coordinator.get_tracker(key).version == v1

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_market_route_executor_overload_returns_503(tmp_path: Path) -> None:
    """Contract: ExecutorOverloadError on /api/bars returns HTTP 503 via app handler."""
    from app.storage import executor_arbiter as mod
    ExecutorOverloadError = mod.ExecutorOverloadError
    t_now = _et_ts(2026, 11, 12, 10, 0, 0)
    settings = _make_settings(tmp_path)
    app = create_app(settings=settings, clock=lambda: t_now)
    cid = "CON.F.US.MES.Z26"

    with TestClient(app) as client:
        _login_client(client)
        parquet: ParquetStore = app.state.parquet_store
        sqlite: SqliteStore = app.state.sqlite_store
        key_15m = StorageDatasetKey("topstepx", False, cid, "15m")
        bars_15m = _seed_closed_bars(t_now - 10 * 900, 900, 10)
        asyncio.run(parquet.upsert_bars(key_15m, bars_15m, root_symbol="MES", now_utc=t_now))
        asyncio.run(
            sqlite.record_coverage(
                key_15m,
                bars_15m[0].time,
                bars_15m[-1].time + 900,
                status="COMPLETE",
                heal_existing=True,
            )
        )

        async def _raise_overload(*_args: Any, **_kwargs: Any) -> list[OHLCVBar]:
            raise ExecutorOverloadError("simulated P2 overload")

        parquet.read_bars = _raise_overload
        resp = client.get(
            f"/api/bars?contract_id={cid}&timeframe=15m"
            f"&start_time={bars_15m[0].time}&end_time={bars_15m[-1].time}",
            headers={"Host": "127.0.0.1:8000"},
        )
        assert resp.status_code == 503


def test_mtf_table_expected_revision_409_indicator_ids_and_spec_digests(tmp_path: Path) -> None:
    """Contract: /api/agent/indicators/mtf-table enforces expected_context_revision and filter."""
    settings = _make_settings(tmp_path)
    t_now = _et_ts(2026, 11, 12, 18, 10, 0)
    app = create_app(settings=settings, clock=lambda: t_now)
    cid = "CON.F.US.MES.Z26"

    with TestClient(app) as client:
        csrf = _login_client(client)
        headers = {
            "Host": "127.0.0.1:8000",
            "Origin": "http://127.0.0.1:8000",
            "X-CSRF-Token": csrf,
        }
        parquet: ParquetStore = app.state.parquet_store
        sqlite: SqliteStore = app.state.sqlite_store
        q_end = latest_closed_bucket_end_utc(t_now, "405m", root_symbol="MES")
        for tf, step, cnt in (
            ("15m", 900, 100),
            ("45m", 2700, 50),
            ("135m", 8100, 35),
            ("405m", 24300, 20),
        ):
            key = StorageDatasetKey("topstepx", False, cid, tf)
            bars = _seed_closed_bars(q_end - cnt * step, step, cnt)
            asyncio.run(parquet.upsert_bars(key, bars, root_symbol="MES", now_utc=t_now))
            asyncio.run(
                sqlite.record_coverage(key, 0, q_end, status="COMPLETE", heal_existing=True)
            )

        assert (
            client.put(
                "/api/agent/context",
                json={
                    "workspace_id": "default",
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": cid,
                            "timeframe": "135m",
                            "live_mode": False,
                            "playback_mode": "live",
                        }
                    ],
                },
                headers=headers,
            ).status_code
            == 200
        )

        digests: dict[str, str] = {}
        current_rev = 0
        for ind_id in ("tm-1", "tm-2"):
            rule = {
                "spec_version": "1.0",
                "indicator_id": ind_id,
                "name": f"TM {ind_id}",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "show_mtf_table": True,
                    "mtf_timeframes": ["405m", "135m", "45m", "15m"],
                },
            }
            val = client.post(
                "/api/agent/indicators/validate",
                json={"tier": "rule_spec", "rule_spec": rule},
                headers=headers,
            )
            assert val.status_code == 200
            digests[ind_id] = val.json()["spec_digest"]
            prev = client.post(
                "/api/agent/indicators/preview",
                json={
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": rule,
                    "spec_digest": digests[ind_id],
                },
                headers=headers,
            )
            assert prev.status_code == 200
            applied = client.post(
                "/api/agent/indicators/apply",
                json={
                    "workspace_id": "default",
                    "pane_id": "pane-1",
                    "tier": "rule_spec",
                    "rule_spec": rule,
                    "spec_digest": digests[ind_id],
                    "preview_token": prev.json()["preview_token"],
                },
                headers=headers,
            )
            assert applied.status_code == 200
            current_rev = applied.json()["context_revision"]

        mismatch = client.get(
            "/api/agent/indicators/mtf-table",
            params={
                "workspace_id": "default",
                "pane_id": "pane-1",
                "expected_context_revision": current_rev + 1,
            },
            headers={"Host": "127.0.0.1:8000"},
        )
        assert mismatch.status_code == 409

        ok = client.get(
            "/api/agent/indicators/mtf-table",
            params=[
                ("workspace_id", "default"),
                ("pane_id", "pane-1"),
                ("expected_context_revision", str(current_rev)),
                ("indicator_ids", "tm-2"),
            ],
            headers={"Host": "127.0.0.1:8000"},
        )
        assert ok.status_code == 200
        body = ok.json()
        assert body["spec_digests_by_indicator_id"] == {"tm-2": digests["tm-2"]}
        assert list(body["tables_by_indicator_id"].keys()) == ["tm-2"]


def test_queued_p3_quarantine_does_not_block_p0_parquet_write_same_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contract: Queued P3 quarantine/coverage writes never block P0 Parquet writes on same key."""
    import concurrent.futures

    from app.storage import executor_arbiter as arb_mod
    from app.storage import publication as pub_mod

    coord = pub_mod._StoragePublicationCoordinator()
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=8)
    arbiter = arb_mod._SharedExecutorArbiter(pool_size=8, executor=pool)
    sqlite = SqliteStore(tmp_path / "app.db", coordinator=coord, arbiter=arbiter)
    parquet = ParquetStore(
        tmp_path / "parquet",
        sqlite_store=sqlite,
        coordinator=coord,
        arbiter=arbiter,
    )
    sqlite.initialize()
    key = StorageDatasetKey("topstepx", False, "CON.F.US.MES.Z26", "1m")
    t0 = _et_ts(2026, 11, 12, 10, 0, 0)

    async def _run() -> None:
        release_p3 = threading.Event()
        p3_entered = threading.Event()

        def _hold_p3() -> None:
            p3_entered.set()
            release_p3.wait(timeout=5.0)

        p3_blocker = asyncio.create_task(
            arbiter.run(_hold_p3, priority_class=arb_mod.PriorityClass.P3)
        )
        await asyncio.to_thread(p3_entered.wait, 2.0)

        async def _queued_p3_quarantine() -> int:
            with arb_mod.with_offload_class(arb_mod.PriorityClass.P3):
                return await sqlite.commit_quarantine_rule_a(
                    key,
                    t0,
                    t0 + 60,
                    quarantined_count=1,
                )

        queued_quarantine = asyncio.create_task(_queued_p3_quarantine())
        await asyncio.sleep(0.05)

        p0_res = await asyncio.wait_for(
            parquet.upsert_bars(
                key,
                [OHLCVBar(t0 + 60, 5000.0, 5001.0, 4999.0, 5000.5, 5.0, True)],
                root_symbol="MES",
                now_utc=t0 + 120,
            ),
            timeout=2.0,
        )
        assert p0_res.written_rows == 1
        release_p3.set()
        await p3_blocker
        fence_seq = await queued_quarantine
        assert fence_seq >= 1

        q_lock = coord.get_quality_thread_lock(key)
        contended_in_other_thread = False
        orig_clear_body = sqlite._clear_provider_gap_intervals_sync_body

        def _spy_clear_body(*args: Any, **kwargs: Any) -> int:
            nonlocal contended_in_other_thread
            acquired: list[bool] = []

            def _probe() -> None:
                got = q_lock.acquire(blocking=False)
                acquired.append(got)
                if got:
                    q_lock.release()

            t = threading.Thread(target=_probe)
            t.start()
            t.join(timeout=2.0)
            contended_in_other_thread = acquired == [False]
            return orig_clear_body(*args, **kwargs)

        monkeypatch.setattr(sqlite, "_clear_provider_gap_intervals_sync_body", _spy_clear_body)
        await sqlite.record_coverage(
            key, t0 + 120, t0 + 180, status="PROVIDER_GAP", provider_gap=True
        )
        cleared = await sqlite.clear_provider_gap_intervals(key, [(t0 + 120, t0 + 180)])
        assert cleared == 1
        assert contended_in_other_thread is True

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()
        pool.shutdown(wait=True)


def test_superseded_quarantine_parquet_write_aborted_under_fence_guard(tmp_path: Path) -> None:
    """Contract: Delayed quarantine parquet_write superseded by newer repair aborts via guard."""
    from app.storage import publication as pub_mod

    coord = pub_mod._StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "app.db", coordinator=coord)
    parquet = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite, coordinator=coord)
    sqlite.initialize()
    key = StorageDatasetKey("topstepx", False, "CON.F.US.MES.Z26", "1m")
    t0 = _et_ts(2026, 11, 12, 10, 0, 0)

    async def _run() -> None:
        entered_pw = asyncio.Event()
        release_pw = asyncio.Event()

        async def _stale_quarantine_pw() -> None:
            entered_pw.set()
            await release_pw.wait()
            await parquet.upsert_bars(
                key,
                [OHLCVBar(t0, 4444.0, 4445.0, 4443.0, 4444.0, 1.0, True)],
                root_symbol="MES",
                now_utc=t0 + 120,
            )

        q_task = asyncio.create_task(
            sqlite.commit_quarantine_rule_a(
                key,
                t0,
                t0 + 60,
                quarantined_count=1,
                parquet_write=_stale_quarantine_pw,
            )
        )
        await asyncio.wait_for(entered_pw.wait(), timeout=2.0)

        repair_seq = await sqlite.begin_paired_repair(key, t0, t0 + 60)
        ok = await sqlite.commit_paired_repair(
            key,
            t0,
            t0 + 60,
            fence_seq=repair_seq,
            parquet_write=lambda: parquet.upsert_bars(
                key,
                [OHLCVBar(t0, 5123.0, 5124.0, 5122.0, 5123.0, 10.0, True)],
                root_symbol="MES",
                now_utc=t0 + 120,
                _quality_lock_held=True,
            ),
        )
        assert ok is True

        release_pw.set()
        await q_task

        bars = await parquet.read_bars(key)
        assert len(bars) == 1
        assert bars[0].close == 5123.0

    try:
        asyncio.run(_run())
    finally:
        sqlite.close()


def test_lane2_single_flight_cancelled_entry_not_joined_by_new_waiter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contract: Cancelling last Lane 2 waiter marks entry cancelled so new callers do not join."""
    settings = _make_settings(tmp_path)
    t_now = _et_ts(2026, 11, 12, 18, 10, 0)
    app = create_app(settings=settings, clock=lambda: t_now)
    cid = "CON.F.US.MES.Z26"

    with TestClient(app) as client:
        csrf = _login_client(client)
        headers = {
            "Host": "127.0.0.1:8000",
            "Origin": "http://127.0.0.1:8000",
            "X-CSRF-Token": csrf,
        }
        parquet: ParquetStore = app.state.parquet_store
        sqlite: SqliteStore = app.state.sqlite_store
        svc: ChartContextService = app.state.chart_context_service
        q_end = latest_closed_bucket_end_utc(t_now, "405m", root_symbol="MES")
        for tf, step, cnt in (
            ("15m", 900, 100),
            ("45m", 2700, 50),
            ("135m", 8100, 35),
            ("405m", 24300, 20),
        ):
            key = StorageDatasetKey("topstepx", False, cid, tf)
            bars = _seed_closed_bars(q_end - cnt * step, step, cnt)
            asyncio.run(parquet.upsert_bars(key, bars, root_symbol="MES", now_utc=t_now))
            asyncio.run(
                sqlite.record_coverage(key, 0, q_end, status="COMPLETE", heal_existing=True)
            )
        assert (
            client.put(
                "/api/agent/context",
                json={
                    "workspace_id": "default",
                    "active_pane_id": "pane-1",
                    "panes": [
                        {
                            "pane_id": "pane-1",
                            "root_symbol": "MES",
                            "contract_id": cid,
                            "timeframe": "135m",
                            "live_mode": False,
                            "playback_mode": "live",
                        }
                    ],
                },
                headers=headers,
            ).status_code
            == 200
        )

        async def _run() -> None:
            entered_first = asyncio.Event()
            release_first = asyncio.Event()
            orig_compute = svc._compute_mtf_table_snapshot
            calls = 0

            async def _gated_compute(**kwargs: Any) -> dict[str, Any]:
                nonlocal calls
                calls += 1
                if calls == 1:
                    entered_first.set()
                    await release_first.wait()
                return await orig_compute(**kwargs)

            monkeypatch.setattr(svc, "_compute_mtf_table_snapshot", _gated_compute)
            t1 = asyncio.create_task(svc.get_mtf_table(workspace_id="default", pane_id="pane-1"))
            await asyncio.wait_for(entered_first.wait(), timeout=2.0)
            t1.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t1

            res2 = await svc.get_mtf_table(workspace_id="default", pane_id="pane-1")
            assert res2["pane_id"] == "pane-1"
            assert calls == 2

        asyncio.run(_run())
