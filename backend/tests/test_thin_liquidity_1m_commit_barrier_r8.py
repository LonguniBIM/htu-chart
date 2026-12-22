"""R8 continuous lock-held commit barrier tests for SqliteStore.upsert_watermark (TP-20261222-01).

Covers H1 (overflow-first), H2 (commit-first with explicit lock-acquisition probe without
sleep heuristics), H3 (early-release negative control), H4 (no-guard negative control),
H5 (actual after-execute SQL rollback inside open transaction), real scoped/global overflow
routing, and unguarded upsert_watermark backward compatibility.
"""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest

from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import PaginatedBarsResult

CID_BP6 = "CON.F.US.BP6.H27"


class _ConnectedStubHub:
    def __init__(self, contracts: list[str]) -> None:
        self._connected = True
        self.live_mode = False
        self.contracts = list(contracts)
        self.hub_paused = False
        self.pause_reason: str | None = None
        self.transport_unverified = False
        self.last_disconnect_code: str | None = None
        self.cooldown_remaining_sec = 0.0
        self.last_event_monotonic: float | None = None
        self.connected_token_digest: str | None = None
        self.has_pending_subscriptions = False
        self.pending: set[str] = set()
        self._on_event: Any = None

    @property
    def is_connected(self) -> bool:
        return self._connected

    def start(self) -> None:
        self._connected = True

    async def stop(self) -> None:
        self._connected = False

    async def update_contracts(self, contracts: list[str], *, live_mode: bool) -> None:
        self.contracts = list(contracts)
        self.live_mode = live_mode

    def has_pending_subscription(self, cid: str) -> bool:
        return cid in self.pending

    async def trigger_reconnect(self) -> None:
        return None


class _FakeRestClient:
    def __init__(self, base_ts: int) -> None:
        self.base_ts = base_ts
        self.omit_ts: set[int] = set()

    async def retrieve_bars_paginated(
        self,
        *,
        contract_id: str,
        timeframe: str,
        start_ts: int,
        end_ts: int,
        live_mode: bool = False,
        include_partial_bar: bool = False,
        root_symbol: str | None = None,
        **_kwargs: Any,
    ) -> PaginatedBarsResult:
        step = 60 if timeframe == "1m" else 300
        raw: list[dict[str, Any]] = []
        t = (start_ts // step) * step
        if t < start_ts:
            t += step
        while t < end_ts:
            if t not in self.omit_ts:
                px = 1.25
                raw.append(
                    {
                        "t": datetime.fromtimestamp(t, tz=UTC).isoformat().replace("+00:00", "Z"),
                        "o": px,
                        "h": round(px + 0.0002, 5),
                        "l": round(px - 0.0002, 5),
                        "c": px,
                        "v": 10,
                    }
                )
            t += step
        return PaginatedBarsResult(
            raw_bars=raw,
            pages_fetched=1,
            truncated=False,
            provider_gap=False,
            earliest_bar_time=(start_ts if raw else None),
            latest_bar_time=(end_ts - step if raw else None),
        )


class _ConnProxy:
    """Test-side proxy around sqlite3.Connection — zero production test hooks."""

    def __init__(
        self,
        real_conn: sqlite3.Connection,
        *,
        on_wm_execute: Any = None,
        on_wm_commit: Any = None,
    ) -> None:
        self._real = real_conn
        self._on_wm_execute = on_wm_execute
        self._on_wm_commit = on_wm_commit
        self._saw_wm_upsert = False

    def execute(self, sql: str, parameters: Any = ()) -> sqlite3.Cursor:
        if "INSERT INTO feed_watermarks" in sql:
            self._saw_wm_upsert = True
            if self._on_wm_execute is not None:
                self._on_wm_execute(sql, parameters)
        return self._real.execute(sql, parameters)

    def commit(self) -> None:
        if self._saw_wm_upsert and self._on_wm_commit is not None:
            self._on_wm_commit(self._real)
        self._real.commit()

    def rollback(self) -> None:
        self._real.rollback()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-r8-barrier"})
    )


async def _wait_contract_recovery(svc: LiveFeedService, cid: str) -> None:
    c_state = svc._contracts[cid]
    if c_state.recovery_task is not None:
        await c_state.recovery_task


@pytest.mark.asyncio
async def test_r8_commit_barrier_orderings_controls_rollback_and_compat(tmp_path: Path) -> None:
    """Contract: SqliteStore.upsert_watermark accepts optional commit_guard_cm holding
    c_state.interior_lineage_lock continuously inside self._lock across check, SQL execute,
    and commit/rollback. H1 aborts pre-lock overflow (wm=06:09); H2 blocks competing overflow
    on interior_lineage_lock until commit finishes (wm=06:12) with zero sleep heuristics;
    H3/H4 negative controls detect early-release / unguarded interleavings; H5 rolls back
    an actually-executed SQLite watermark write inside the open transaction and releases
    the lock cleanly; real scoped/global overflow routing and unguarded callers remain intact.

    Defect caught: Check-to-commit interleaving allowing stale Tier 2 watermark advances
    after concurrent overflow, leaked lock on SQL failure, or broken unguarded callers.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")
    key_5m = StorageDatasetKey("topstepx", False, CID_BP6, "5m")

    # 1. Backward compatibility: unguarded upsert_watermark returns FeedWatermark
    sq_compat = SqliteStore(tmp_path / "compat.db")
    sq_compat.initialize()
    try:
        wm_c = await sq_compat.upsert_watermark(key_1m, t0 + 9 * 60, force=True)
        assert wm_c is not None
        assert wm_c.last_closed_bar_time == t0 + 9 * 60
    finally:
        sq_compat.close()

    # 2. H1 (overflow-first) via real scoped _record_contract_recovery_overflow
    async def _run_h1(use_global_overflow: bool) -> None:
        sub = tmp_path / ("h1_global" if use_global_overflow else "h1_scoped")
        wall = [t0 + 13 * 60 + 5]
        mono = [100.0]
        settings = Settings(
            data_dir=sub / "data", signalr_enabled=True, per_contract_recovery_enabled=True
        )
        sqlite = SqliteStore(sub / "meta.db")
        sqlite.initialize()
        coord = _StoragePublicationCoordinator()
        parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
        hub = _ConnectedStubHub([CID_BP6])
        rest = _FakeRestClient(t0)
        rest.omit_ts = {t0 + 10 * 60}
        await sqlite.upsert_watermark(key_1m, t0 + 9 * 60, force=True)
        await sqlite.upsert_watermark(key_5m, t0 + 5 * 60, force=True)
        try:
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
                auth = TopstepAuthService(settings, client)
                await auth.login("alice", "key-h1")
                svc = LiveFeedService(
                    settings,
                    auth,
                    cast(Any, rest),
                    parquet,
                    sqlite,
                    broadcaster=WsBroadcaster(),
                    signalr_hub=cast(Any, hub),
                    coordinator=coord,
                    recovery_timeframes=("1m", "5m"),
                    scanner_enabled=False,
                    clock=lambda: wall[0],
                    monotonic_clock=lambda: mono[0],
                    degraded_retry_interval_sec=15.0,
                )
                await svc.set_active_contracts([(CID_BP6, "6B")], live_mode=False)
                c = svc._contracts[CID_BP6]
                htf_nb: list[tuple[tuple[int, int], ...]] = []
                orig_htf = svc._recover_higher_timeframes_from_1m

                async def _spy_htf(*a: Any, **kw: Any) -> Any:
                    htf_nb.append(tuple(kw.get("non_blocking_1m_gap_spans", ())))
                    return await orig_htf(*a, **kw)

                cast(Any, svc)._recover_higher_timeframes_from_1m = _spy_htf

                svc._launch_contract_recovery(c, reason="h1_p1")
                await _wait_contract_recovery(svc, CID_BP6)

                paused = threading.Event()
                resume = threading.Event()
                armed = [True]
                orig_sync = sqlite._upsert_watermark_sync

                def _pre_lock_wrap(k: StorageDatasetKey, ts: int, **kw: Any) -> Any:
                    if armed[0] and k.timeframe == "1m" and ts == t0 + 12 * 60:
                        armed[0] = False
                        paused.set()
                        resume.wait(timeout=5.0)
                    return orig_sync(k, ts, **kw)

                cast(Any, sqlite)._upsert_watermark_sync = _pre_lock_wrap

                mono[0] = 115.0
                await svc.run_watchdog_tick()
                loop = asyncio.get_running_loop()
                assert await loop.run_in_executor(None, paused.wait, 5.0)
                if use_global_overflow:
                    svc._record_recovery_overflow(c, eff_now=wall[0])
                else:
                    svc._record_contract_recovery_overflow(c, eff_now=wall[0])
                resume.set()
                await _wait_contract_recovery(svc, CID_BP6)
                cast(Any, sqlite)._upsert_watermark_sync = orig_sync

                wm_p2 = await sqlite.get_watermark(key_1m)
                assert wm_p2 is not None and wm_p2.last_closed_bar_time == t0 + 9 * 60
                assert c.state == "DEGRADED"
                assert len(c.recent_interior_omission_confirmed) == 0
                assert len(htf_nb[-1]) == 0
                assert c.interior_lineage_lock.acquire(blocking=False)
                c.interior_lineage_lock.release()
                await svc.stop()
        finally:
            sqlite.close()

    await _run_h1(use_global_overflow=False)
    await _run_h1(use_global_overflow=True)

    # 3. H2 (commit-first blocks competing overflow on interior_lineage_lock; NO sleep heuristic)
    sub_h2 = tmp_path / "h2_commit_first"
    wall2 = [t0 + 13 * 60 + 5]
    mono2 = [100.0]
    settings2 = Settings(
        data_dir=sub_h2 / "data", signalr_enabled=True, per_contract_recovery_enabled=True
    )
    sqlite2 = SqliteStore(sub_h2 / "meta.db")
    sqlite2.initialize()
    coord2 = _StoragePublicationCoordinator()
    parquet2 = ParquetStore(settings2.data_dir, sqlite_store=sqlite2, coordinator=coord2)
    hub2 = _ConnectedStubHub([CID_BP6])
    rest2 = _FakeRestClient(t0)
    rest2.omit_ts = {t0 + 10 * 60}
    await sqlite2.upsert_watermark(key_1m, t0 + 9 * 60, force=True)
    await sqlite2.upsert_watermark(key_5m, t0 + 5 * 60, force=True)
    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings2, client)
            await auth.login("alice", "key-h2")
            svc = LiveFeedService(
                settings2,
                auth,
                cast(Any, rest2),
                parquet2,
                sqlite2,
                broadcaster=WsBroadcaster(),
                signalr_hub=cast(Any, hub2),
                coordinator=coord2,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: wall2[0],
                monotonic_clock=lambda: mono2[0],
                degraded_retry_interval_sec=15.0,
            )
            await svc.set_active_contracts([(CID_BP6, "6B")], live_mode=False)
            c = svc._contracts[CID_BP6]
            htf_nb2: list[tuple[tuple[int, int], ...]] = []
            orig_htf2 = svc._recover_higher_timeframes_from_1m

            async def _spy_htf2(*a: Any, **kw: Any) -> Any:
                htf_nb2.append(tuple(kw.get("non_blocking_1m_gap_spans", ())))
                return await orig_htf2(*a, **kw)

            cast(Any, svc)._recover_higher_timeframes_from_1m = _spy_htf2

            svc._launch_contract_recovery(c, reason="h2_p1")
            await _wait_contract_recovery(svc, CID_BP6)

            paused = threading.Event()
            resume = threading.Event()
            armed = [True]
            orig_ensure_conn = sqlite2._ensure_conn_locked

            def _on_wm_exec(_sql: str, params: Any) -> None:
                if armed[0] and params[3] == "1m" and params[4] == t0 + 12 * 60:
                    armed[0] = False
                    paused.set()
                    resume.wait(timeout=5.0)

            cast(Any, sqlite2)._ensure_conn_locked = lambda: _ConnProxy(
                orig_ensure_conn(), on_wm_execute=_on_wm_exec
            )

            mono2[0] = 115.0
            await svc.run_watchdog_tick()
            loop = asyncio.get_running_loop()
            assert await loop.run_in_executor(None, paused.wait, 5.0)

            # Explicit lock-acquisition probe (zero sleep heuristics!)
            assert c.interior_lineage_lock.acquire(blocking=False) is False

            ovf_attempting = threading.Event()
            ovf_done = threading.Event()

            def _ovf_worker() -> None:
                ovf_attempting.set()
                svc._record_contract_recovery_overflow(c, eff_now=wall2[0])
                ovf_done.set()

            ovf_thread = threading.Thread(target=_ovf_worker, daemon=True)
            ovf_thread.start()
            assert await loop.run_in_executor(None, ovf_attempting.wait, 5.0)
            # Lock is STILL held continuously across check -> execute -> commit
            assert c.interior_lineage_lock.acquire(blocking=False) is False
            assert ovf_done.is_set() is False

            resume.set()
            await loop.run_in_executor(None, ovf_thread.join, 5.0)
            assert ovf_done.is_set() is True
            await _wait_contract_recovery(svc, CID_BP6)
            cast(Any, sqlite2)._ensure_conn_locked = orig_ensure_conn

            wm_p2 = await sqlite2.get_watermark(key_1m)
            assert wm_p2 is not None and wm_p2.last_closed_bar_time == t0 + 12 * 60
            assert c.state == "DEGRADED"
            assert len(c.recent_interior_omission_confirmed) == 0
            assert len(htf_nb2[-1]) == 0
            assert c.interior_lineage_lock.acquire(blocking=False)
            c.interior_lineage_lock.release()

            # 2 clean passes re-confirm Tier 2; real _record_contract_recovery_overflow also
            # recorded R6-4 affected_intervals["5m"] on [06:10, 06:15), so contract stays
            # DEGRADED until 06:10 heals (or ages past 900s into Tier 1).
            mono2[0] = 130.0
            await svc.run_watchdog_tick()
            await _wait_contract_recovery(svc, CID_BP6)
            assert c.state == "DEGRADED"
            assert len(c.recent_interior_omission_confirmed) == 0
            mono2[0] = 145.0
            await svc.run_watchdog_tick()
            await _wait_contract_recovery(svc, CID_BP6)
            assert (t0 + 10 * 60, t0 + 11 * 60) in c.recent_interior_omission_confirmed
            assert c.state == "DEGRADED"  # R6-4 affected_intervals["5m"] still recent
            wall2[0] = t0 + 31 * 60 + 5  # past 900s -> Tier 1 + R6-4 release to LIVE
            mono2[0] = 160.0
            await svc.run_watchdog_tick()
            await _wait_contract_recovery(svc, CID_BP6)
            assert c.state == "LIVE"
            await svc.stop()
    finally:
        sqlite2.close()

    # 4. H3 negative control (early-release callback allows lock acquisition before SQL!)
    # & H4 negative control (no guard commits 06:12 even after overflow!)
    sq_ctrl = SqliteStore(tmp_path / "h3_h4_ctrl.db")
    sq_ctrl.initialize()
    try:
        lock = threading.Lock()
        overflow_epoch = [0]

        @contextlib.contextmanager
        def _early_release_cm() -> Iterator[bool]:
            with lock:
                ok = overflow_epoch[0] == 0
            yield ok

        exec_saw_lock_free: list[bool] = []
        orig_ec = sq_ctrl._ensure_conn_locked
        cast(Any, sq_ctrl)._ensure_conn_locked = lambda: _ConnProxy(
            orig_ec(),
            on_wm_execute=lambda _sql, _p: exec_saw_lock_free.append(lock.acquire(blocking=False)),
        )
        res_h3 = await sq_ctrl.upsert_watermark(
            key_1m, t0 + 12 * 60, commit_guard_cm=_early_release_cm
        )
        assert exec_saw_lock_free == [True]
        lock.release()
        assert res_h3 is not None and res_h3.last_closed_bar_time == t0 + 12 * 60

        # H4: no guard commits 06:12 even after overflow_epoch bumped
        overflow_epoch[0] = 1
        cast(Any, sq_ctrl)._ensure_conn_locked = orig_ec
        res_h4 = await sq_ctrl.upsert_watermark(key_1m, t0 + 13 * 60, commit_guard_cm=None)
        assert res_h4 is not None and res_h4.last_closed_bar_time == t0 + 13 * 60
    finally:
        sq_ctrl.close()

    # 5. H5: Actual after-execute SQL exception rollback inside open transaction!
    sub_h5 = tmp_path / "h5_rollback"
    wall5 = [t0 + 13 * 60 + 5]
    mono5 = [100.0]
    settings5 = Settings(
        data_dir=sub_h5 / "data", signalr_enabled=True, per_contract_recovery_enabled=True
    )
    sqlite5 = SqliteStore(sub_h5 / "meta.db")
    sqlite5.initialize()
    coord5 = _StoragePublicationCoordinator()
    parquet5 = ParquetStore(settings5.data_dir, sqlite_store=sqlite5, coordinator=coord5)
    hub5 = _ConnectedStubHub([CID_BP6])
    rest5 = _FakeRestClient(t0)
    rest5.omit_ts = {t0 + 10 * 60}
    await sqlite5.upsert_watermark(key_1m, t0 + 9 * 60, force=True)
    await sqlite5.upsert_watermark(key_5m, t0 + 5 * 60, force=True)
    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings5, client)
            await auth.login("alice", "key-h5")
            svc = LiveFeedService(
                settings5,
                auth,
                cast(Any, rest5),
                parquet5,
                sqlite5,
                broadcaster=WsBroadcaster(),
                signalr_hub=cast(Any, hub5),
                coordinator=coord5,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: wall5[0],
                monotonic_clock=lambda: mono5[0],
                degraded_retry_interval_sec=15.0,
            )
            await svc.set_active_contracts([(CID_BP6, "6B")], live_mode=False)
            c = svc._contracts[CID_BP6]

            svc._launch_contract_recovery(c, reason="h5_p1")
            await _wait_contract_recovery(svc, CID_BP6)

            uncommitted_seen: list[int] = []
            fail_once = [True]
            orig_ec5 = sqlite5._ensure_conn_locked

            def _fail_after_execute(real_conn: sqlite3.Connection) -> None:
                if fail_once[0]:
                    fail_once[0] = False
                    # Row is already written inside the open transaction before commit fails!
                    row = real_conn.execute(
                        "SELECT last_closed_bar_time FROM feed_watermarks "
                        "WHERE contract_id = ? AND timeframe = '1m'",
                        (CID_BP6,),
                    ).fetchone()
                    if row is not None:
                        uncommitted_seen.append(int(row[0]))
                    raise sqlite3.OperationalError("injected after-execute commit failure")

            cast(Any, sqlite5)._ensure_conn_locked = lambda: _ConnProxy(
                orig_ec5(), on_wm_commit=_fail_after_execute
            )

            mono5[0] = 115.0
            await svc.run_watchdog_tick()
            await _wait_contract_recovery(svc, CID_BP6)
            cast(Any, sqlite5)._ensure_conn_locked = orig_ec5

            assert uncommitted_seen == [t0 + 12 * 60]
            wm_after_rb = await sqlite5.get_watermark(key_1m)
            assert wm_after_rb is not None and wm_after_rb.last_closed_bar_time == t0 + 9 * 60
            assert len(c.recent_interior_omission_confirmed) == 0
            assert c.state == "DEGRADED"
            assert c.interior_lineage_lock.acquire(blocking=False)
            c.interior_lineage_lock.release()
            await svc.stop()
    finally:
        sqlite5.close()
