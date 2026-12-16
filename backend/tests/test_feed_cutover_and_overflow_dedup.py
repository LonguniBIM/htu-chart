"""Regression tests for DR-001 collective cutover/handoff and DR-002 overflow dedup/journal v2."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.agent.context_service import ChartContextService, DataQualityError
from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.engine.session_calendar import (
    bucket_bounds,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
    timeframe_seconds,
)
from app.services.command_service import CommandService
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.signalr_hub import SignalRTickEvent

_NY_TZ = ZoneInfo("America/New_York")
CID_MES = "CON.F.US.MES.H27"
CID_MNQ = "CON.F.US.MNQ.H27"
CID_MYM = "CON.F.US.MYM.H27"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


class _StubHub:
    def __init__(self, contracts: list[str], *, live_mode: bool = False) -> None:
        self._connected = True
        self.live_mode = live_mode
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


class _CleanRestStub:
    async def retrieve_bars_paginated(self, **kw: Any) -> Any:
        tf = str(kw["timeframe"])
        s_ts = int(kw["start_ts"])
        e_ts = int(kw["end_ts"])
        root = kw.get("root_symbol") or "MES"
        step = timeframe_seconds(tf)
        cursor = first_bucket_open_at_or_after(s_ts, tf)
        bars: list[dict[str, Any]] = []
        while cursor + step <= e_ts:
            b_start, b_end = bucket_bounds(cursor, tf, root_symbol=root)
            if b_end <= e_ts and has_open_session_in_range(b_start, b_end, root_symbol=root):
                bars.append(
                    {
                        "t": b_start,
                        "o": 6000.0,
                        "h": 6002.0,
                        "l": 5999.0,
                        "c": 6001.0,
                        "v": 10.0,
                    }
                )
            cursor = b_end if b_end > cursor else cursor + step
        return type(
            "_RestPage",
            (),
            {"raw_bars": bars, "truncated": False, "provider_gap": False},
        )()


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-dr001-002"})
    )


@pytest.mark.asyncio
async def test_dr001_collective_cutover_bounded_budget_and_readiness_timeout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Global recovery keeps all contracts in RECOVERY_OWNED until collective
    zero-await publish, bounds drain with soft budget (2.0s / 3 passes), and handles
    readiness TimeoutError cleanly without dropping ticks or hanging.

    Defect caught: Unbounded drain loop / premature LIVE cutover / unhandled readiness
    timeout dropping queued ticks on abnormal exit.
    """
    t_now = _et_ts(2026, 12, 14, 18, 10, 30)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _StubHub([CID_MES, CID_MNQ], live_mode=False)
    mono_val = [100.0]

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr001-budget")
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
                monotonic_clock=lambda: mono_val[0],
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)

            # Part A: Soft scheduling budget stops infinite tick stream cleanly and
            # transfers remaining ticks to contract-scoped queue in FIFO order.
            ticks_a = [
                SignalRTickEvent(CID_MES, False, t_now + i, 6000.0 + i, 1.0, "GatewayTrade", 100.0)
                for i in range(4)
            ]

            orig_recover_single = svc._recover_single_timeframe_rest

            async def _enqueue_during_recovery(**kw: Any) -> Any:
                res = await orig_recover_single(**kw)
                if kw.get("cid") == CID_MNQ:
                    for tick in ticks_a:
                        svc._recovery_queue.put_nowait(tick)
                return res

            orig_process = svc._process_live_tick
            processed_order: list[int] = []

            async def _spy_process(evt: SignalRTickEvent, **kw: Any) -> None:
                processed_order.append(int(evt.timestamp_utc_sec))
                # Advance monotonic clock past the 2.0s soft drain deadline after 1st tick
                mono_val[0] += 2.5
                await orig_process(evt, **kw)

            monkeypatch.setattr(svc, "_recover_single_timeframe_rest", _enqueue_during_recovery)
            monkeypatch.setattr(svc, "_process_live_tick", _spy_process)
            await svc.trigger_recovery(now_utc=t_now)

            assert len(processed_order) == 1
            c_mes = svc._contracts[CID_MES]
            c_mnq = svc._contracts[CID_MNQ]
            assert c_mes.state == "DEGRADED"
            assert c_mes.write_owner_mode == "RECOVERY_OWNED"
            assert c_mnq.state == "DEGRADED"
            assert c_mnq.write_owner_mode == "RECOVERY_OWNED"
            assert svc._global_recovery_active is False
            assert c_mes.recovery_queue is not None
            queued_ts: list[int] = []
            while not c_mes.recovery_queue.empty():
                queued_ts.append(int(c_mes.recovery_queue.get_nowait().timestamp_utc_sec))
            assert queued_ts == [t_now + 1, t_now + 2, t_now + 3]

            # Part B: Readiness timeout on MNQ does not flip MES LIVE or drop ticks.
            monkeypatch.setattr(svc, "_process_live_tick", orig_process)
            mono_val[0] = 200.0
            late_tick = SignalRTickEvent(
                CID_MES, False, t_now + 10, 6010.0, 1.0, "GatewayTrade", 200.0
            )
            b_hanging = asyncio.Event()

            async def _readiness_check(c_state: Any, *, eff_now: int | None = None) -> bool:
                if c_state.contract_id == CID_MNQ:
                    # Enqueue a tick for MES while MNQ hangs, then wait past timeout.
                    svc.handle_hub_event(late_tick)
                    await asyncio.sleep(6.0)
                    b_hanging.set()
                return True

            monkeypatch.setattr(svc, "_can_release_contract_to_live", _readiness_check)
            await asyncio.wait_for(svc.trigger_recovery(now_utc=t_now), timeout=7.0)

            assert not b_hanging.is_set()
            assert c_mnq.state == "DEGRADED"
            assert c_mnq.write_owner_mode == "RECOVERY_OWNED"
            assert c_mes.state == "DEGRADED"
            assert c_mes.write_owner_mode == "RECOVERY_OWNED"
            assert svc._global_recovery_active is False
            assert c_mes.recovery_queue is not None
            rem_ticks = []
            while not c_mes.recovery_queue.empty():
                rem_ticks.append(c_mes.recovery_queue.get_nowait())
            assert [t.timestamp_utc_sec for t in rem_ticks] == [t_now + 10]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr001_defer_draining_ticks_routes_through_unified_handoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: _defer_draining_ticks routes detached ticks for DRAINING_OLD contracts
    through _transfer_global_tick_to_contract_queue (checking qsize+pending>=maxsize,
    moving _replayed_tick_tfs -> t_state.replayed_tick_tfs, cleaning rejected/untracked
    masks, preserving DRAINING_OLD and DISCONNECTED).

    Defect caught: _defer_draining_ticks bypassing _transfer_global_tick_to_contract_queue,
    dropping _replayed_tick_tfs masks or exceeding scoped queue capacity.
    """
    t_now = _et_ts(2026, 12, 14, 18, 10, 30)
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=2,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _StubHub([CID_MES, CID_MNQ], live_mode=False)
    hub.pending.add(CID_MNQ)

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr001-defer")
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
                persist_drain_timeout_sec=0.02,
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            c_mes = svc._contracts[CID_MES]
            c_mnq = svc._contracts[CID_MNQ]

            # Hold a prior writer on MES so drain times out -> DRAINING_OLD.
            svc._register_active_writer(c_mes, (0, 0), "stale-writer-1")

            tick_1 = SignalRTickEvent(
                CID_MES, False, t_now + 1, 6001.0, 1.0, "GatewayTrade", 10.0
            )
            tick_2 = SignalRTickEvent(
                CID_MES, False, t_now + 2, 6002.0, 1.0, "GatewayTrade", 11.0
            )
            tick_3 = SignalRTickEvent(
                CID_MES, False, t_now + 3, 6003.0, 1.0, "GatewayTrade", 12.0
            )
            tick_untracked = SignalRTickEvent(
                "CON.F.US.MGC.G27", False, t_now + 4, 2500.0, 1.0, "GatewayTrade", 13.0
            )
            # Pre-seed pending_by_contract and _replayed_tick_tfs as if global recovery
            # had already replayed "1m" on tick_1 before MES became DRAINING_OLD.
            svc._pending_by_contract[CID_MES] = [tick_1, tick_2, tick_3]
            svc._pending_by_contract["CON.F.US.MGC.G27"] = [tick_untracked]
            svc._replayed_tick_tfs[id(tick_1)] = {"1m"}
            svc._replayed_tick_tfs[id(tick_3)] = {"1m"}
            svc._replayed_tick_tfs[id(tick_untracked)] = {"1m"}
            # Keep pending_by_contract intact across _reset_recovery_queue if triggered.
            svc._bump_generation_and_cancel_live_tasks()
            svc._transition_all_contracts("RECOVERING")
            svc._pending_by_contract[CID_MES] = [tick_1, tick_2, tick_3]
            svc._pending_by_contract["CON.F.US.MGC.G27"] = [tick_untracked]
            svc._replayed_tick_tfs[id(tick_1)] = {"1m"}
            svc._replayed_tick_tfs[id(tick_3)] = {"1m"}
            svc._replayed_tick_tfs[id(tick_untracked)] = {"1m"}

            await svc._run_recovery(now_utc=t_now)

            # MES stays DRAINING_OLD; MNQ stays DISCONNECTED (pending subscription).
            assert c_mes.state == "DEGRADED"
            assert c_mes.write_owner_mode == "DRAINING_OLD"
            assert c_mnq.state == "DISCONNECTED"
            assert c_mnq.write_owner_mode == "LIVE"
            # Maxsize=2: tick_1 and tick_2 accepted; tick_3 overflowed & mask cleaned.
            assert c_mes.recovery_queue is not None
            assert c_mes.recovery_queue.qsize() == 2
            assert c_mes.replayed_tick_tfs.get(id(tick_1)) == {"1m"}
            assert id(tick_3) not in c_mes.replayed_tick_tfs
            assert id(tick_1) not in svc._replayed_tick_tfs
            assert id(tick_3) not in svc._replayed_tick_tfs
            assert id(tick_untracked) not in svc._replayed_tick_tfs
            assert c_mes.local_overflowed is True

            # Successor scoped recovery drains tick_1 skipping "1m" without double replay.
            svc._unregister_active_writer(c_mes, (0, 0), "stale-writer-1")
            reconciled_tick_ts: list[list[int]] = []
            orig_reconcile = svc._aggregator.reconcile_recovery

            def _spy_reconcile(*args: Any, **kw: Any) -> Any:
                reconciled_tick_ts.append(
                    [int(t.timestamp_utc_sec) for t in kw.get("buffered_ticks") or ()]
                )
                return orig_reconcile(*args, **kw)

            monkeypatch.setattr(svc._aggregator, "reconcile_recovery", _spy_reconcile)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now + 5)
            assert reconciled_tick_ts
            assert (t_now + 1) not in reconciled_tick_ts[0]
            assert (t_now + 2) in reconciled_tick_ts[0]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr001_deadline_expiry_step_b_before_step_c_and_overflow_attribution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Deadline expiry with detached A1 (replayed={"1m"}), queued A2, and
    _recovery_overflowed=True transfers A1 before A2 in FIFO order, preserves A1's mask,
    records local_overflowed on c_state during global recovery, and clears
    _global_recovery_active last.

    Defect caught: _record_recovery_overflow skipping c_state.local_overflowed during
    global recovery, or Step B/C reordering/dropping detached ticks.
    """
    t_now = _et_ts(2026, 12, 14, 18, 10, 30)
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=8,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _StubHub([CID_MES, CID_MNQ], live_mode=False)
    mono_val = [100.0]

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr001-stepbc")
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
                monotonic_clock=lambda: mono_val[0],
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            c_mes = svc._contracts[CID_MES]
            c_mnq = svc._contracts[CID_MNQ]

            # Record overflow during global recovery -> must set BOTH flags.
            svc._global_recovery_active = True
            ovf_tick = SignalRTickEvent(
                CID_MNQ, False, t_now - 60, 20000.0, 1.0, "GatewayTrade", 99.0
            )
            svc._record_recovery_overflow(c_mnq, tick=ovf_tick, eff_now=t_now)
            assert svc._recovery_overflowed is True
            assert c_mnq.local_overflowed is True

            # Now simulate deadline expiring BEFORE draining A1 (detached) and A2 (queued).
            a1 = SignalRTickEvent(
                CID_MES, False, t_now + 1, 6001.0, 1.0, "GatewayTrade", 100.0
            )
            a2 = SignalRTickEvent(
                CID_MES, False, t_now + 2, 6002.0, 1.0, "GatewayTrade", 101.0
            )
            a3 = SignalRTickEvent(
                CID_MES, False, t_now + 3, 6003.0, 1.0, "GatewayTrade", 102.0
            )

            orig_recover_single = svc._recover_single_timeframe_rest

            async def _spy_recover_single(**kw: Any) -> Any:
                res = await orig_recover_single(**kw)
                if kw.get("cid") == CID_MNQ:
                    # Seed detached A1 + mask, queued A2, and push clock past deadline.
                    svc._pending_by_contract[CID_MES] = [a1]
                    svc._replayed_tick_tfs[id(a1)] = {"1m"}
                    svc._recalc_pending_recovery_count()
                    svc._recovery_queue.put_nowait(a2)
                    mono_val[0] = 105.0
                return res

            monkeypatch.setattr(svc, "_recover_single_timeframe_rest", _spy_recover_single)
            await svc.trigger_recovery(now_utc=t_now)

            assert svc._global_recovery_active is False
            assert c_mes.state == "DEGRADED"
            assert c_mes.write_owner_mode == "RECOVERY_OWNED"
            assert c_mnq.state == "DEGRADED"
            assert c_mnq.write_owner_mode == "RECOVERY_OWNED"
            assert c_mes.replayed_tick_tfs.get(id(a1)) == {"1m"}
            assert id(a1) not in svc._replayed_tick_tfs

            # Subsequent A3 arrives while RECOVERY_OWNED -> queues behind A2.
            svc.handle_hub_event(a3)
            assert c_mes.recovery_queue is not None
            drained: list[SignalRTickEvent] = []
            while not c_mes.recovery_queue.empty():
                drained.append(c_mes.recovery_queue.get_nowait())
            assert [t.timestamp_utc_sec for t in drained] == [t_now + 1, t_now + 2, t_now + 3]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr002_overflow_dedup_1000_ticks_backoff_and_heal_fence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: 1,000 overflow ticks on same bucket emit <=1 journal write and <=1 SQLite
    write; partial write failure schedules tick-independent backoff retry (1s->2s->5s);
    healed bucket / bumped generation aborts stale late writes inside lock/tx.

    Defect caught: Missing per-contract (global_gen, contract_gen, episode_id) overflow
    state map, tick-dependent retries, and un-fenced SQLite/journal overflow writes.
    """
    t_now = _et_ts(2026, 12, 14, 18, 10, 30)
    b_start = _et_ts(2026, 12, 14, 18, 9, 0)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _StubHub([CID_MES], live_mode=False)

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr002-dedup")
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            c_mes = svc._contracts[CID_MES]
            c_mes.state = "RECOVERING"

            journal_writes = 0
            orig_write = svc._journal_write_atomic_locked

            def _spy_jwrite(entries: Any) -> None:
                nonlocal journal_writes
                journal_writes += 1
                orig_write(entries)

            sqlite_writes = 0
            orig_rec_cov = sqlite._record_coverage_sync

            def _spy_rec_cov(*args: Any, **kwargs: Any) -> None:
                nonlocal sqlite_writes
                sqlite_writes += 1
                orig_rec_cov(*args, **kwargs)

            monkeypatch.setattr(svc, "_journal_write_atomic_locked", _spy_jwrite)
            monkeypatch.setattr(sqlite, "_record_coverage_sync", _spy_rec_cov)

            for i in range(1000):
                svc._record_contract_recovery_overflow(
                    c_mes,
                    tick=SignalRTickEvent(
                        CID_MES,
                        False,
                        b_start + (i % 50),
                        6000.0 + i * 0.25,
                        1.0,
                        "GatewayTrade",
                        float(i),
                    ),
                    eff_now=t_now,
                )
            await svc.flush_pending_tasks()
            assert journal_writes == 1
            assert sqlite_writes == 1

            # Partial failure (SQLite fails on 1st write, succeeds on 2nd) retries via
            # backoff WITHOUT any new tick!
            sleep_delays: list[float] = []
            orig_sleep = asyncio.sleep

            async def _fast_sleep(delay: float) -> None:
                sleep_delays.append(delay)
                await orig_sleep(0.0)

            b2_start = _et_ts(2026, 12, 14, 18, 8, 0)
            fail_once = [True]

            def _flaky_rec_cov(*args: Any, **kwargs: Any) -> None:
                if fail_once[0]:
                    fail_once[0] = False
                    raise RuntimeError("transient sqlite lock")
                orig_rec_cov(*args, **kwargs)

            monkeypatch.setattr(sqlite, "_record_coverage_sync", _flaky_rec_cov)
            monkeypatch.setattr(asyncio, "sleep", _fast_sleep)

            svc._record_contract_recovery_overflow(
                c_mes,
                tick=SignalRTickEvent(
                    CID_MES, False, b2_start + 5, 6005.0, 1.0, "GatewayTrade", 1001.0
                ),
                eff_now=t_now,
            )
            await orig_sleep(0.0)
            # Wait for retry tasks without feeding another tick
            for _ in range(20):
                await orig_sleep(0.01)
                if not svc._corrupt_commit_tasks:
                    break
            assert sleep_delays and sleep_delays[0] == 1.0
            key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
            cov = await sqlite.get_coverage_intervals(key_1m)
            assert any(
                iv.status == "CORRUPTED" and iv.start_ts == b2_start and iv.end_ts == b2_start + 60
                for iv in cov
            )

            # Stale late worker aborted when episode/generation bumps (bucket healed).
            b3_start = _et_ts(2026, 12, 14, 18, 7, 0)
            gate = asyncio.Event()
            reached = asyncio.Event()

            async def _blocked_rec(*args: Any, **kwargs: Any) -> None:
                reached.set()
                await gate.wait()
                await sqlite.record_coverage(*args, **kwargs)

            monkeypatch.setattr(svc, "_record_coverage_locked", _blocked_rec)
            svc._record_contract_recovery_overflow(
                c_mes,
                tick=SignalRTickEvent(
                    CID_MES, False, b3_start + 5, 6006.0, 1.0, "GatewayTrade", 1002.0
                ),
                eff_now=t_now,
            )
            await asyncio.wait_for(reached.wait(), timeout=2.0)
            # Heal / bump generation before SQLite commit runs
            svc._bump_contract_generation_and_cancel_live_tasks(c_mes)
            gate.set()
            await svc.flush_pending_tasks()
            cov_after = await sqlite.get_coverage_intervals(key_1m)
            assert not any(
                iv.status == "CORRUPTED" and iv.start_ts == b3_start for iv in cov_after
            )
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr002_journal_v2_codec_and_legacy_v1_upgrade_normalization(
    tmp_path: Path,
) -> None:
    """Contract: Reading supports version in (1, 2) only; writing version 2 normalizes ALL
    carried legacy v1 entries (entry_seq=0 / missing kind) to unique entry_seq >= 1 and
    valid kind so restarted v2 file always decodes cleanly.

    Defect caught: Emitting version=1 or carrying legacy entry_seq=0 / missing kind into
    version=2 output, causing post-restart journal_unreadable fail-closed lockouts.
    """
    t_1800 = _et_ts(2026, 12, 14, 18, 0, 0)
    t_1801 = t_1800 + 60
    t_1802 = t_1801 + 60
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite)
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")

    try:
        j_path = Path(settings.data_dir) / "close_intent_journal.json"
        j_path.parent.mkdir(parents=True, exist_ok=True)
        legacy_eid = LiveFeedService._journal_entry_id(key_1m, t_1800, t_1801)
        j_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "entries": {
                        legacy_eid: {
                            "provider": "topstepx",
                            "contract_id": CID_MES,
                            "live_mode": False,
                            "timeframe": "1m",
                            "interval_start": t_1800,
                            "interval_end": t_1801,
                            "root_symbol": "MES",
                            "created_at_utc": t_1800,
                        }
                    },
                }
            ),
            encoding="utf-8",
        )

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr002-v2")
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                recovery_timeframes=("1m",),
            )
            await svc.run_startup_integrity_barrier(now_utc=t_1802 + 10)
            assert svc._journal_unreadable is False

            # Trigger a new write carrying the legacy entry -> emitted v2 must normalize it.
            await svc._journal_merge_entries(
                key_1m, [(t_1801, t_1802)], root_symbol="MES", global_gen=0, contract_gen=0
            )
            raw_v2 = json.loads(j_path.read_text(encoding="utf-8"))
            assert raw_v2["version"] == 2
            seqs = [e["entry_seq"] for e in raw_v2["entries"].values()]
            assert all(isinstance(s, int) and not isinstance(s, bool) and s >= 1 for s in seqs)
            assert len(set(seqs)) == len(seqs)
            assert all(
                e["kind"] in {"close_intent", "unknown_floor"}
                for e in raw_v2["entries"].values()
            )

            # Restarting and reading the emitted v2 file succeeds cleanly.
            svc2 = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                recovery_timeframes=("1m",),
            )
            await svc2.run_startup_integrity_barrier(now_utc=t_1802 + 20)
            assert svc2._journal_unreadable is False
            assert svc2._has_journal_entries_for_contract(CID_MES, False) is True

            # Unsupported version 3 fails closed as journal_unreadable.
            j_path.write_text(json.dumps({"version": 3, "entries": {}}), encoding="utf-8")
            svc3 = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                recovery_timeframes=("1m",),
            )
            await svc3.run_startup_integrity_barrier(now_utc=t_1802 + 20)
            assert svc3._journal_unreadable is True
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr002_512_saturation_prearm_unknown_floor_coalescing_and_dual_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: At 512 unresolved saturation, pre-arming/513th overflow writes sync
    unknown_floor to v2 journal + coalesced 1-row SQLite fence, blocks clean marker,
    clears only on proof-based verification, and protects dual journal+SQLite failure
    with dirty-startup unproven-horizon verification when wm_end == expected_horizon.

    Defect caught: Dropping overflow evidence past 512, duplicate unknown_floor rows,
    premature clean_shutdown.marker, or silent clean startup on dual-write failure.
    """
    t_base = _et_ts(2026, 12, 14, 18, 0, 0)
    t_now = t_base + 600 * 60
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _StubHub([CID_MES], live_mode=False)
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")

    try:
        # 1) SQLite unknown_floor coalescing: at most 1 row per stream as horizon advances.
        await sqlite.add_startup_pending_fences(key_1m, [(0, 1, "unknown_floor")])
        await sqlite.add_startup_pending_fences(key_1m, [(0, t_now, "unknown_floor")])
        uf_rows = [
            f
            for f in await sqlite.get_startup_pending_fences(key=key_1m)
            if f.reason == "unknown_floor"
        ]
        assert len(uf_rows) == 1
        assert uf_rows[0].end_ts == t_now
        await sqlite.remove_startup_pending_fence_intervals(
            key_1m, [(0, t_now)], clear_unknown_floor=True
        )

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr002-512")
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            c_mes = svc._contracts[CID_MES]
            c_mes.state = "RECOVERING"

            # Block SQLite coverage writes so 512 buckets stay unresolved -> 512 saturation
            # triggers pre-arm, and 513th loss preserves sync unknown_floor even if SQLite fails.
            def _fail_sqlite(*args: Any, **kwargs: Any) -> None:
                raise RuntimeError("sqlite down")

            monkeypatch.setattr(sqlite, "_record_coverage_sync", _fail_sqlite)
            for i in range(513):
                b_ts = t_base + i * 60
                svc._record_contract_recovery_overflow(
                    c_mes,
                    tick=SignalRTickEvent(
                        CID_MES, False, b_ts + 5, 6000.0, 1.0, "GatewayTrade", float(i)
                    ),
                    eff_now=t_now,
                )

            assert svc._storage_unhealthy is True
            assert svc._parquet_mutations_blocked is True
            assert c_mes.local_overflowed is True
            assert await svc.finalize_clean_shutdown_marker() is False

            # Journal must contain unknown_floor v2 entry even before SQLite mirror runs.
            j_path = Path(settings.data_dir) / "close_intent_journal.json"
            raw_j = json.loads(j_path.read_text(encoding="utf-8"))
            assert any(e.get("kind") == "unknown_floor" for e in raw_j["entries"].values())

            # Restart with journal intact (SQLite fence absent) -> startup replay must emit
            # unknown_floor (not journal_close_intent), and ContextService returns 422.
            svc2 = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc2.set_active_contracts([CID_MES], live_mode=False)
            dirty = await svc2.run_startup_integrity_barrier(now_utc=t_now)
            assert dirty is True
            fences = await sqlite.get_startup_pending_fences(key=key_1m)
            assert any(f.reason == "unknown_floor" for f in fences)

            ctx_kwargs: dict[str, Any] = {
                "parquet_store": parquet,
                "sqlite_store": sqlite,
                "command_service": CommandService(sqlite),
                "coordinator": coord,
                "storage_unhealthy_provider": lambda: svc2.is_storage_unhealthy,
                "journal_fence_state_provider": svc2.get_journal_fence_state,
            }
            ctx_svc = ChartContextService(settings, **ctx_kwargs)
            await ctx_svc.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "1m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(pane_id="pane-1")

        # 2) Dual journal + SQLite failure leaving only dirty startup with
        # wm_end == expected_horizon and unproven horizon (no COMPLETE coverage).
        sub = tmp_path / "dual_fail"
        s_dual = Settings(data_dir=sub / "data", signalr_enabled=True)
        db_dual = SqliteStore(sub / "meta.db")
        db_dual.initialize()
        pq_dual = ParquetStore(s_dual.data_dir, sqlite_store=db_dual)
        try:
            closed_horizon = latest_closed_bucket_end_utc(t_now, "1m", root_symbol="MES")
            wm_ts = closed_horizon - 60
            await db_dual.upsert_watermark(key_1m, wm_ts)
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
                auth_d = TopstepAuthService(s_dual, client)
                await auth_d.login("alice", "key-dr002-dual")
                svc_d = LiveFeedService(
                    s_dual,
                    auth_d,
                    _CleanRestStub(),
                    pq_dual,
                    db_dual,
                    recovery_timeframes=("1m",),
                    scanner_enabled=False,
                    clock=lambda: t_now,
                )
                await svc_d.set_active_contracts([CID_MES], live_mode=False)
                dirty_dual = await svc_d.run_startup_integrity_barrier(now_utc=t_now)
                assert dirty_dual is True
                f_dual = await db_dual.get_startup_pending_fences(key=key_1m)
                assert any(
                    f.start_ts <= wm_ts and f.end_ts >= closed_horizon for f in f_dual
                )
        finally:
            db_dual.close()
    finally:
        sqlite.close()
