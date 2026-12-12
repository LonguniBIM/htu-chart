"""Checkpoint 2B tests: cross-channel status, scoped recovery, writers, journal & dirty boot."""

from __future__ import annotations

import asyncio
import contextlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.agent.context_service import ChartContextService, DataQualityError
from app.config import Settings
from app.engine.bar_aggregator import AggregatedBarEvent, BarAggregator
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    bucket_open_utc,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
)
from app.services.command_service import CommandService
from app.services.history_service import HistoryBackfillService
from app.services.live_feed_service import LiveFeedService, _StaleGenerationAbort
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.signalr_hub import SignalRConnectedEvent, SignalRTickEvent

_NY_TZ = ZoneInfo("America/New_York")
CID_MES = "CON.F.US.MES.Z26"
CID_MNQ = "CON.F.US.MNQ.Z26"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


class _ConnectedStubHub:
    def __init__(self, contracts: list[str] | None = None) -> None:
        self._connected = True
        self.live_mode = False
        self.contracts = list(contracts or [CID_MES, CID_MNQ])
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


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-packet2b"})
    )


@pytest.mark.asyncio
async def test_status_snapshot_and_ws_emit_boot_id_monotonic_seq_and_contracts(
    tmp_path: Path,
) -> None:
    """Contract: get_status_snapshot and WsBroadcaster emit boot_id, monotonic status_seq,
    hub_connected, global_recovery_active, and per-contract metadata.

    Defect caught: Missing boot_id/status_seq/hub_connected/global_recovery_active or
    non-monotonic status_seq across status broadcasts.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    broadcaster = WsBroadcaster()
    published_statuses: list[dict[str, Any]] = []
    orig_pub = broadcaster.publish_feed_status

    def _spy_status(payload: dict[str, Any]) -> None:
        published_statuses.append(dict(payload))
        orig_pub(payload)

    cast(Any, broadcaster).publish_feed_status = _spy_status
    hub = _ConnectedStubHub([CID_MES])

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2b-status")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                parquet,
                sqlite,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=True,
                scanner_symbols=("MES",),
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            snap1 = svc.get_status_snapshot()
            assert snap1["boot_id"] == coord.boot_id
            assert isinstance(snap1["status_seq"], int) and snap1["status_seq"] >= 1
            assert snap1["hub_connected"] is True
            assert snap1["global_recovery_active"] is False
            mes_meta = snap1["contracts"][CID_MES]
            assert mes_meta["write_owner_mode"] == "LIVE"
            assert mes_meta["local_overflowed"] is False
            assert mes_meta["generation"] == 0

            svc.emit_status_snapshot()
            svc.emit_status_snapshot()
            seqs = [int(p["status_seq"]) for p in published_statuses[-2:]]
            assert seqs[1] > seqs[0]
            assert all(p["boot_id"] == coord.boot_id for p in published_statuses[-2:])
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_per_contract_recovery_isolates_mes_while_mnq_remains_live(
    tmp_path: Path,
) -> None:
    """Contract: Scoped recovery for MES leaves healthy MNQ in LIVE with live alerts enabled
    and closed-bar persistence intact while MES is fenced in RECOVERING -> DEGRADED.

    Defect caught: Global generation bump or global feed_state='RECOVERING' suppressing
    healthy MNQ live ticks/alerts during MES-only recovery.
    """
    t_1813 = _et_ts(2026, 11, 10, 18, 13, 0)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    t_1816 = _et_ts(2026, 11, 10, 18, 16, 0)
    clock_ref = [t_1814 + 50]

    mes_entered = asyncio.Event()
    release_mes = asyncio.Event()
    fail_mes = [False]

    class _ScopedRest:
        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            cid = str(kw["contract_id"])
            if cid == CID_MES:
                mes_entered.set()
                await asyncio.wait_for(release_mes.wait(), timeout=2.0)
                if fail_mes[0]:
                    raise RuntimeError("MES REST unavailable")
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            cutoff = clock_ref[0] - (clock_ref[0] % 60)
            bars = [
                {"t": ts, "o": 100.0, "h": 102.0, "l": 99.0, "c": 101.0, "v": 2.0}
                for ts in range(s_ts - (s_ts % 60), min(e_ts, cutoff), 60)
            ]
            return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=0)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MNQ])
    emitted: list[tuple[str, int, str | None]] = []

    async def _on_sig(evt: AggregatedBarEvent, tag: str | None) -> None:
        if evt.bar.is_closed:
            emitted.append((evt.contract_id, evt.bar.time, tag))

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2b-iso")
            svc = LiveFeedService(
                settings,
                auth,
                _ScopedRest(),
                parquet,
                sqlite,
                aggregator=BarAggregator(timeframes=("1m",), late_tick_grace_sec=0),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                on_bar_signal=_on_sig,
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            await svc.set_active_contracts([CID_MNQ], live_mode=False)
            await svc.start()
            svc.handle_hub_event(
                SignalRConnectedEvent(
                    live_mode=False,
                    contracts=(CID_MNQ,),
                    connected_monotonic=1.0,
                )
            )
            await svc.flush_pending_tasks()
            assert svc._contracts[CID_MNQ].state == "LIVE"
            mnq_gen_before = svc._contracts[CID_MNQ].generation

            # Dynamically subscribe MES -> scoped per-contract recovery ONLY.
            sub_task = asyncio.create_task(svc.subscribe_ws_contract(CID_MES))
            await asyncio.wait_for(mes_entered.wait(), timeout=2.0)

            snap_mid = svc.get_status_snapshot()
            assert snap_mid["global_recovery_active"] is False
            assert snap_mid["contracts"][CID_MES]["state"] == "RECOVERING"
            assert snap_mid["contracts"][CID_MNQ]["state"] == "LIVE"
            assert snap_mid["contracts"][CID_MNQ]["generation"] == mnq_gen_before
            assert svc.is_contract_live_alerts_enabled(CID_MNQ) is True
            assert svc.is_contract_live_alerts_enabled(CID_MES) is False

            # Live ticks on MNQ MUST close and emit untagged LIVE alert while MES recovers.
            assert t_1813 < t_1814
            clock_ref[0] = t_1815 + 20
            svc.handle_hub_event(
                SignalRTickEvent(CID_MNQ, False, t_1815 + 20, 20000.0, 1.0, "GatewayTrade", 2.0)
            )
            clock_ref[0] = t_1816 + 5
            svc.handle_hub_event(
                SignalRTickEvent(CID_MNQ, False, t_1816 + 5, 20010.0, 1.0, "GatewayTrade", 3.0)
            )
            await svc._flush_live_persist_worker()
            assert (CID_MNQ, t_1815, None) in emitted

            # Also verify MES failure degrades MES alone while MNQ remains LIVE.
            fail_mes[0] = True
            release_mes.set()
            await asyncio.wait_for(sub_task, timeout=2.0)
            await svc.flush_pending_tasks()
            assert svc._contracts[CID_MES].state == "DEGRADED"
            assert svc._contracts[CID_MNQ].state == "LIVE"
            assert svc.is_contract_live_alerts_enabled(CID_MNQ) is True
            assert svc.is_contract_live_alerts_enabled(CID_MES) is False

            # Test queue overflow isolation on MES recovery_queue.
            cast(Any, svc._settings).signalr_recovery_queue_maxsize = 1
            c_mes = svc._contracts[CID_MES]
            c_mes.recovery_queue = asyncio.Queue(maxsize=1)
            c_mes.state = "RECOVERING"
            svc.handle_hub_event(
                SignalRTickEvent(CID_MES, False, t_1816, 5950.0, 1.0, "GatewayTrade", 4.0)
            )
            svc.handle_hub_event(
                SignalRTickEvent(CID_MES, False, t_1816 + 1, 5951.0, 1.0, "GatewayTrade", 5.0)
            )
            assert c_mes.local_overflowed is True
            assert svc._recovery_overflowed is False
            assert svc.is_contract_live_alerts_enabled(CID_MNQ) is True
            assert svc.is_contract_live_alerts_enabled(CID_MES) is False
            await svc.stop()
    finally:
        release_mes.set()
        sqlite.close()


@pytest.mark.asyncio
async def test_active_writer_drain_timeout_global_takeover_and_age_gap_rule(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract:
    1) Drain-before-takeover timeout keeps write_owner_mode='DRAINING_OLD', state='DEGRADED',
       last_error='persist_drain_timeout' without running recovery mutations.
    2) Global recovery sets global_recovery_active=True, skips watchdog scanner refresh,
       and clears global_recovery_active=False on finish.
    3) Pinned age-based 1m PROVIDER_GAP rule releases end_ts <= closed_1m_end - 900s (non-truncated,
       0 CORRUPTED) while keeping recent (< 900s) or truncated gaps DEGRADED.
    """
    t_now = _et_ts(2026, 11, 10, 18, 30, 0)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)  # end=18:15 == 18:30 - 900s (qualifies!)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)  # end=18:16 > 18:30 - 900s (too recent!)
    clock_ref = [t_now]

    class _GapRest:
        def __init__(self) -> None:
            self.calls = 0
            self.omit_ts: set[int] = set()
            self.truncated = False

        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            self.calls += 1
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            cutoff = clock_ref[0] - (clock_ref[0] % 60)
            bars = [
                {"t": ts, "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.5, "v": 2.0}
                for ts in range(s_ts - (s_ts % 60), min(e_ts, cutoff), 60)
                if ts not in self.omit_ts
            ]
            return type(
                "R",
                (),
                {"raw_bars": bars, "truncated": self.truncated, "provider_gap": False},
            )()

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        late_tick_grace_sec=0,
        signalr_recovery_queue_maxsize=1,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MES, CID_MNQ])
    rest = _GapRest()

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2b-drain")
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                persist_drain_timeout_sec=0.05,
                scanner_enabled=True,
                scanner_symbols=("MES",),
                clock=lambda: clock_ref[0],
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            await svc.start()

            # 1) Two concurrent gen (0, 0) writers {W1a, W1b} on MES -> drain timeout.
            c_mes = svc._contracts[CID_MES]
            c_mes.state = "LIVE"
            svc._contracts[CID_MNQ].state = "LIVE"
            gen_pair_w1 = (svc._generation, c_mes.generation)
            svc._register_active_writer(c_mes, gen_pair_w1, "W1a")
            svc._register_active_writer(c_mes, gen_pair_w1, "W1b")
            calls_before = rest.calls
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert rest.calls == calls_before
            assert c_mes.write_owner_mode == "DRAINING_OLD"
            assert c_mes.state == "DEGRADED"
            assert c_mes.last_error == "persist_drain_timeout"
            assert svc._contracts[CID_MNQ].state == "LIVE"

            # W1a exits, W1b still active -> MUST remain DRAINING_OLD (no live ingest).
            svc._unregister_active_writer(c_mes, gen_pair_w1, "W1a")
            assert c_mes.write_owner_mode == "DRAINING_OLD"

            # 2) Real MES.recovery_queue overflow during DRAINING_OLD + DEGRADED ->
            # durable SQLite CORRUPTED + journal + affected_intervals.
            for idx, tick_ts in enumerate((t_1815 + 5, t_1815 + 10)):
                svc.handle_hub_event(
                    SignalRTickEvent(
                        contract_id=CID_MES,
                        live_mode=False,
                        timestamp_utc_sec=tick_ts,
                        price=6000.0 + idx,
                        volume=1.0,
                        source_target="GatewayTrade",
                        received_monotonic=100.0 + idx,
                    )
                )
            await svc.flush_pending_tasks()
            assert c_mes.local_overflowed is True
            assert (t_1815, t_1815 + 60) in c_mes.affected_intervals.get("1m", set())
            assert svc._has_journal_entries_for_contract(CID_MES, False) is True
            cov_overflow = await sqlite.get_coverage_intervals(
                StorageDatasetKey("topstepx", False, CID_MES, "1m")
            )
            assert any(
                iv.status == "CORRUPTED" and iv.start_ts == t_1815 and iv.end_ts == t_1815 + 60
                for iv in cov_overflow
            )

            # 3) Global takeover skips empty (0, 1) -> (1, 2), still waits for W1b,
            # and blocks watchdog scanner refresh while active.
            scanner_refreshes: list[bool] = []
            monkeypatch.setattr(
                svc,
                "_start_scanner_refresh_task",
                lambda **_kw: scanner_refreshes.append(True),
            )
            orig_retrieve = rest.retrieve_bars_paginated
            seen_global_active: list[bool] = []

            async def _spy_retrieve(**kw: Any) -> Any:
                if svc._global_recovery_active:
                    seen_global_active.append(True)
                    await svc.run_watchdog_tick()
                return await orig_retrieve(**kw)

            monkeypatch.setattr(rest, "retrieve_bars_paginated", _spy_retrieve)
            await svc.trigger_recovery(now_utc=t_now)
            assert seen_global_active == [True]
            assert scanner_refreshes == []
            assert svc._global_recovery_active is False
            assert c_mes.write_owner_mode == "DRAINING_OLD"
            assert c_mes.state == "DEGRADED"

            # Now W1b exits -> scoped recovery repairs CORRUPTED, retires journal, -> LIVE!
            svc._unregister_active_writer(c_mes, gen_pair_w1, "W1b")
            c_mes.unhealed_gap_buckets.clear()
            c_mes.unhealed_gap_starts.clear()
            await sqlite.upsert_watermark(
                StorageDatasetKey("topstepx", False, CID_MES, "1m"),
                t_1814 - 60,
                force=True,
            )
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert c_mes.state == "LIVE"
            assert c_mes.write_owner_mode == "LIVE"
            assert svc._has_journal_entries_for_contract(CID_MES, False) is False

            # 4) Pinned age-based 1m PROVIDER_GAP boundary test:
            # Omit uncached t_now (18:30..18:31, end_ts = 18:31 > 18:31 - 900s) -> DEGRADED.
            clock_ref[0] = t_now + 60
            rest.omit_ts = {t_now}
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now + 60)
            assert c_mes.state == "DEGRADED"

            # Heal t_now on MES and omit t_1814 on MNQ (uncached; end_ts == 18:15 <= 18:15,
            # not truncated) -> qualifies as PROVIDER_GAP and transitions to LIVE!
            clock_ref[0] = t_now
            c_mnq = svc._contracts[CID_MNQ]
            c_mnq.unhealed_gap_buckets.clear()
            c_mnq.unhealed_gap_starts.clear()
            rest.omit_ts = {t_1814}
            rest.truncated = False
            await sqlite.upsert_watermark(
                StorageDatasetKey("topstepx", False, CID_MNQ, "1m"),
                t_1814 - 60,
                force=True,
            )
            await svc.trigger_contract_recovery(CID_MNQ, now_utc=t_now)
            assert c_mnq.state == "LIVE"
            cov = await sqlite.get_coverage_intervals(
                StorageDatasetKey("topstepx", False, CID_MNQ, "1m")
            )
            assert any(iv.status == "PROVIDER_GAP" and iv.start_ts == t_1814 for iv in cov)

            # Truncated gap NEVER qualifies as non-blocking.
            clock_ref[0] = t_now + 60
            c_mes.unhealed_gap_buckets.clear()
            c_mes.unhealed_gap_starts.clear()
            rest.omit_ts = {t_now}
            rest.truncated = True
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now + 60)
            assert c_mes.state == "DEGRADED"
            await svc.stop()
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_close_intent_journal_selective_retirement_and_pre_mutation_abort(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Step 0 writes close_intent_journal.json BEFORE Parquet upsert, retires only
    the acked entry_id (preserving concurrent entries), and aborts before Parquet when journal
    write + SQLite CORRUPTED fallback fail -> storage_unhealthy=True.
    """
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=0)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MES])

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2b-journal")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                clock=lambda: t_1815 + 10,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            c_mes = svc._contracts[CID_MES]
            c_mes.state = "LIVE"
            svc._feed_state = "LIVE"

            # Pre-seed an unrelated concurrent journal entry (e.g. 5m bar or MNQ).
            concurrent_key = StorageDatasetKey("topstepx", False, CID_MNQ, "1m")
            concurrent_ids = await svc._journal_merge_entries(
                concurrent_key, [(t_1814, t_1815)], root_symbol="MNQ"
            )
            assert len(concurrent_ids) == 1

            # Intercept upsert_bars to confirm MES entry is ALREADY durable on disk during upsert!
            orig_upsert = parquet.upsert_bars
            seen_journal_during_upsert: list[dict[str, Any]] = []

            async def _spy_upsert(key: StorageDatasetKey, bars: Any, **kw: Any) -> Any:
                raw = json.loads(svc._journal_path.read_text(encoding="utf-8"))
                seen_journal_during_upsert.append(raw["entries"])
                return await orig_upsert(key, bars, **kw)

            monkeypatch.setattr(parquet, "upsert_bars", _spy_upsert)

            bar_1814 = OHLCVBar(t_1814, 100.0, 101.0, 99.0, 100.5, 5.0, is_closed=True)
            await svc._persist_and_signal_events(
                [AggregatedBarEvent(CID_MES, False, "1m", bar_1814, root_symbol="MES")],
                now_utc=t_1815 + 10,
                broadcast=False,
                expected_gen=svc._generation,
                expected_contract_gen=c_mes.generation,
                c_state=c_mes,
            )
            assert len(seen_journal_during_upsert) == 1
            mes_eid = svc._journal_entry_id(
                StorageDatasetKey("topstepx", False, CID_MES, "1m"),
                t_1814,
                t_1815,
                global_gen=svc._generation,
                contract_gen=c_mes.generation,
            )
            assert mes_eid in seen_journal_during_upsert[0]
            assert concurrent_ids[0] in seen_journal_during_upsert[0]

            # After commit, ONLY mes_eid was retired; concurrent MNQ entry remains!
            after_json = json.loads(svc._journal_path.read_text(encoding="utf-8"))
            assert mes_eid not in after_json["entries"]
            assert concurrent_ids[0] in after_json["entries"]

            # Retiring the final journal entry deletes close_intent_journal.json atomically.
            await svc._journal_retire_entries(concurrent_ids)
            assert not svc._journal_path.exists()

            # Now test Step 0 abort before Parquet + SQLite fallback failure -> storage_unhealthy!
            upsert_calls_on_abort: list[int] = []

            async def _forbidden_upsert(*_a: Any, **_kw: Any) -> Any:
                upsert_calls_on_abort.append(1)
                return None

            monkeypatch.setattr(parquet, "upsert_bars", _forbidden_upsert)
            monkeypatch.setattr(
                svc,
                "_journal_write_atomic_locked",
                lambda *_a, **_kw: (_ for _ in ()).throw(OSError("disk full")),
            )

            async def _fail_cov(*_a: Any, **_kw: Any) -> Any:
                raise RuntimeError("sqlite I/O error")

            monkeypatch.setattr(sqlite, "record_coverage", _fail_cov)

            bar_1815 = OHLCVBar(t_1815, 100.5, 102.0, 100.0, 101.5, 5.0, is_closed=True)
            await svc._safe_persist_and_signal_events(
                [AggregatedBarEvent(CID_MES, False, "1m", bar_1815, root_symbol="MES")],
                now_utc=t_1815 + 70,
                broadcast=False,
                expected_gen=svc._generation,
                expected_contract_gen=c_mes.generation,
                c_state=c_mes,
            )
            assert upsert_calls_on_abort == []
            assert svc._storage_unhealthy is True
            assert svc.is_contract_live_alerts_enabled(CID_MES) is False
    finally:
        sqlite.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("strict_stat_bypass", [False, True])
async def test_dirty_startup_r8_r9_u_direct_union_u_omitted_and_coupled_retirement(
    tmp_path: Path,
    strict_stat_bypass: bool,
) -> None:
    """Contract (Traces R8-4A & R9-4):
    - On dirty startup, only genuinely uncertain U = U_direct U U_omitted enters
      startup_pending_fences (coverage_intervals retains qualified PROVIDER_GAP & COMPLETE).
    - While fenced, ChartContextService fails closed with DataQualityError (both cached and
      strict_stat_bypass=True) and live alerts are False ONLY for the fenced stream.
    - Contradicted gap (prior PROVIDER_GAP overlapped by journal J1) enters U_direct and
      resolves via Outcome 1 (authoritative bar), Outcome 2 (qualified absence + partial
      Parquet delete), or remains strictly blocked on Outcome 3 (REST error / CORRUPTED).
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1801 = _et_ts(2026, 11, 10, 18, 1, 0)
    t_1805 = _et_ts(2026, 11, 10, 18, 5, 0)
    t_1806 = _et_ts(2026, 11, 10, 18, 6, 0)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    t_1816 = _et_ts(2026, 11, 10, 18, 16, 0)
    t_1832 = _et_ts(2026, 11, 10, 18, 32, 0)
    startup_now = t_1832 + 10

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        agent_enabled=True,
        agent_custom_code_enabled=True,
        agent_cache_strict_stat_bypass=strict_stat_bypass,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_mes = StorageDatasetKey("topstepx", True, CID_MES, "1m")
    key_mnq = StorageDatasetKey("topstepx", True, CID_MNQ, "1m")

    try:
        # Seed MES (live=True):
        # - Qualified PROVIDER_GAP [18:00, 18:01) (preserved intact!)
        # - COMPLETE [18:01, 18:15)
        # - Preexisting qualified PROVIDER_GAP [18:15, 18:16) CONTRADICTED by journal entry J1!
        # - Partial unconfirmed Parquet bar at 18:15 + bars up to 18:14
        # - Watermark at 18:14 (omitted tail [18:16, 18:32))
        bars_mes = [
            OHLCVBar(ts, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True)
            for ts in range(t_1801, t_1815, 60)
        ] + [OHLCVBar(t_1815, 999.0, 999.0, 999.0, 999.0, 1.0, is_closed=True)]
        await parquet.upsert_bars(key_mes, bars_mes, root_symbol="MES", now_utc=t_1815)
        await sqlite.record_coverage(key_mes, t_1800, t_1801, status="PROVIDER_GAP")
        await sqlite.record_coverage(key_mes, t_1801, t_1815, status="COMPLETE")
        await sqlite.record_coverage(key_mes, t_1815, t_1816, status="PROVIDER_GAP")
        await sqlite.upsert_watermark(key_mes, t_1814)

        # Clean unrelated MNQ up to 18:32 so MNQ has empty U and remains clean/unblocked.
        bars_mnq = [
            OHLCVBar(ts, 200.0, 201.0, 199.0, 200.5, 2.0, is_closed=True)
            for ts in range(t_1815, t_1832, 60)
        ]
        await parquet.upsert_bars(key_mnq, bars_mnq, root_symbol="MNQ", now_utc=t_1832)
        await sqlite.record_coverage(key_mnq, t_1815, t_1832, status="COMPLETE")
        await sqlite.upsert_watermark(key_mnq, t_1832 - 60)

        # Write close_intent_journal entry J1 for [18:15, 18:16) on MES; marker absent!
        j_path = Path(settings.data_dir) / "close_intent_journal.json"
        j_path.parent.mkdir(parents=True, exist_ok=True)
        j1_id = LiveFeedService._journal_entry_id(key_mes, t_1815, t_1816)
        j_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "entries": {
                        j1_id: {
                            "provider": "topstepx",
                            "contract_id": CID_MES,
                            "live_mode": True,
                            "timeframe": "1m",
                            "interval_start": t_1815,
                            "interval_end": t_1816,
                            "root_symbol": "MES",
                            "created_at_utc": t_1815,
                        }
                    },
                }
            ),
            encoding="utf-8",
        )

        class _R9Rest:
            def __init__(self) -> None:
                self.mode = "outcome3_error"

            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                if self.mode == "outcome3_error" and s_ts < t_1816 and e_ts > t_1815:
                    raise RuntimeError("REST timeout on 18:15")
                omit = {t_1800, t_1815} if self.mode == "outcome2_absence" else {t_1800}
                bars = [
                    {"t": ts, "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.5, "v": 2.0}
                    for ts in range(s_ts - (s_ts % 60), min(e_ts, t_1832), 60)
                    if ts not in omit
                ]
                return type(
                    "R",
                    (),
                    {"raw_bars": bars, "truncated": False, "provider_gap": False},
                )()

        rest = _R9Rest()
        hub = _ConnectedStubHub([CID_MES, CID_MNQ])
        hub.live_mode = True
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2b-dirty", live=True)
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                clock=lambda: startup_now,
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=True)
            await svc.run_startup_integrity_barrier(now_utc=startup_now)

            # Verify U = U_direct ([18:15, 18:16)) U U_omitted ([18:16, 18:32)),
            # while [18:00, 18:01) PROVIDER_GAP & [18:01, 18:15) COMPLETE stay untouched!
            fences_mes = await sqlite.get_startup_pending_fences(key=key_mes)
            assert {(f.start_ts, f.end_ts) for f in fences_mes} == {
                (t_1815, t_1816),
                (t_1816, t_1832),
            }
            assert await sqlite.get_startup_pending_fences(key=key_mnq) == []
            cov_before = await sqlite.get_coverage_intervals(key_mes)
            assert any(iv.status == "PROVIDER_GAP" and iv.start_ts == t_1800 for iv in cov_before)
            assert not any(iv.status == "CORRUPTED" for iv in cov_before)

            # Fail-closed admission check in ChartContextService (both cached & strict_stat_bypass)!
            ctx_svc = ChartContextService(
                settings,
                parquet_store=parquet,
                sqlite_store=sqlite,
                command_service=CommandService(sqlite),
                coordinator=coord,
                storage_unhealthy_provider=lambda: svc._storage_unhealthy,
            )
            await ctx_svc.update_context(
                workspace_id="default",
                active_pane_id="pane-1",
                panes=[
                    {
                        "pane_id": "pane-1",
                        "root_symbol": "MES",
                        "contract_id": CID_MES,
                        "timeframe": "1m",
                        "live_mode": True,
                        "playback_mode": "live",
                    },
                    {
                        "pane_id": "pane-2",
                        "root_symbol": "MNQ",
                        "contract_id": CID_MNQ,
                        "timeframe": "1m",
                        "live_mode": True,
                        "playback_mode": "live",
                    },
                ],
            )
            rule_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-probe-mes",
                "name": "Trend Magic Probe",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "mtf_timeframes": ["1m"],
                    "show_mtf_table": True,
                },
            }
            val_res = await ctx_svc.validate_indicator(
                tier="rule_spec",
                rule_spec=rule_spec,
            )
            with pytest.raises(DataQualityError):
                await ctx_svc.run_indicator_preview(
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=rule_spec,
                    spec_digest=val_res["spec_digest"],
                )
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(pane_id="pane-1")
            with pytest.raises(DataQualityError):
                await ctx_svc.get_mtf_table(pane_id="pane-1")
            # Unrelated clean MNQ remains readable!
            mnq_ind = await ctx_svc.list_indicators(pane_id="pane-2")
            assert mnq_ind["pane_id"] == "pane-2"

            # Live alerts blocked for MES while MNQ is unfenced if LIVE!
            svc._contracts[CID_MNQ].state = "LIVE"
            assert svc.is_contract_live_alerts_enabled(CID_MES) is False
            assert svc.is_contract_live_alerts_enabled(CID_MNQ) is True

            # Outcome 3: REST fails ONLY on contested [18:15, 18:16) while succeeding on omitted
            # tail [18:16, 18:32) -> [18:16, 18:32) resolves COMPLETE and is removed from fences,
            # while [18:15, 18:16) stays in fences, J1 stays in journal, and MES stays DEGRADED!
            rest.mode = "outcome3_error"
            await svc.trigger_contract_recovery(CID_MES, now_utc=startup_now)
            assert svc._contracts[CID_MES].state == "DEGRADED"
            remaining_fences = await sqlite.get_startup_pending_fences(key=key_mes)
            assert {(f.start_ts, f.end_ts) for f in remaining_fences} == {(t_1815, t_1816)}
            assert await sqlite.is_interval_complete(key_mes, t_1816, t_1832) is True
            assert svc._has_journal_entries_for_contract(CID_MES, True) is True

            # Outcome 2: REST authoritatively confirms no bar for 18:15 (18:16 <= 18:32 - 900s)
            # and returns 18:16..18:31 -> partial 18:15 bar deleted, J1 retired, fences empty, LIVE!
            rest.mode = "outcome2_absence"
            svc._contracts[CID_MES].unhealed_gap_buckets.clear()
            svc._contracts[CID_MES].unhealed_gap_starts.clear()
            await svc.trigger_contract_recovery(CID_MES, now_utc=startup_now)
            assert svc._contracts[CID_MES].state == "LIVE"
            assert await sqlite.get_startup_pending_fences(key=key_mes) == []
            assert svc._has_journal_entries_for_contract(CID_MES, True) is False
            partial_1815 = await parquet.read_bars(key_mes, start_ts=t_1815, end_ts=t_1815)
            assert partial_1815 == []
            # Indicators now succeed cleanly!
            ind_ok = await ctx_svc.list_indicators(pane_id="pane-1")
            assert ind_ok["pane_id"] == "pane-1"
            prev_ok = await ctx_svc.run_indicator_preview(
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=rule_spec,
                spec_digest=val_res["spec_digest"],
            )
            await ctx_svc.apply_indicator(
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=rule_spec,
                spec_digest=val_res["spec_digest"],
                preview_token=prev_ok["preview_token"],
            )

            # Control Case 2 (deliberate CORRUPTED [18:05, 18:06) stays blocked after heal):
            await sqlite.record_coverage(key_mes, t_1805, t_1806, status="CORRUPTED")
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(pane_id="pane-1")
            with pytest.raises(DataQualityError):
                await ctx_svc.run_indicator_preview(
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=rule_spec,
                    spec_digest=val_res["spec_digest"],
                )
            mtf_corrupt = await ctx_svc.get_mtf_table(pane_id="pane-1")
            assert mtf_corrupt["status_by_indicator_id"].get("tm-probe-mes") != "ok"

            # Case 3A (Outcome 1: REST returns authoritative 18:15 bar over contradicted J1) ->
            # COMPLETE [18:15, 18:16), journal retired & file deleted, fences empty, released LIVE!
            j_path.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "entries": {
                            LiveFeedService._journal_entry_id(
                                key_mnq, t_1815, t_1816, global_gen=0, contract_gen=0
                            ): {
                                "provider": "topstepx",
                                "contract_id": CID_MNQ,
                                "live_mode": True,
                                "timeframe": "1m",
                                "interval_start": t_1815,
                                "interval_end": t_1816,
                                "root_symbol": "MNQ",
                                "created_at_utc": t_1815,
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            await sqlite.record_coverage(key_mnq, t_1815, t_1816, status="PROVIDER_GAP")
            await sqlite.upsert_watermark(key_mnq, t_1814, force=True)
            svc._journal_entries.clear()
            await svc.run_startup_integrity_barrier(now_utc=startup_now)
            assert any(
                f.start_ts == t_1815 and f.end_ts == t_1816
                for f in await sqlite.get_startup_pending_fences(key=key_mnq)
            )
            rest.mode = "outcome1_bar"
            await svc.trigger_contract_recovery(CID_MNQ, now_utc=startup_now)
            assert svc._contracts[CID_MNQ].state == "LIVE"
            assert await sqlite.get_startup_pending_fences(key=key_mnq) == []
            assert not j_path.exists()
            assert await sqlite.is_interval_complete(key_mnq, t_1815, t_1816) is True

            # Missing-inventory unknown_floor sentinel on newly added contract (MGC, live=True)
            cid_mgc = "CON.F.US.MGC.Z26"
            key_mgc = StorageDatasetKey("topstepx", True, cid_mgc, "1m")
            await sqlite.record_coverage(key_mgc, t_1814, t_1815, status="COMPLETE")
            await svc.run_startup_integrity_barrier(now_utc=startup_now)
            mgc_fences = await sqlite.get_startup_pending_fences(key=key_mgc)
            assert any(f.reason == "unknown_floor" for f in mgc_fences)

            # Corrupt close_intent_journal.json latches storage_unhealthy fail-closed!
            j_path.write_text("{corrupt-json", encoding="utf-8")
            svc._journal_entries.clear()
            await svc.run_startup_integrity_barrier(now_utc=startup_now)
            assert svc._storage_unhealthy is True
            assert svc.is_parquet_mutations_blocked is True
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(pane_id="pane-2")
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_clean_shutdown_marker_invalidation_failure_and_rollback_flag(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract:
    1) Clean shutdown writes clean_shutdown.marker; OSError on boot invalidation blocks Parquet
       mutations and live alerts fail-closed.
    2) per_contract_recovery_enabled=False restores global recovery fallback.
    """
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        per_contract_recovery_enabled=False,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    parquet.set_mutation_blocked_provider(lambda: False)

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2b-clean")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                parquet,
                sqlite,
                coordinator=coord,
                recovery_timeframes=("1m",),
            )
            parquet.set_mutation_blocked_provider(lambda: svc.is_parquet_mutations_blocked)
            assert await svc.finalize_clean_shutdown_marker() is True
            assert svc._clean_marker_path.exists()

            # Simulate OSError when invalidating clean_shutdown.marker on next boot!
            svc2 = LiveFeedService(
                settings,
                auth,
                object(),
                parquet,
                sqlite,
                coordinator=coord,
                recovery_timeframes=("1m",),
            )
            parquet.set_mutation_blocked_provider(lambda: svc2.is_parquet_mutations_blocked)
            orig_unlink = Path.unlink

            def _fail_unlink(self_path: Path, missing_ok: bool = False) -> None:
                if self_path.name == "clean_shutdown.marker":
                    raise OSError("permission denied")
                orig_unlink(self_path, missing_ok=missing_ok)

            monkeypatch.setattr(Path, "unlink", _fail_unlink)
            await svc2.run_startup_integrity_barrier()
            assert svc2.is_parquet_mutations_blocked is True
            await svc2.set_active_contracts([CID_MES], live_mode=False)
            svc2._contracts[CID_MES].state = "LIVE"
            svc2._feed_state = "LIVE"
            assert svc2.is_contract_live_alerts_enabled(CID_MES) is False
            t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
            with pytest.raises(RuntimeError, match="blocked"):
                await parquet.upsert_bars(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m"),
                    [OHLCVBar(t_1814, 100.0, 101.0, 99.0, 100.5, 1.0, is_closed=True)],
                    root_symbol="MES",
                )

            # 2) Rollback toggle per_contract_recovery_enabled=False falls back globally.
            monkeypatch.setattr(Path, "unlink", orig_unlink)

            class _RollbackRest:
                async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                    if str(kw["contract_id"]) == CID_MES:
                        raise RuntimeError("MES REST error")
                    return type(
                        "R",
                        (),
                        {"raw_bars": [], "truncated": False, "provider_gap": False},
                    )()

            hub_rb = _ConnectedStubHub([CID_MES, CID_MNQ])
            svc_rb = LiveFeedService(
                settings,
                auth,
                _RollbackRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub_rb),
                coordinator=coord,
                recovery_timeframes=("1m",),
            )
            await svc_rb.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            svc_rb._contracts[CID_MES].state = "LIVE"
            svc_rb._contracts[CID_MNQ].state = "LIVE"
            svc_rb._feed_state = "LIVE"
            await svc_rb.trigger_contract_recovery(CID_MES, now_utc=t_1814 + 120)
            assert svc_rb._contracts[CID_MES].state == "DEGRADED"
            assert svc_rb._contracts[CID_MNQ].state == "DEGRADED"
            assert svc_rb.feed_state == "DEGRADED"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_g4_round2_dirty_inventory_batch_journal_and_bounded_takeover(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression suite for G4 Round 2 findings (P1-01..P1-06, P2-01..P2-07):
    - Dirty startup fences newly activated contract absent from disk AND non-reconcilable
      partial Parquet ahead of watermark.
    - Queued/in-flight closes discarded on stop() block clean_shutdown.marker.
    - Synchronous overflow journal write under _journal_lock before returning.
    - Cached COMPLETE bars overlapping startup_pending_fences are refused (REST forced).
    - Ticks arriving during release check drain cleanly; blocked release stays RECOVERY_OWNED.
    - Global takeover bounds hung scoped recovery task under persist_drain_timeout_sec.
    - Coincident close group writes ALL entry_ids to close_intent_journal before 1st upsert.
    """
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    t_1816 = _et_ts(2026, 11, 10, 18, 16, 0)
    t_now = t_1816 + 10
    cid_mgc = "CON.F.US.MGC.Z26"

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        late_tick_grace_sec=0,
        signalr_recovery_queue_maxsize=1,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    try:
        # 1) Seed MES 1m clean + MES 5m partial Parquet ahead of 5m watermark (non-reconcilable!).
        key_mes_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
        key_mes_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
        await parquet.upsert_bars(
            key_mes_1m,
            [
                OHLCVBar(t_1814, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True),
                OHLCVBar(t_1815, 100.5, 102.0, 100.0, 101.5, 2.0, is_closed=True),
            ],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_mes_1m, t_1814, t_1816, status="COMPLETE")
        await sqlite.upsert_watermark(key_mes_1m, t_1814)

        t_1805 = _et_ts(2026, 11, 10, 18, 5, 0)
        t_1810 = _et_ts(2026, 11, 10, 18, 10, 0)
        await parquet.upsert_bars(
            key_mes_5m,
            [
                OHLCVBar(t_1805, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True),
                OHLCVBar(t_1810, 100.5, 102.0, 100.0, 101.5, 1.0, is_closed=False),
                OHLCVBar(t_1815, 101.5, 102.5, 101.0, 102.0, 1.0, is_closed=False),
            ],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.upsert_watermark(key_mes_5m, t_1805)

        rest_calls: list[tuple[str, int, int]] = []

        class _StrictRest:
            def __init__(self) -> None:
                self.fail_on: set[int] = set()

            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                rest_calls.append((str(kw["contract_id"]), s_ts, e_ts))
                if any(s_ts <= f < e_ts for f in self.fail_on):
                    raise RuntimeError("forced REST failure")
                bars = [
                    {"t": ts, "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.5, "v": 2.0}
                    for ts in range(s_ts - (s_ts % 60), min(e_ts, t_1816), 60)
                ]
                return type(
                    "R",
                    (),
                    {"raw_bars": bars, "truncated": False, "provider_gap": False},
                )()

        rest = _StrictRest()
        hub = _ConnectedStubHub([CID_MES, CID_MNQ])

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2b-r2")
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet,
                sqlite,
                aggregator=BarAggregator(timeframes=("1m", "5m")),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                persist_drain_timeout_sec=0.05,
                clock=lambda: t_now,
            )
            # Register MNQ with zero disk data BEFORE dirty startup -> fenced with unknown_floor!
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            await svc.run_startup_integrity_barrier(now_utc=t_now)

            mnq_fences = await sqlite.get_startup_pending_fences(
                key=StorageDatasetKey("topstepx", False, CID_MNQ, "1m")
            )
            assert any(f.reason == "unknown_floor" for f in mnq_fences)
            mes_5m_fences = await sqlite.get_startup_pending_fences(key=key_mes_5m)
            assert any(f.reason == "partial_parquet" for f in mes_5m_fences)
            assert (t_1815, t_1815 + 300) not in {(f.start_ts, f.end_ts) for f in mes_5m_fences}

            # Activating MGC after dirty startup immediately inserts unknown_floor fence too!
            await svc.set_active_contracts([CID_MES, CID_MNQ, cid_mgc], live_mode=False)
            mgc_fences = await sqlite.get_startup_pending_fences(
                key=StorageDatasetKey("topstepx", False, cid_mgc, "1m")
            )
            assert any(f.reason == "unknown_floor" for f in mgc_fences)

            # 2) Cached COMPLETE at t_1815 overlapping MES startup fence requires REST!
            rest.fail_on = {t_1815}
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert svc._contracts[CID_MES].state == "DEGRADED"
            assert svc._contracts[CID_MES].write_owner_mode == "RECOVERY_OWNED"
            assert await sqlite.get_startup_pending_fences(key=key_mes_1m)

            # 3) Ticks arriving mid-release drain cleanly before flipping LIVE!
            rest.fail_on = set()
            orig_can_release = svc._can_release_contract_to_live
            injected_mid_release = False

            async def _spy_can_release(cs: Any, **kw: Any) -> bool:
                nonlocal injected_mid_release
                ok = await orig_can_release(cs, **kw)
                if ok and cs.contract_id == CID_MNQ and not injected_mid_release:
                    injected_mid_release = True
                    svc.handle_hub_event(
                        SignalRTickEvent(
                            contract_id=CID_MNQ,
                            live_mode=False,
                            timestamp_utc_sec=t_1816 + 2,
                            price=200.0,
                            volume=1.0,
                            source_target="GatewayTrade",
                            received_monotonic=105.0,
                        )
                    )
                return ok

            monkeypatch.setattr(svc, "_can_release_contract_to_live", _spy_can_release)
            await svc.trigger_contract_recovery(CID_MNQ, now_utc=t_now)
            assert injected_mid_release is True
            assert svc._contracts[CID_MNQ].recovery_queue is not None
            assert svc._contracts[CID_MNQ].recovery_queue.empty() is True
            assert svc._contracts[CID_MNQ].state == "LIVE"
            assert svc._contracts[CID_MNQ].write_owner_mode == "LIVE"

            # 4) Sync write-ahead journal on recovery_queue overflow (even before yielding)!
            c_mnq = svc._contracts[CID_MNQ]
            c_mnq.write_owner_mode = "RECOVERY_OWNED"
            c_mnq.state = "DEGRADED"
            for idx, ts_val in enumerate((t_1816 + 3, t_1816 + 4)):
                svc.handle_hub_event(
                    SignalRTickEvent(
                        contract_id=CID_MNQ,
                        live_mode=False,
                        timestamp_utc_sec=ts_val,
                        price=201.0 + idx,
                        volume=1.0,
                        source_target="GatewayTrade",
                        received_monotonic=106.0 + idx,
                    )
                )
            # Synchronously persisted before any await!
            assert svc._journal_path.exists()
            assert svc._has_journal_entries_for_contract(CID_MNQ, False) is True
            await svc.flush_pending_tasks()

            # 5) Batch-level write-ahead journal: coincident (1m, 5m) close writes BOTH entry_ids
            # BEFORE the first ParquetStore.upsert_bars call executes!
            seen_batch_journal_keys: list[set[str]] = []
            orig_upsert = parquet.upsert_bars

            async def _spy_batch_upsert(key: StorageDatasetKey, bars: Any, **kw: Any) -> Any:
                raw = json.loads(svc._journal_path.read_text(encoding="utf-8"))
                seen_batch_journal_keys.append(set(raw["entries"].keys()))
                return await orig_upsert(key, bars, **kw)

            monkeypatch.setattr(parquet, "upsert_bars", _spy_batch_upsert)
            svc._parquet_mutations_blocked = False
            b_1m = OHLCVBar(t_1815 + 180, 100.0, 101.0, 99.0, 100.5, 1.0, is_closed=True)
            b_5m = OHLCVBar(t_1815, 100.0, 102.0, 99.0, 100.5, 5.0, is_closed=True)
            # Align closes: coincident 1m (18:19..18:20) and 5m (18:15..18:20).
            b_1m_coinc = OHLCVBar(
                t_1815 + 240, 100.0, 101.0, 99.0, 100.5, 1.0, is_closed=True
            )
            await svc._persist_and_signal_events(
                [
                    AggregatedBarEvent(CID_MNQ, False, "1m", b_1m_coinc, root_symbol="MNQ"),
                    AggregatedBarEvent(CID_MNQ, False, "5m", b_5m, root_symbol="MNQ"),
                ],
                now_utc=t_1815 + 310,
                broadcast=False,
                expected_gen=svc._generation,
                expected_contract_gen=c_mnq.generation,
                c_state=c_mnq,
            )
            assert len(seen_batch_journal_keys) == 2
            eid_1m = svc._journal_entry_id(
                StorageDatasetKey("topstepx", False, CID_MNQ, "1m"),
                t_1815 + 240,
                t_1815 + 300,
                global_gen=svc._generation,
                contract_gen=c_mnq.generation,
            )
            eid_5m = svc._journal_entry_id(
                StorageDatasetKey("topstepx", False, CID_MNQ, "5m"),
                t_1815,
                t_1815 + 300,
                global_gen=svc._generation,
                contract_gen=c_mnq.generation,
            )
            assert eid_1m in seen_batch_journal_keys[0]
            assert eid_5m in seen_batch_journal_keys[0]
            # 1m was retired after persisting, leaving only 5m during the 2nd upsert!
            assert eid_1m not in seen_batch_journal_keys[1]
            assert eid_5m in seen_batch_journal_keys[1]
            del b_1m

            # 6) Global takeover bounds hung scoped recovery task under persist_drain_timeout_sec!
            async def _hung_recovery() -> None:
                try:
                    await asyncio.sleep(10.0)
                except asyncio.CancelledError:
                    await asyncio.sleep(10.0)

            svc._contracts[CID_MES].recovery_task = asyncio.create_task(_hung_recovery())
            await asyncio.wait_for(svc.trigger_recovery(now_utc=t_now), timeout=1.0)
            assert svc._contracts[CID_MES].state == "DEGRADED"
            assert svc._contracts[CID_MES].write_owner_mode == "DRAINING_OLD"
            assert svc._contracts[CID_MES].last_error == "persist_drain_timeout"

            # 7) Discarding queued close on stop() blocks clean_shutdown.marker!
            svc._enqueue_contract_persist_events(
                c_mnq,
                [AggregatedBarEvent(CID_MNQ, False, "1m", b_1m_coinc, root_symbol="MNQ")],
                now_utc=t_1815 + 310,
                broadcast=False,
                expected_gen=svc._generation,
                expected_contract_gen=c_mnq.generation,
            )
            await svc.stop(write_clean_marker=True)
            assert not svc._clean_marker_path.exists()
            assert await svc.finalize_clean_shutdown_marker() is False
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_g4_round3_alerts_journal_drain_overflow_and_parquet_fence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: G4 Round 3 P1-001/P1-006/P1-007/P2-01/P2-04/P2-05/P2-07 invariants hold."""
    t_base = _et_ts(2026, 11, 10, 18, 0)
    t_now = t_base + 1200  # 18:20 ET

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=2,
        persist_drain_timeout_sec=0.05,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MES, CID_MNQ])

    class _OkRest:
        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            bars = [
                {
                    "t": datetime.fromtimestamp(ts, tz=_NY_TZ).isoformat(),
                    "o": 100.0,
                    "h": 102.0,
                    "l": 99.0,
                    "c": 101.0,
                    "v": 5.0,
                }
                for ts in range(s_ts - (s_ts % 60), e_ts, 60)
            ]
            return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()

    try:
        # 1) P1-007: ParquetStore.delete_bars_in_ranges re-checks fence_guard before replace.
        key_pg = StorageDatasetKey("topstepx", False, CID_MES, "5m")
        bogus_bar = OHLCVBar(t_base, 100.0, 105.0, 99.0, 104.0, 2.0, is_closed=True)
        await parquet.upsert_bars(key_pg, [bogus_bar], root_symbol="MES", now_utc=t_now)

        from app.storage import parquet_store as pq_mod

        allow_fence = [True]
        replace_called: list[bool] = []
        orig_write_table = pq_mod.pq.write_table
        orig_replace = pq_mod._atomic_replace_with_retry

        def _flip_after_write(*args: Any, **kwargs: Any) -> Any:
            res = orig_write_table(*args, **kwargs)
            allow_fence[0] = False
            return res

        def _spy_replace(*args: Any, **kwargs: Any) -> Any:
            replace_called.append(True)
            return orig_replace(*args, **kwargs)

        monkeypatch.setattr(pq_mod.pq, "write_table", _flip_after_write)
        monkeypatch.setattr(pq_mod, "_atomic_replace_with_retry", _spy_replace)
        deleted = await parquet.delete_bars_in_ranges(
            key_pg,
            [(t_base, t_base + 300)],
            root_symbol="MES",
            fence_guard=lambda: allow_fence[0],
        )
        monkeypatch.setattr(pq_mod.pq, "write_table", orig_write_table)
        monkeypatch.setattr(pq_mod, "_atomic_replace_with_retry", orig_replace)
        assert deleted == 0
        assert replace_called == []
        assert len(await parquet.read_bars(key_pg, include_provisional=True)) == 1

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r3-1")
            svc = LiveFeedService(
                settings,
                auth,
                _OkRest(),
                parquet,
                sqlite,
                aggregator=BarAggregator(timeframes=("1m", "5m")),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "5m"),
                persist_drain_timeout_sec=0.05,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            svc._transition_all_contracts("LIVE", broadcast=False)
            assert svc.is_contract_live_alerts_enabled(CID_MES) is True

            # 2) P1-006: Hub disconnect and CORRUPTED coverage block live alerts immediately.
            hub._connected = False
            assert svc.is_contract_live_alerts_enabled(CID_MES) is False
            hub._connected = True
            assert svc.is_contract_live_alerts_enabled(CID_MES) is True

            await sqlite.record_coverage(
                StorageDatasetKey("topstepx", False, CID_MES, "1m"),
                t_base,
                t_base + 60,
                status="CORRUPTED",
                quarantined_count=1,
            )
            assert svc.is_contract_live_alerts_enabled(CID_MES) is False
            key_1m_mes = StorageDatasetKey("topstepx", False, CID_MES, "1m")
            f_seq = await sqlite.begin_paired_repair(key_1m_mes, t_base, t_base + 60)
            assert await sqlite.commit_paired_repair(
                key_1m_mes, t_base, t_base + 60, fence_seq=f_seq, parquet_write=None
            )
            assert svc.is_contract_live_alerts_enabled(CID_MES) is True

            # 3) P2-07: recovery_queue overflow records ALL self._recovery_timeframes.
            c_mnq = svc._contracts[CID_MNQ]
            c_mnq.state = "DEGRADED"
            c_mnq.write_owner_mode = "RECOVERY_OWNED"
            for idx in range(4):
                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MNQ,
                        False,
                        t_base + 120 + idx,
                        200.0 + idx,
                        1.0,
                        "GatewayTrade",
                        10.0 + idx,
                    )
                )
            await svc.flush_pending_tasks()
            assert "1m" in c_mnq.affected_intervals and "5m" in c_mnq.affected_intervals
            assert any(e["timeframe"] == "5m" for e in svc._journal_entries.values())
            cov_mnq_5m = await sqlite.get_coverage_intervals(
                StorageDatasetKey("topstepx", False, CID_MNQ, "5m")
            )
            assert any(r.status == "CORRUPTED" for r in cov_mnq_5m)

            # 4) P1-001 & P2-01: DRAINING_OLD blocks write fence and skips tick replay.
            c_mes = svc._contracts[CID_MES]
            c_mes.write_owner_mode = "DRAINING_OLD"
            fence = svc._make_write_fence_guard(
                expected_gen=svc._generation,
                c_state=c_mes,
                expected_contract_gen=c_mes.generation,
            )
            assert fence() is False

            replayed_cids: list[str] = []
            orig_process_tick = svc._process_live_tick

            async def _spy_process_tick(evt: SignalRTickEvent, **kw: Any) -> Any:
                replayed_cids.append(evt.contract_id)
                return await orig_process_tick(evt, **kw)

            monkeypatch.setattr(svc, "_process_live_tick", _spy_process_tick)

            async def _hung_writer() -> None:
                try:
                    await asyncio.sleep(10.0)
                except asyncio.CancelledError:
                    await asyncio.sleep(10.0)

            hung_task = asyncio.create_task(_hung_writer())
            c_mes.recovery_task = hung_task
            await asyncio.sleep(0)
            c_mes.state = "DEGRADED"
            svc._ensure_contract_recovery_queue(c_mes).put_nowait(
                SignalRTickEvent(CID_MES, False, t_now + 2, 101.0, 1.0, "GatewayTrade", 20.0)
            )
            await asyncio.wait_for(svc.trigger_recovery(now_utc=t_now), timeout=1.0)
            assert c_mes.write_owner_mode == "DRAINING_OLD"
            assert CID_MES not in replayed_cids
            assert c_mes.recovery_queue is not None and not c_mes.recovery_queue.empty()
            c_mes.write_owner_mode = "LIVE"
            hung_task.cancel()

            # 5) P2-05: Global rollback cancellation preserves pending closes into affected.
            closed_1m = OHLCVBar(t_base + 180, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True)
            svc._global_live_persist_queue.append(
                svc._make_persist_item(
                    AggregatedBarEvent(CID_MES, False, "1m", closed_1m, root_symbol="MES"),
                    now_utc=t_now,
                    broadcast=False,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_mes.generation,
                )
                if hasattr(svc, "_make_persist_item")
                else type(
                    "QItem",
                    (),
                    {
                        "bar_evt": AggregatedBarEvent(
                            CID_MES, False, "1m", closed_1m, root_symbol="MES"
                        ),
                        "now_utc": t_now,
                        "broadcast": False,
                        "expected_gen": svc._generation,
                        "expected_contract_gen": c_mes.generation,
                    },
                )()
            )
            c_mes.affected_intervals.clear()
            c_mes.unhealed_gap_starts.clear()
            svc._bump_generation_and_cancel_live_tasks()
            assert (t_base + 180, t_base + 240) in c_mes.affected_intervals["1m"]
            assert c_mes.unhealed_gap_starts["1m"] == t_base + 180

            # 6) P2-04: Journal unlink OSError propagates, latches unhealthy, preserves memory.
            key_j = StorageDatasetKey("topstepx", False, CID_MES, "1m")
            svc._journal_entries.clear()
            if svc._journal_path.exists():
                svc._journal_path.unlink()
            await svc._journal_merge_entries(
                key_j,
                [(t_base + 240, t_base + 300)],
                root_symbol="MES",
                global_gen=svc._generation,
                contract_gen=c_mes.generation,
            )
            orig_unlink = Path.unlink

            def _fail_journal_unlink(self_path: Path, *args: Any, **kwargs: Any) -> None:
                if self_path == svc._journal_path:
                    raise OSError("disk unlink denied")
                orig_unlink(self_path, *args, **kwargs)

            monkeypatch.setattr(Path, "unlink", _fail_journal_unlink)
            with pytest.raises(OSError, match="disk unlink denied"):
                await svc._journal_retire_resolved_for_stream(key_j, [(t_base + 240, t_base + 300)])
            monkeypatch.setattr(Path, "unlink", orig_unlink)
            assert svc.is_storage_unhealthy is True
            assert svc._parquet_mutations_blocked is True
            assert bool(svc._journal_entries) is True
            assert await svc.finalize_clean_shutdown_marker() is False
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_g4_round3_journal_first_htf_pgap_delete_inventory_and_scanner_rest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: G4 Round 3 P1-002/P1-003/P1-004/P2-02/P2-03 invariants hold."""
    t_day = _et_ts(2026, 11, 10, 18, 0)
    t_now = t_day + 2700  # 18:45 ET (gap at 18:00..18:05 is >= 900s old!)

    # 1) P1-003 & P2-03: run_startup_integrity_barrier keeps non-reconcilable datasets.
    settings1 = Settings(data_dir=tmp_path / "d1", signalr_enabled=True)
    sqlite1 = SqliteStore(tmp_path / "m1.db")
    sqlite1.initialize()
    parquet1 = ParquetStore(settings1.data_dir, sqlite_store=sqlite1)
    key_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
    key_15m_omitted = StorageDatasetKey("topstepx", False, CID_MNQ, "15m")
    try:
        await sqlite1.record_coverage(key_5m, t_day, t_day + 300, status="COMPLETE")
        await sqlite1.upsert_watermark(key_15m_omitted, t_day)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth1 = TopstepAuthService(settings1, client)
            await auth1.login("alice", "k1")
            svc1 = LiveFeedService(
                settings1,
                auth1,
                object(),
                parquet1,
                sqlite1,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            dirty = await svc1.run_startup_integrity_barrier(now_utc=t_now)
            assert dirty is True
            f_5m = await sqlite1.get_startup_pending_fences(key=key_5m)
            f_15m = await sqlite1.get_startup_pending_fences(key=key_15m_omitted)
            assert any(r.reason == "unknown_floor" for r in f_5m)
            assert any(r.reason == "omitted_tail" and r.start_ts == t_day + 900 for r in f_15m)
    finally:
        sqlite1.close()

    # 2) P1-002 & P1-004: journal-first retirement & HTF Parquet deletion on PROVIDER_GAP.
    settings2 = Settings(data_dir=tmp_path / "d2", signalr_enabled=True)
    sqlite2 = SqliteStore(tmp_path / "m2.db")
    sqlite2.initialize()
    coord2 = _StoragePublicationCoordinator()
    parquet2 = ParquetStore(settings2.data_dir, sqlite_store=sqlite2, coordinator=coord2)
    hub2 = _ConnectedStubHub([CID_MES])

    class _Gap5mRest:
        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            # Gap in [t_day, t_day+300) (>=900s before t_now), complete bars afterwards!
            bars = [
                {
                    "t": datetime.fromtimestamp(ts, tz=_NY_TZ).isoformat(),
                    "o": 100.0,
                    "h": 101.0,
                    "l": 99.0,
                    "c": 100.5,
                    "v": 2.0,
                }
                for ts in range(max(t_day + 300, s_ts - (s_ts % 60)), e_ts, 60)
            ]
            return type(
                "R",
                (),
                {"raw_bars": bars, "truncated": False, "provider_gap": False},
            )()

    try:
        # Seed stale bogus 5m bar in Parquet inside the qualified old PROVIDER_GAP bucket!
        await parquet2.upsert_bars(
            key_5m,
            [OHLCVBar(t_day, 5000.0, 5010.0, 4990.0, 5005.0, 9.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite2.upsert_watermark(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"), t_day
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth2 = TopstepAuthService(settings2, client)
            await auth2.login("alice", "k2")
            svc2 = LiveFeedService(
                settings2,
                auth2,
                _Gap5mRest(),
                parquet2,
                sqlite2,
                aggregator=BarAggregator(timeframes=("1m", "5m")),
                signalr_hub=cast(Any, hub2),
                coordinator=coord2,
                recovery_timeframes=("1m", "5m"),
                clock=lambda: t_now,
            )
            await svc2.set_active_contracts([CID_MES], live_mode=False)
            await sqlite2.add_startup_pending_fences(key_5m, [(t_day, t_day + 600, "omitted")])
            await svc2._journal_merge_entries(key_5m, [(t_day, t_day + 600)], root_symbol="MES")

            call_order: list[str] = []
            orig_j_retire = svc2._journal_retire_resolved_for_stream
            orig_fence_rm = sqlite2.remove_startup_pending_fence_intervals

            async def _spy_j_retire(key: StorageDatasetKey, spans: Any, **kw: Any) -> int:
                if key == key_5m:
                    call_order.append("journal_retire")
                return await orig_j_retire(key, spans, **kw)

            async def _spy_fence_rm(key: StorageDatasetKey, spans: Any, **kw: Any) -> int:
                if key == key_5m:
                    call_order.append("fence_remove")
                return await orig_fence_rm(key, spans, **kw)

            monkeypatch.setattr(svc2, "_journal_retire_resolved_for_stream", _spy_j_retire)
            monkeypatch.setattr(sqlite2, "remove_startup_pending_fence_intervals", _spy_fence_rm)

            await svc2.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert call_order == ["journal_retire", "fence_remove"]
            bars_5m = await parquet2.read_bars(key_5m, start_ts=t_day, end_ts=t_day + 299)
            assert bars_5m == []

            # If journal retirement raises, startup_pending_fences must remain intact!
            await sqlite2.add_startup_pending_fences(
                key_5m, [(t_day + 600, t_day + 900, "omitted")]
            )
            await svc2._journal_merge_entries(
                key_5m, [(t_day + 600, t_day + 900)], root_symbol="MES"
            )

            async def _fail_j_retire(key: StorageDatasetKey, spans: Any, **kw: Any) -> int:
                raise OSError("journal busy")

            monkeypatch.setattr(svc2, "_journal_retire_resolved_for_stream", _fail_j_retire)
            await svc2.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert await sqlite2.get_startup_pending_fences(key=key_5m)
    finally:
        sqlite2.close()

    # 3) P2-02: _bootstrap_scanner_15m_history forces REST check on contested COMPLETE 15m spans.
    settings3 = Settings(data_dir=tmp_path / "d3", signalr_enabled=True)
    sqlite3 = SqliteStore(tmp_path / "m3.db")
    sqlite3.initialize()
    coord3 = _StoragePublicationCoordinator()
    parquet3 = ParquetStore(settings3.data_dir, sqlite_store=sqlite3, coordinator=coord3)
    hub3 = _ConnectedStubHub([CID_MES])
    key_15m_mes = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    t_scan_now = t_day + 7 * 86400
    boot_start = bucket_open_utc(t_scan_now - 3 * 86400, "405m")
    closed_15m_end = latest_closed_bucket_end_utc(t_scan_now, "15m", root_symbol="MES")
    rest_15m_calls: list[tuple[int, int]] = []

    class _ScannerRest:
        def redaction_scope(self) -> Any:
            return contextlib.nullcontext()

        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            rest_15m_calls.append((s_ts, e_ts))
            bars = [
                {
                    "t": datetime.fromtimestamp(ts, tz=_NY_TZ).isoformat(),
                    "o": 6000.0,
                    "h": 6005.0,
                    "l": 5995.0,
                    "c": 6002.0,
                    "v": 10.0,
                }
                for ts in range(s_ts - (s_ts % 900), e_ts, 900)
                if has_open_session_in_range(ts, ts + 900, root_symbol="MES")
            ]
            return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()

    try:
        seed_15m = [
            OHLCVBar(ts, 6000.0, 6005.0, 5995.0, 6002.0, 10.0, is_closed=True)
            for ts in range(boot_start, closed_15m_end, 900)
            if has_open_session_in_range(ts, ts + 900, root_symbol="MES")
        ]
        await parquet3.upsert_bars(key_15m_mes, seed_15m, root_symbol="MES", now_utc=t_scan_now)
        # Mark entire [boot_start, closed_15m_end) COMPLETE in SQLite BEFORE bootstrap!
        await sqlite3.record_coverage(key_15m_mes, boot_start, closed_15m_end, status="COMPLETE")
        contested_start = closed_15m_end - 900
        await sqlite3.add_startup_pending_fences(
            key_15m_mes, [(contested_start, closed_15m_end, "journal_close_intent")]
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth3 = TopstepAuthService(settings3, client)
            await auth3.login("alice", "k3")
            rest3 = cast(Any, _ScannerRest())
            hist3 = HistoryBackfillService(settings3, rest3, parquet3, sqlite3)
            svc3 = LiveFeedService(
                settings3,
                auth3,
                rest3,
                parquet3,
                sqlite3,
                history_service=hist3,
                signalr_hub=cast(Any, hub3),
                coordinator=coord3,
                recovery_timeframes=("1m",),
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=3,
                clock=lambda: t_scan_now,
            )
            svc3._running = True
            await svc3.set_active_contracts([CID_MES], live_mode=False)
            await svc3._journal_merge_entries(
                key_15m_mes, [(contested_start, closed_15m_end)], root_symbol="MES"
            )
            ready = await svc3._bootstrap_scanner_15m_history(
                cid=CID_MES,
                c_state=svc3._contracts[CID_MES],
                eff_now=t_scan_now,
                expected_gen=svc3._generation,
                expected_scanner_gen=svc3._scanner_generation,
            )
            assert ready is True
            assert any(
                s <= contested_start and e >= closed_15m_end for s, e in rest_15m_calls
            )
            assert await sqlite3.get_startup_pending_fences(key=key_15m_mes) == []
            assert not svc3._journal_entries_for_stream(key_15m_mes)
    finally:
        sqlite3.close()


@pytest.mark.asyncio
async def test_g4_closeout_round2_scanner_partial_gap_fence_abort_and_pgap_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: G4 Closeout Round 2 P1-01, P1-02, and P2-02 Scanner 15m invariants hold."""
    t_day = _et_ts(2026, 11, 10, 18, 0)
    t_scan_now = t_day + 7 * 86400 + 7200  # 20:00 ET (active open session)
    closed_15m_end = latest_closed_bucket_end_utc(t_scan_now, "15m", root_symbol="MES")
    missing_bucket = closed_15m_end - 2700  # >= 900s before closed_15m_end (Outcome 2 eligible)
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")

    # 1) P1-01 & P2-02: Partial REST response splits COMPLETE vs PROVIDER_GAP (not COMPLETE!),
    #    deletes preexisting bogus 15m Parquet bar in qualified PROVIDER_GAP before retirement,
    #    and truncated partial REST marks missing buckets TRUNCATED without retiring fences.
    settings1 = Settings(data_dir=tmp_path / "d1", signalr_enabled=True)
    sqlite1 = SqliteStore(tmp_path / "m1.db")
    sqlite1.initialize()
    coord1 = _StoragePublicationCoordinator()
    parquet1 = ParquetStore(settings1.data_dir, sqlite_store=sqlite1, coordinator=coord1)
    hub1 = _ConnectedStubHub([CID_MES])

    class _Partial15mRest:
        def __init__(self) -> None:
            self.truncated = False

        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            bars = [
                {
                    "t": datetime.fromtimestamp(ts, tz=_NY_TZ).isoformat(),
                    "o": 6000.0,
                    "h": 6005.0,
                    "l": 5995.0,
                    "c": 6002.0,
                    "v": 10.0,
                }
                for ts in range(s_ts - (s_ts % 900), e_ts, 900)
                if has_open_session_in_range(ts, ts + 900, root_symbol="MES")
                and ts != missing_bucket
            ]
            return type(
                "R",
                (),
                {"raw_bars": bars, "truncated": self.truncated, "provider_gap": False},
            )()

    rest1 = _Partial15mRest()
    try:
        bogus_15m = OHLCVBar(missing_bucket, 5000.0, 5010.0, 4990.0, 5005.0, 9.0, is_closed=True)
        await parquet1.upsert_bars(key_15m, [bogus_15m], root_symbol="MES", now_utc=t_scan_now)
        await sqlite1.add_startup_pending_fences(
            key_15m, [(missing_bucket, missing_bucket + 900, "omitted_tail")]
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth1 = TopstepAuthService(settings1, client)
            await auth1.login("alice", "k-r2-1")
            svc1 = LiveFeedService(
                settings1,
                auth1,
                rest1,
                parquet1,
                sqlite1,
                signalr_hub=cast(Any, hub1),
                coordinator=coord1,
                recovery_timeframes=("1m",),
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=3,
                clock=lambda: t_scan_now,
            )
            svc1._running = True
            await svc1.set_active_contracts([CID_MES], live_mode=False)
            await svc1._journal_merge_entries(
                key_15m, [(missing_bucket, missing_bucket + 900)], root_symbol="MES"
            )
            ready = await svc1._bootstrap_scanner_15m_history(
                cid=CID_MES,
                c_state=svc1._contracts[CID_MES],
                eff_now=t_scan_now,
                expected_gen=svc1._generation,
                expected_scanner_gen=svc1._scanner_generation,
            )
            assert ready is True
            cov_rows = await sqlite1.get_coverage_intervals(key_15m)
            assert any(
                r.status == "PROVIDER_GAP"
                and r.start_ts <= missing_bucket
                and r.end_ts >= missing_bucket + 900
                for r in cov_rows
            )
            assert not any(
                r.status == "COMPLETE"
                and r.start_ts < missing_bucket + 900
                and r.end_ts > missing_bucket
                for r in cov_rows
            )
            # Outcome 2 deleted bogus partial local 15m bar before retiring journal/fence!
            assert (
                await parquet1.read_bars(
                    key_15m, start_ts=missing_bucket, end_ts=missing_bucket + 899
                )
                == []
            )
            assert await sqlite1.get_startup_pending_fences(key=key_15m) == []
            assert not svc1._journal_entries_for_stream(key_15m)

        # Truncated partial response marks missing bucket TRUNCATED and keeps fences unresolved.
        sqlite_tr = SqliteStore(tmp_path / "m1_trunc.db")
        sqlite_tr.initialize()
        try:
            parquet_tr = ParquetStore(
                tmp_path / "d1_trunc", sqlite_store=sqlite_tr, coordinator=coord1
            )
            rest1.truncated = True
            await sqlite_tr.add_startup_pending_fences(
                key_15m, [(missing_bucket, missing_bucket + 900, "omitted_tail")]
            )
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
                auth_tr = TopstepAuthService(settings1, client)
                await auth_tr.login("alice", "k-r2-tr")
                svc_tr = LiveFeedService(
                    settings1,
                    auth_tr,
                    rest1,
                    parquet_tr,
                    sqlite_tr,
                    signalr_hub=cast(Any, hub1),
                    coordinator=coord1,
                    recovery_timeframes=("1m",),
                    scanner_enabled=True,
                    scanner_symbols=("MES",),
                    scanner_bootstrap_days=3,
                    clock=lambda: t_scan_now,
                )
                svc_tr._running = True
                await svc_tr.set_active_contracts([CID_MES], live_mode=False)
                await svc_tr._bootstrap_scanner_15m_history(
                    cid=CID_MES,
                    c_state=svc_tr._contracts[CID_MES],
                    eff_now=t_scan_now,
                    expected_gen=svc_tr._generation,
                    expected_scanner_gen=svc_tr._scanner_generation,
                )
                cov_tr = await sqlite_tr.get_coverage_intervals(key_15m)
                assert any(
                    r.status == "TRUNCATED"
                    and r.start_ts <= missing_bucket
                    and r.end_ts >= missing_bucket + 900
                    for r in cov_tr
                )
                assert await sqlite_tr.get_startup_pending_fences(key=key_15m)
        finally:
            sqlite_tr.close()
    finally:
        sqlite1.close()

    # 2) P1-02: Stale Scanner 15m write aborts cleanly on DRAINING_OLD / contract gen bump!
    settings2 = Settings(data_dir=tmp_path / "d2", signalr_enabled=True)
    sqlite2 = SqliteStore(tmp_path / "m2.db")
    sqlite2.initialize()
    coord2 = _StoragePublicationCoordinator()
    parquet2 = ParquetStore(settings2.data_dir, sqlite_store=sqlite2, coordinator=coord2)
    hub2 = _ConnectedStubHub([CID_MES])
    rest1.truncated = False
    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth2 = TopstepAuthService(settings2, client)
            await auth2.login("alice", "k-r2-2")
            svc2 = LiveFeedService(
                settings2,
                auth2,
                rest1,
                parquet2,
                sqlite2,
                signalr_hub=cast(Any, hub2),
                coordinator=coord2,
                recovery_timeframes=("1m",),
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=3,
                clock=lambda: t_scan_now,
            )
            svc2._running = True
            await svc2.set_active_contracts([CID_MES], live_mode=False)
            c_mes2 = svc2._contracts[CID_MES]
            orig_upsert = parquet2.upsert_bars
            upsert_calls = 0

            async def _bump_during_upsert(*args: Any, **kwargs: Any) -> Any:
                nonlocal upsert_calls
                upsert_calls += 1
                res = await orig_upsert(*args, **kwargs)
                c_mes2.write_owner_mode = "DRAINING_OLD"
                return res

            monkeypatch.setattr(parquet2, "upsert_bars", _bump_during_upsert)
            with pytest.raises(_StaleGenerationAbort):
                await svc2._fetch_and_commit_scanner_15m_ranges(
                    cid=CID_MES,
                    key_15m=key_15m,
                    c_state=c_mes2,
                    ranges=[(closed_15m_end - 900, closed_15m_end)],
                    eff_now=t_scan_now,
                    expected_gen=svc2._generation,
                    expected_scanner_gen=svc2._scanner_generation,
                    expected_contract_gen=c_mes2.generation,
                )
            assert upsert_calls == 1
            # Coverage must NOT have flipped COMPLETE after post_parquet_hook aborted!
            assert not any(
                r.status == "COMPLETE" for r in await sqlite2.get_coverage_intervals(key_15m)
            )
    finally:
        sqlite2.close()


@pytest.mark.asyncio
async def test_g4_closeout_round3_journal_scanner_drain_and_parquet_race(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: G4 Closeout Round 3 invariants P1-001..P1-005 & P2-001..P2-005 hold."""
    t_day = _et_ts(2026, 11, 10, 18, 0)
    t_now = t_day + 2700  # 18:45 ET
    key_mes_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_mes_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")

    settings = Settings(
        data_dir=tmp_path / "d1",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=1,
    )
    sqlite = SqliteStore(tmp_path / "m1.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MES, CID_MNQ])

    class _OkRest:
        async def retrieve_bars_paginated(self, **kw: Any) -> Any:
            s_ts = int(kw["start_ts"])
            e_ts = int(kw["end_ts"])
            bars = [
                {
                    "t": datetime.fromtimestamp(ts, tz=_NY_TZ).isoformat(),
                    "o": 100.0,
                    "h": 101.0,
                    "l": 99.0,
                    "c": 100.5,
                    "v": 2.0,
                }
                for ts in range(s_ts - (s_ts % 60), e_ts, 60)
                if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
            ]
            return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()

    try:
        # 1) P1-001: ParquetStore.delete_bars_in_ranges skips newly committed COMPLETE spans.
        bar_keep = OHLCVBar(t_day, 100.0, 102.0, 99.0, 101.0, 5.0, is_closed=True)
        await parquet.upsert_bars(key_mes_5m, [bar_keep], root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_mes_5m, t_day, t_day + 300, status="COMPLETE")
        deleted_comp = await parquet.delete_bars_in_ranges(
            key_mes_5m, [(t_day, t_day + 300)], root_symbol="MES"
        )
        assert deleted_comp == 0
        assert len(await parquet.read_bars(key_mes_5m, start_ts=t_day, end_ts=t_day + 299)) == 1

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "k-r3-all")
            svc = LiveFeedService(
                settings,
                auth,
                _OkRest(),
                parquet,
                sqlite,
                aggregator=BarAggregator(timeframes=("1m", "5m")),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "5m"),
                persist_drain_timeout_sec=0.05,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)

            # 2) P2-004: Strict bool validation on live_mode & created_at_utc in journal parser.
            svc._journal_path.parent.mkdir(parents=True, exist_ok=True)
            svc._journal_path.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "entries": {
                            "bad-live": {
                                "contract_id": CID_MES,
                                "live_mode": "false",
                                "timeframe": "1m",
                                "interval_start": t_day,
                                "interval_end": t_day + 60,
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            entries_bad, err_bad = svc._journal_read_from_disk_locked()
            assert err_bad is True and entries_bad == {}
            svc._journal_path.unlink(missing_ok=True)

            # 3) P2-002: allowed_entry_ids preserves newer journal entries added after snapshot.
            old_ids = await svc._journal_merge_entries(
                key_mes_1m, [(t_day, t_day + 60)], root_symbol="MES", global_gen=1, contract_gen=0
            )
            new_ids = await svc._journal_merge_entries(
                key_mes_1m, [(t_day, t_day + 60)], root_symbol="MES", global_gen=2, contract_gen=0
            )
            retired_cnt = await svc._journal_retire_resolved_for_stream(
                key_mes_1m,
                [(t_day, t_day + 60)],
                allowed_entry_ids=frozenset(old_ids),
            )
            assert retired_cnt == 1
            assert set(svc._journal_entries.keys()) == set(new_ids)
            await svc._journal_retire_entries(new_ids)

            # 4) P2-005 + P1-006: Rapid overflow ticks coalesce into a single CORRUPTED task
            # and immediately broadcast the new local_overflowed health state with monotonic seq.
            c_mes = svc._contracts[CID_MES]
            c_mes.state = "DEGRADED"
            c_mes.write_owner_mode = "RECOVERY_OWNED"
            ovf_broadcaster = WsBroadcaster()
            published_ovf: list[dict[str, Any]] = []
            orig_ovf_pub = ovf_broadcaster.publish_feed_status

            def _spy_ovf_status(payload: dict[str, Any]) -> None:
                published_ovf.append(dict(payload))
                orig_ovf_pub(payload)

            cast(Any, ovf_broadcaster).publish_feed_status = _spy_ovf_status
            prev_broadcaster = svc._broadcaster
            svc._broadcaster = ovf_broadcaster
            seq_before_ovf = svc.get_status_snapshot()["status_seq"]
            spawned = 0
            orig_ovf = svc._persist_contract_overflow_corrupted_and_journal

            async def _spy_ovf(*args: Any, **kwargs: Any) -> Any:
                nonlocal spawned
                spawned += 1
                return await orig_ovf(*args, **kwargs)

            monkeypatch.setattr(svc, "_persist_contract_overflow_corrupted_and_journal", _spy_ovf)
            try:
                for idx in range(5):
                    svc.handle_hub_event(
                        SignalRTickEvent(
                            CID_MES,
                            False,
                            t_day + 610 + idx,
                            101.0 + idx,
                            1.0,
                            "GatewayTrade",
                            10.0 + idx,
                        )
                    )
                snap_after_ovf = svc.get_status_snapshot()
                assert snap_after_ovf["status_seq"] > seq_before_ovf
                assert snap_after_ovf["contracts"][CID_MES]["local_overflowed"] is True
                assert any(
                    p["status_seq"] == snap_after_ovf["status_seq"]
                    and p["contracts"][CID_MES]["local_overflowed"] is True
                    for p in published_ovf
                )
                await svc.flush_pending_tasks()
                assert spawned == 1
            finally:
                svc._broadcaster = prev_broadcaster
                monkeypatch.setattr(
                    svc, "_persist_contract_overflow_corrupted_and_journal", orig_ovf
                )
            c_mes.affected_intervals.clear()
            c_mes.unhealed_gap_starts.clear()
            c_mes.unhealed_gap_buckets.clear()
            c_mes.local_overflowed = False

            # 5) P1-002: _run_contract_recovery_impl bounds _corrupt_commit_tasks under deadline.
            async def _hung_corrupt() -> None:
                await asyncio.sleep(10.0)

            hung_c = asyncio.create_task(_hung_corrupt())
            svc._corrupt_commit_tasks.add(hung_c)
            await asyncio.sleep(0)
            await asyncio.wait_for(
                svc.trigger_contract_recovery(CID_MES, now_utc=t_now), timeout=1.0
            )
            assert c_mes.state == "DEGRADED"
            assert c_mes.write_owner_mode == "DRAINING_OLD"
            assert c_mes.last_error == "persist_drain_timeout"
            svc._corrupt_commit_tasks.discard(hung_c)
            hung_c.cancel()
            c_mes.write_owner_mode = "LIVE"

            # 6) P1-004: Global recovery flushes legacy _recovery_queue into c_state.recovery_queue.
            async def _hung_rec_task() -> None:
                try:
                    await asyncio.sleep(10.0)
                except asyncio.CancelledError:
                    await asyncio.sleep(10.0)

            c_mnq = svc._contracts[CID_MNQ]
            svc._recovery_queue.put_nowait(
                SignalRTickEvent(CID_MES, False, t_now + 2, 102.0, 1.0, "GatewayTrade", 30.0)
            )
            hung_rec = asyncio.create_task(_hung_rec_task())
            c_mes.recovery_task = hung_rec
            await asyncio.sleep(0)
            await asyncio.wait_for(svc.trigger_recovery(now_utc=t_now), timeout=1.0)
            assert c_mes.write_owner_mode == "DRAINING_OLD"
            assert svc._recovery_queue.empty() is True
            assert c_mes.recovery_queue is not None and not c_mes.recovery_queue.empty()
            hung_rec.cancel()
            c_mes.write_owner_mode = "LIVE"
            c_mnq.state = "LIVE"
            c_mnq.write_owner_mode = "LIVE"

            # 7) P2-003: Unclean HTF inside _recover_higher_timeframes_from_1m keeps fence/journal.
            await sqlite.add_startup_pending_fences(key_mes_5m, [(t_day, t_day + 300, "omitted")])
            await svc._journal_merge_entries(
                key_mes_5m, [(t_day, t_day + 300)], root_symbol="MES"
            )
            with svc._forming_lock:
                recon_empty = type(
                    "Recon",
                    (),
                    {"closed_bars": [], "open_bar": None, "rejected_bars": []},
                )()
            await svc._recover_higher_timeframes_from_1m(
                cid=CID_MES,
                c_state=c_mes,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_mes.generation,
                backfill_start_1m=t_day,
                recon_1m=recon_empty,
                higher_tfs=["5m"],
                had_1m_gap=True,
                non_blocking_1m_gap_spans=(),
            )
            assert await sqlite.get_startup_pending_fences(key=key_mes_5m)
            assert svc._journal_entries_for_stream(key_mes_5m)
            await sqlite.clear_startup_pending_fences()
            await svc._journal_retire_entries(list(svc._journal_entries.keys()))

            # 8) P1-005: Scanner needs_bootstrap scopes recovery ONLY to scanner contract.
            svc._running = True
            svc._scanner_enabled = True
            assert svc._auth.is_connected is True
            c_mnq.state = "LIVE"
            c_mnq.write_owner_mode = "LIVE"
            c_mes.scanner_bootstrapped = False
            prev_global_gen = svc._generation
            launched_cids: list[str] = []

            def _spy_batch(targets: Any) -> Any:
                launched_cids.extend(t.contract_id for t in targets)
                return None

            monkeypatch.setattr(svc, "_launch_degraded_batch_recovery", _spy_batch)
            svc._scanner_contracts = {CID_MES: "MES"}
            resolved_sc = {CID_MES: "MES"}
            with monkeypatch.context() as mp:
                mp.setattr(
                    svc,
                    "_resolve_scanner_contracts_map",
                    lambda *a, **kw: asyncio.sleep(0, result=(resolved_sc, {})),
                )
                await svc.resolve_and_register_scanner_contracts(live_mode=False)
            assert launched_cids == [CID_MES]
            assert svc._generation == prev_global_gen
            assert c_mnq.state == "LIVE"

        # 9) P1-003: Rollback global persist worker timeout marks affected contracts DRAINING_OLD.
        settings_rb = Settings(
            data_dir=tmp_path / "d_rb",
            signalr_enabled=True,
            per_contract_recovery_enabled=False,
        )
        sqlite_rb = SqliteStore(tmp_path / "m_rb.db")
        sqlite_rb.initialize()
        try:
            parquet_rb = ParquetStore(settings_rb.data_dir, sqlite_store=sqlite_rb)
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client_rb:
                auth_rb = TopstepAuthService(settings_rb, client_rb)
                await auth_rb.login("alice", "k-rb")
                svc_rb = LiveFeedService(
                    settings_rb,
                    auth_rb,
                    _OkRest(),
                    parquet_rb,
                    sqlite_rb,
                    signalr_hub=cast(Any, hub),
                    recovery_timeframes=("1m",),
                    persist_drain_timeout_sec=0.05,
                    clock=lambda: t_now,
                )
                await svc_rb.set_active_contracts([CID_MES], live_mode=False)

                stop_hung = asyncio.Event()

                async def _hung_global_pw() -> None:
                    while not stop_hung.is_set():
                        try:
                            await asyncio.wait_for(stop_hung.wait(), timeout=10.0)
                        except asyncio.CancelledError:
                            continue

                hung_g = asyncio.create_task(_hung_global_pw())
                svc_rb._global_live_persist_worker_task = hung_g
                await asyncio.sleep(0)
                await asyncio.wait_for(svc_rb.trigger_recovery(now_utc=t_now), timeout=1.0)
                assert svc_rb._contracts[CID_MES].state == "DEGRADED"
                assert svc_rb._contracts[CID_MES].write_owner_mode == "DRAINING_OLD"
                assert svc_rb._contracts[CID_MES].last_error == "persist_drain_timeout"
                stop_hung.set()
                await hung_g
        finally:
            sqlite_rb.close()

        # 10) P2-001: Scanner bootstrap leaves pre-bootstrap PROVIDER_GAP untouched.
        settings_p201 = Settings(data_dir=tmp_path / "d_p201", signalr_enabled=True)
        sqlite_p201 = SqliteStore(tmp_path / "m_p201.db")
        sqlite_p201.initialize()
        try:
            parquet_p201 = ParquetStore(settings_p201.data_dir, sqlite_store=sqlite_p201)
            t_scan_now = t_day + 7 * 86400 + 7200
            boot_start = bucket_open_utc(t_scan_now - 3 * 86400, "405m")
            closed_15m_end = latest_closed_bucket_end_utc(
                t_scan_now, "15m", root_symbol="MES"
            )
            old_gap_start = boot_start - 1800
            old_gap_end = boot_start - 900
            key_15m_p = StorageDatasetKey("topstepx", False, CID_MES, "15m")
            await parquet_p201.upsert_bars(
                key_15m_p,
                [OHLCVBar(old_gap_start, 5000.0, 5010.0, 4990.0, 5005.0, 9.0, is_closed=True)],
                root_symbol="MES",
                now_utc=t_scan_now,
            )
            await sqlite_p201.record_coverage(
                key_15m_p, old_gap_start, old_gap_end, status="PROVIDER_GAP", provider_gap=True
            )
            await sqlite_p201.add_startup_pending_fences(
                key_15m_p, [(old_gap_start, old_gap_end, "omitted")]
            )
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client_p:
                auth_p = TopstepAuthService(settings_p201, client_p)
                await auth_p.login("alice", "k-p201")
                svc_p = LiveFeedService(
                    settings_p201,
                    auth_p,
                    _OkRest(),
                    parquet_p201,
                    sqlite_p201,
                    signalr_hub=cast(Any, hub),
                    recovery_timeframes=("1m",),
                    scanner_enabled=True,
                    scanner_symbols=("MES",),
                    scanner_bootstrap_days=3,
                    clock=lambda: t_scan_now,
                )
                svc_p._running = True
                await svc_p.set_active_contracts([CID_MES], live_mode=False)
                await svc_p._journal_merge_entries(
                    key_15m_p, [(old_gap_start, old_gap_end)], root_symbol="MES"
                )
                await svc_p._bootstrap_scanner_15m_history(
                    cid=CID_MES,
                    c_state=svc_p._contracts[CID_MES],
                    eff_now=t_scan_now,
                    expected_gen=svc_p._generation,
                    expected_scanner_gen=svc_p._scanner_generation,
                )
                assert closed_15m_end > boot_start
                # Pre-bootstrap PROVIDER_GAP bar, fence, and journal entry must NOT be wiped!
                assert (
                    len(
                        await parquet_p201.read_bars(
                            key_15m_p, start_ts=old_gap_start, end_ts=old_gap_end - 1
                        )
                    )
                    == 1
                )
                assert await sqlite_p201.get_startup_pending_fences(key=key_15m_p)
                assert svc_p._journal_entries_for_stream(key_15m_p)

                # 11) P1-007: Non-recovery TF ("15m" when recovery_timeframes=("1m",))
                #     CORRUPTED coverage blocks BOTH release and live alerts!
                c_p = svc_p._contracts[CID_MES]
                c_p.state = "LIVE"
                c_p.write_owner_mode = "LIVE"
                await sqlite_p201.clear_startup_pending_fences()
                await svc_p._journal_retire_entries(list(svc_p._journal_entries.keys()))
                await sqlite_p201.record_coverage(
                    key_15m_p,
                    t_scan_now - 1800,
                    t_scan_now - 900,
                    status="CORRUPTED",
                    quarantined_count=1,
                )
                assert svc_p.is_contract_live_alerts_enabled(CID_MES) is False
                assert await svc_p._can_release_contract_to_live(c_p, eff_now=t_scan_now) is False
        finally:
            sqlite_p201.close()
    finally:
        sqlite.close()
