"""Regression tests for live-feed recovery deadlocks and coverage_fence_log retention."""

from __future__ import annotations

import contextlib
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.config import Settings
from app.engine.bar_aggregator import BarAggregator
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService

_NY_TZ = ZoneInfo("America/New_York")
CID_MES = "CON.F.US.MES.Z26"
CID_MNQ = "CON.F.US.MNQ.Z26"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


class _ConnectedStubHub:
    def __init__(self, contracts: list[str] | None = None) -> None:
        self._connected = True
        self.live_mode = False
        self.contracts = list(contracts or [CID_MES])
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
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-deadlock-test"})
    )


class _RangeRestStub:
    """Deterministic REST stub returning 1m bars in [start_ts, end_ts) minus omitted minutes."""

    def __init__(
        self,
        *,
        omit_minutes: set[int] | None = None,
        truncated: bool = False,
        provider_gap: bool = False,
    ) -> None:
        self.omit_minutes = set(omit_minutes or ())
        self.truncated = truncated
        self.provider_gap = provider_gap

    def redaction_scope(self) -> Any:
        return contextlib.nullcontext()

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
                "v": 5.0,
            }
            for ts in range(s_ts - (s_ts % 60), e_ts, 60)
            if ts not in self.omit_minutes
        ]
        return type(
            "R",
            (),
            {"raw_bars": bars, "truncated": self.truncated, "provider_gap": self.provider_gap},
        )()


@pytest.mark.asyncio
async def test_non_managed_chart_tf_parquet_does_not_block_live_release(
    tmp_path: Path,
) -> None:
    """Contract: Unmanaged on-demand chart timeframes (e.g. 30m) must not create startup fences
    or block live release/alerts, while timeframes in BarAggregator.timeframes (e.g. 5m) still do.

    Defect caught: Dirty startup seeded 30m chart Parquet into startup_pending_fences and
    _can_release_contract_to_live/is_contract_live_alerts_enabled checked all timeframes
    unfiltered, permanently trapping contracts in DEGRADED.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1830 = _et_ts(2026, 11, 10, 18, 30, 0)
    t_1900 = _et_ts(2026, 11, 10, 19, 0, 0)
    t_1905 = _et_ts(2026, 11, 10, 19, 5, 0)
    t_now = t_1905 + 10

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    key_mes_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_mes_30m = StorageDatasetKey("topstepx", False, CID_MES, "30m")
    key_mnq_1m = StorageDatasetKey("topstepx", False, CID_MNQ, "1m")
    key_mnq_5m = StorageDatasetKey("topstepx", False, CID_MNQ, "5m")

    try:
        # MES: clean 1m + on-demand 30m chart Parquet with stale watermark
        # (omitted tail [18:30, 19:00)) and a CORRUPTED coverage row on 30m.
        bars_1m_mes = [
            OHLCVBar(ts, 6000.0, 6005.0, 5995.0, 6002.0, 5.0, is_closed=True)
            for ts in range(t_1800, t_1905, 60)
        ]
        await parquet.upsert_bars(key_mes_1m, bars_1m_mes, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_mes_1m, t_1800, t_1905, status="COMPLETE")
        await sqlite.upsert_watermark(key_mes_1m, t_1905 - 60)

        await parquet.upsert_bars(
            key_mes_30m,
            [OHLCVBar(t_1800, 6000.0, 6010.0, 5990.0, 6005.0, 50.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_mes_30m, t_1800, t_1830, status="COMPLETE")
        await sqlite.record_coverage(key_mes_30m, t_1830, t_1900, status="CORRUPTED")
        await sqlite.upsert_watermark(key_mes_30m, t_1800)

        # MNQ: clean 1m + partial/corrupted 5m (which IS in BarAggregator.timeframes even if
        # omitted from recovery_timeframes) -> MUST remain DEGRADED!
        bars_1m_mnq = [
            OHLCVBar(ts, 20000.0, 20010.0, 19990.0, 20005.0, 5.0, is_closed=True)
            for ts in range(t_1800, t_1905, 60)
        ]
        await parquet.upsert_bars(key_mnq_1m, bars_1m_mnq, root_symbol="MNQ", now_utc=t_now)
        await sqlite.record_coverage(key_mnq_1m, t_1800, t_1905, status="COMPLETE")
        await sqlite.upsert_watermark(key_mnq_1m, t_1905 - 60)

        await parquet.upsert_bars(
            key_mnq_5m,
            [OHLCVBar(t_1800, 20000.0, 20010.0, 19990.0, 20005.0, 20.0, is_closed=True)],
            root_symbol="MNQ",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_mnq_5m, t_1800, t_1800 + 300, status="COMPLETE")
        await sqlite.upsert_watermark(key_mnq_5m, t_1800)

        hub = _ConnectedStubHub([CID_MES, CID_MNQ])
        rest = _RangeRestStub()

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-30m")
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
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES, CID_MNQ], live_mode=False)
            await svc.run_startup_integrity_barrier(now_utc=t_now)

            # Unmanaged 30m must NOT get startup fences; managed 5m MUST get startup fences.
            assert await sqlite.get_startup_pending_fences(key=key_mes_30m) == []
            assert await sqlite.get_startup_pending_fences(key=key_mnq_5m)

            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            await svc.trigger_contract_recovery(CID_MNQ, now_utc=t_now)

            assert svc._contracts[CID_MES].state == "LIVE"
            assert svc.is_contract_live_alerts_enabled(CID_MES) is True
            assert svc._contracts[CID_MNQ].state == "DEGRADED"
            assert svc.is_contract_live_alerts_enabled(CID_MNQ) is False

            # Check single-contract LIVE feed_state when only MES is active.
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert svc.get_status_snapshot()["feed_state"] == "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_corrupted_htf_healed_from_complete_15m_despite_ancient_1m_pgap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: CORRUPTED 15m-aligned HTF bucket (45m) overlapping ancient (>15m, non-truncated)
    1m PROVIDER_GAP must heal to COMPLETE from clean 15m Parquet via paired repair.

    Defect caught: _recover_higher_timeframes_from_1m skipped CORRUPTED buckets overlapping
    1m PROVIDER_GAP even when 15m coverage was COMPLETE, leaving CORRUPTED and DEGRADED forever.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1810 = _et_ts(2026, 11, 10, 18, 10, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    t_1830 = _et_ts(2026, 11, 10, 18, 30, 0)
    t_1845 = _et_ts(2026, 11, 10, 18, 45, 0)
    t_1900 = _et_ts(2026, 11, 10, 19, 0, 0)
    t_now = t_1900 + 10  # 1m gap [18:10, 18:13) ended 47m before closed_1m_end (19:00)

    omit_1m = {t_1810, t_1810 + 60, t_1810 + 120}
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    try:
        # Clean closed 15m bars covering [18:00, 19:00) with distinct OHLCV to verify resampling.
        bars_15m = [
            OHLCVBar(t_1800, 100.0, 105.0, 98.0, 102.0, 10.0, is_closed=True),
            OHLCVBar(t_1815, 102.0, 108.0, 101.0, 104.0, 20.0, is_closed=True),
            OHLCVBar(t_1830, 104.0, 106.0, 97.0, 103.0, 30.0, is_closed=True),
            OHLCVBar(t_1845, 103.0, 107.0, 100.0, 106.0, 15.0, is_closed=True),
        ]
        await parquet.upsert_bars(key_15m, bars_15m, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_15m, t_1800, t_1900, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, t_1845)

        # Seed 1m watermark at 18:00 so recovery fetches [18:00, 19:00) and sees 1m PGAP.
        await parquet.upsert_bars(
            key_1m,
            [OHLCVBar(t_1800, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_1m, t_1800, t_1800 + 60, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1800)

        # Seed CORRUPTED 45m bucket [18:00, 18:45) + bogus stale bar + startup fence.
        await parquet.upsert_bars(
            key_45m,
            [OHLCVBar(t_1800, 9999.0, 9999.0, 9999.0, 9999.0, 1.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
        await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])

        hub = _ConnectedStubHub([CID_MES])
        rest = _RangeRestStub(omit_minutes=omit_1m)

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-case-a")
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet,
                sqlite,
                aggregator=BarAggregator(timeframes=("1m", "15m", "45m")),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "45m"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.run_startup_integrity_barrier(now_utc=t_now)

            # 1) Primary Case A contract: CORRUPTED 45m heals from clean 15m -> COMPLETE + LIVE.
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

            cov_45m = await sqlite.get_coverage_intervals(key_45m)
            assert not any(r.status == "CORRUPTED" for r in cov_45m)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= t_1800 and r.end_ts >= t_1845
                for r in cov_45m
            )
            bars_45m = await parquet.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845 - 1)
            assert len(bars_45m) == 1
            healed = bars_45m[0]
            assert (healed.open, healed.high, healed.low, healed.close, healed.volume) == (
                100.0,
                108.0,
                97.0,
                103.0,
                60.0,
            )
            assert await sqlite.get_startup_pending_fences(key=key_45m) == []
            assert svc.get_status_snapshot()["feed_state"] == "LIVE"

            # 2) Failure boundary: stale generation abort during 45m paired repair leaves CORRUPTED.
            await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
            await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])
            orig_upsert = parquet.upsert_bars
            aborted_once = False

            async def _abort_on_45m(k: StorageDatasetKey, *args: Any, **kwargs: Any) -> Any:
                nonlocal aborted_once
                if k == key_45m and not aborted_once:
                    aborted_once = True
                    svc._generation += 1
                    svc._contracts[CID_MES].generation += 1
                return await orig_upsert(k, *args, **kwargs)

            monkeypatch.setattr(parquet, "upsert_bars", _abort_on_45m)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert aborted_once is True
            cov_aborted = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_aborted)
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_corrupted_htf_transitions_to_pgap_on_verified_ancient_1m_pgap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When 15m does NOT cover a CORRUPTED HTF bucket overlapping a verified ancient
    (>15m, non-truncated) 1m PROVIDER_GAP, recovery deletes stale HTF Parquet bars under fence
    guard and transitions CORRUPTED -> PROVIDER_GAP, retiring unknown_floor and reaching LIVE.

    Defect caught: _recover_higher_timeframes_from_1m left CORRUPTED intact when 15m had no
    COMPLETE cover, blocking clear_unknown_floor and trapping the contract in DEGRADED.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1805 = _et_ts(2026, 11, 10, 18, 5, 0)
    t_1845 = _et_ts(2026, 11, 10, 18, 45, 0)
    t_1850 = _et_ts(2026, 11, 10, 18, 50, 0)
    t_now = t_1850 + 10  # 1m gap [18:05, 18:08) is 42m old (<= 18:35) while 45m ended 5m ago.

    omit_1m = {t_1805, t_1805 + 60, t_1805 + 120}
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    try:
        await parquet.upsert_bars(
            key_1m,
            [OHLCVBar(t_1800, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_1m, t_1800, t_1800 + 60, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1800)

        # No 15m coverage at all; 45m [18:00, 18:45) is CORRUPTED with a stale bogus bar on disk.
        await parquet.upsert_bars(
            key_45m,
            [OHLCVBar(t_1800, 8888.0, 8889.0, 8887.0, 8888.5, 3.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
        await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])

        hub = _ConnectedStubHub([CID_MES])
        rest = _RangeRestStub(omit_minutes=omit_1m)

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-case-b")
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet,
                sqlite,
                aggregator=BarAggregator(timeframes=("1m", "45m")),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "45m"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.run_startup_integrity_barrier(now_utc=t_now)

            # 1) Primary Case B contract: stale bar deleted, CORRUPTED -> PROVIDER_GAP, LIVE!
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

            cov_45m = await sqlite.get_coverage_intervals(key_45m)
            assert not any(r.status == "CORRUPTED" for r in cov_45m)
            assert any(
                r.status == "PROVIDER_GAP" and r.start_ts <= t_1800 and r.end_ts >= t_1845
                for r in cov_45m
            )
            assert await parquet.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845 - 1) == []
            remaining_fences = await sqlite.get_startup_pending_fences(key=key_45m)
            assert not remaining_fences
            assert svc.get_status_snapshot()["feed_state"] == "LIVE"

            # 2) Failure boundary: if Parquet delete fails, CORRUPTED must stay intact & DEGRADED!
            await parquet.upsert_bars(
                key_45m,
                [OHLCVBar(t_1800, 8888.0, 8889.0, 8887.0, 8888.5, 3.0, is_closed=True)],
                root_symbol="MES",
                now_utc=t_now,
            )
            await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
            await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])
            orig_del = parquet.delete_bars_in_ranges
            failed_once = False

            async def _fail_del_45m(k: StorageDatasetKey, *args: Any, **kwargs: Any) -> Any:
                nonlocal failed_once
                if k == key_45m and not failed_once:
                    failed_once = True
                    raise OSError("simulated parquet delete failure")
                return await orig_del(k, *args, **kwargs)

            monkeypatch.setattr(parquet, "delete_bars_in_ranges", _fail_del_45m)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert failed_once is True
            cov_after_fail = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_after_fail)
            assert svc.get_status_snapshot()["feed_state"] == "DEGRADED"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_corrupted_htf_preserved_when_1m_pgap_is_recent_or_truncated(
    tmp_path: Path,
) -> None:
    """Contract: CORRUPTED HTF intervals MUST NOT be downgraded to PROVIDER_GAP when any
    overlapping 1m PROVIDER_GAP is recent (<=15m) or truncated=True.

    Defect caught: Prematurely clearing CORRUPTED before a recent or truncated 1m gap settles
    would allow unverified data gaps to silently enter LIVE.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1805 = _et_ts(2026, 11, 10, 18, 5, 0)
    t_1840 = _et_ts(2026, 11, 10, 18, 40, 0)
    t_1845 = _et_ts(2026, 11, 10, 18, 45, 0)
    t_1850 = _et_ts(2026, 11, 10, 18, 50, 0)
    t_1900 = _et_ts(2026, 11, 10, 19, 0, 0)

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    # Case 1: Recent 1m PROVIDER_GAP [18:40, 18:42) at eff_now = 18:50:10 (end_ts > 18:35).
    s1 = Settings(data_dir=tmp_path / "d1", signalr_enabled=True)
    db1 = SqliteStore(tmp_path / "m1.db")
    db1.initialize()
    c1 = _StoragePublicationCoordinator()
    pq1 = ParquetStore(s1.data_dir, sqlite_store=db1, coordinator=c1)
    try:
        t_now1 = t_1850 + 10
        await parquet_seed_recent_or_truncated(pq1, db1, key_1m, key_45m, t_1800, t_1845, t_now1)
        hub1 = _ConnectedStubHub([CID_MES])
        rest1 = _RangeRestStub(omit_minutes={t_1840, t_1840 + 60}, truncated=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth1 = TopstepAuthService(s1, client)
            await auth1.login("alice", "key-recent")
            svc1 = LiveFeedService(
                s1,
                auth1,
                rest1,
                pq1,
                db1,
                aggregator=BarAggregator(timeframes=("1m", "45m")),
                signalr_hub=cast(Any, hub1),
                coordinator=c1,
                recovery_timeframes=("1m", "45m"),
                scanner_enabled=False,
                clock=lambda: t_now1,
            )
            await svc1.set_active_contracts([CID_MES], live_mode=False)
            await svc1.run_startup_integrity_barrier(now_utc=t_now1)
            await svc1.trigger_contract_recovery(CID_MES, now_utc=t_now1)

            cov1 = await db1.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov1)
            assert await pq1.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845 - 1)
            assert await db1.get_startup_pending_fences(key=key_45m)
            assert svc1.get_status_snapshot()["feed_state"] == "DEGRADED"
    finally:
        db1.close()

    # Case 2: Ancient 1m gap [18:05, 18:07) at eff_now = 19:00:10, but truncated=True.
    s2 = Settings(data_dir=tmp_path / "d2", signalr_enabled=True)
    db2 = SqliteStore(tmp_path / "m2.db")
    db2.initialize()
    c2 = _StoragePublicationCoordinator()
    pq2 = ParquetStore(s2.data_dir, sqlite_store=db2, coordinator=c2)
    try:
        t_now2 = t_1900 + 10
        await parquet_seed_recent_or_truncated(pq2, db2, key_1m, key_45m, t_1800, t_1845, t_now2)
        hub2 = _ConnectedStubHub([CID_MES])
        rest2 = _RangeRestStub(omit_minutes={t_1805, t_1805 + 60}, truncated=True)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth2 = TopstepAuthService(s2, client)
            await auth2.login("alice", "key-trunc")
            svc2 = LiveFeedService(
                s2,
                auth2,
                rest2,
                pq2,
                db2,
                aggregator=BarAggregator(timeframes=("1m", "45m")),
                signalr_hub=cast(Any, hub2),
                coordinator=c2,
                recovery_timeframes=("1m", "45m"),
                scanner_enabled=False,
                clock=lambda: t_now2,
            )
            await svc2.set_active_contracts([CID_MES], live_mode=False)
            await svc2.run_startup_integrity_barrier(now_utc=t_now2)
            await svc2.trigger_contract_recovery(CID_MES, now_utc=t_now2)

            cov2 = await db2.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov2)
            assert await pq2.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845 - 1)
            assert await db2.get_startup_pending_fences(key=key_45m)
            assert svc2.get_status_snapshot()["feed_state"] == "DEGRADED"
    finally:
        db2.close()


async def parquet_seed_recent_or_truncated(
    pq: ParquetStore,
    db: SqliteStore,
    key_1m: StorageDatasetKey,
    key_45m: StorageDatasetKey,
    t_start: int,
    t_end: int,
    t_now: int,
) -> None:
    await pq.upsert_bars(
        key_1m,
        [OHLCVBar(t_start, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True)],
        root_symbol="MES",
        now_utc=t_now,
    )
    await db.record_coverage(key_1m, t_start, t_start + 60, status="COMPLETE")
    await db.upsert_watermark(key_1m, t_start)
    await pq.upsert_bars(
        key_45m,
        [OHLCVBar(t_start, 7777.0, 7778.0, 7776.0, 7777.5, 1.0, is_closed=True)],
        root_symbol="MES",
        now_utc=t_now,
    )
    await db.commit_quarantine_rule_a(key_45m, t_start, t_end, quarantined_count=1)
    await db.add_startup_pending_fences(key_45m, [(0, t_end, "unknown_floor")])


@pytest.mark.asyncio
async def test_coverage_fence_log_pruning_preserves_monotonic_max_seq_and_active_repairs(
    tmp_path: Path,
) -> None:
    """Contract: SqliteStore.prune_coverage_fence_log deletes old superseded COMPLETE rows under
    self._lock in a single transaction while strictly preserving active REPAIR_IN_PROGRESS rows
    and the global MAX(fence_seq) row so fence_seq remains monotonic across restarts.

    Defect caught: Unbounded coverage_fence_log bloat and missing retention pruning method.
    """
    db_path = tmp_path / "fence_prune.db"
    sqlite = SqliteStore(db_path)
    sqlite.initialize()
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    now_ts = _et_ts(2026, 11, 10, 20, 0, 0)
    old_ts = now_ts - (3 * 86_400)
    recent_ts = now_ts - 60

    try:
        # 1) Seed 1,000 old COMPLETE rows (fence_seq 1..1000), 10 recent COMPLETE rows
        #    (1001..1010), an active REPAIR_IN_PROGRESS row via begin_paired_repair (1011),
        #    and an old COMPLETE row holding the global MAX(fence_seq)=5000.
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            conn.executemany(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    ("topstepx", 0, CID_MES, "15m", 1000 + i, 1900 + i, i, "COMPLETE", old_ts)
                    for i in range(1, 1001)
                ]
                + [
                    (
                        "topstepx",
                        0,
                        CID_MES,
                        "15m",
                        5000 + i,
                        5900 + i,
                        1000 + i,
                        "COMPLETE",
                        recent_ts,
                    )
                    for i in range(1, 11)
                ]
                + [("topstepx", 0, CID_MES, "15m", 9000, 9900, 5000, "COMPLETE", old_ts)],
            )
            conn.commit()
            sqlite._seed_fence_seq_locked(conn)

        active_seq = await sqlite.begin_paired_repair(key_15m, 12000, 12900)
        assert active_seq > 5000

        # Also add a second REPAIR_IN_PROGRESS row with a smaller fence_seq & old timestamp to prove
        # active REPAIR_IN_PROGRESS rows are never deleted regardless of age or fence_seq.
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            conn.execute(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'REPAIR_IN_PROGRESS', ?)
                """,
                ("topstepx", 0, CID_MES, "15m", 13000, 13900, 42, old_ts),
            )
            # And force global MAX(fence_seq) to be an old COMPLETE row (9999) to test retention
            # of the global MAX row even when it is older than retention_sec.
            conn.execute(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
                """,
                ("topstepx", 0, CID_MES, "15m", 14000, 14900, 9999, old_ts),
            )
            conn.commit()

        deleted = await sqlite.prune_coverage_fence_log(
            retention_sec=86_400,
            max_rows=500,
            now_utc=now_ts,
        )
        assert deleted >= 1000

        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            total_rows = int(conn.execute("SELECT COUNT(*) FROM coverage_fence_log").fetchone()[0])
            max_seq_row = conn.execute(
                "SELECT COALESCE(MAX(fence_seq), 0) FROM coverage_fence_log"
            ).fetchone()
            max_seq = int(max_seq_row[0])
            in_prog_seqs = {
                int(r[0])
                for r in conn.execute(
                    "SELECT fence_seq FROM coverage_fence_log WHERE status = 'REPAIR_IN_PROGRESS'"
                ).fetchall()
            }
        assert total_rows < 50
        assert max_seq == 9999
        assert {42, active_seq}.issubset(in_prog_seqs)

        # Verify rollback on SQLite error inside the single pruning transaction: zero rows lost.
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            before_count = int(
                conn.execute("SELECT COUNT(*) FROM coverage_fence_log").fetchone()[0]
            )
            conn.execute(
                """
                CREATE TEMP TRIGGER abort_fence_delete
                BEFORE DELETE ON coverage_fence_log
                BEGIN
                    SELECT RAISE(ABORT, 'forced sqlite failure');
                END;
                """
            )
            conn.commit()
        with pytest.raises(sqlite3.DatabaseError, match="forced sqlite failure"):
            sqlite.prune_coverage_fence_log_sync(retention_sec=0, max_rows=1, now_utc=now_ts + 100)
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            conn.execute("DROP TRIGGER IF EXISTS abort_fence_delete")
            conn.commit()
            after_count = int(conn.execute("SELECT COUNT(*) FROM coverage_fence_log").fetchone()[0])
        assert after_count == before_count
    finally:
        sqlite.close()

    # Reopen and initialize() -> monotonic MAX(fence_seq) preserved, next fence_seq > 9999.
    sqlite2 = SqliteStore(db_path)
    sqlite2.initialize()
    try:
        next_seq = await sqlite2.begin_paired_repair(key_15m, 15000, 15900)
        assert next_seq > 9999
    finally:
        sqlite2.close()
