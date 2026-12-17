"""Regression tests for live-feed recovery deadlocks and coverage_fence_log retention."""

from __future__ import annotations

import contextlib
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.config import Settings
from app.engine.bar_aggregator import BarAggregator
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.services.live_feed_service import LiveFeedService, _StaleGenerationAbort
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
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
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

            # Upgrade scenario: pre-existing 30m row already in startup_pending_fences
            # from an older version must NOT block MES release or live alerts.
            await sqlite.add_startup_pending_fences(
                key_mes_30m, [(t_1830, t_1900, "omitted_tail")]
            )
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert svc._contracts[CID_MES].state == "LIVE"
            assert svc.is_contract_live_alerts_enabled(CID_MES) is True
            assert svc.get_status_snapshot()["feed_state"] == "LIVE"
            # Managed 5m fence on MNQ still blocks clean shutdown; after retiring it,
            # legacy unmanaged 30m fence must NOT block writing clean_shutdown.marker (P2-F03-01).
            assert await svc.finalize_clean_shutdown_marker() is False
            await sqlite.remove_startup_pending_fence_intervals(
                key_mnq_5m, [(0, t_now)], clear_unknown_floor=True
            )
            assert await svc.finalize_clean_shutdown_marker() is True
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
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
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

            # 2) Failure boundary: generation bump AFTER Parquet upsert completes but BEFORE SQLite
            #    commit in commit_paired_repair must still leave CORRUPTED intact (P1-01/P2-01).
            await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
            await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])
            orig_upsert = parquet.upsert_bars
            bumped_post_parquet = False

            async def _bump_after_45m_upsert(
                k: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> Any:
                nonlocal bumped_post_parquet
                res = await orig_upsert(k, *args, **kwargs)
                if k == key_45m and not bumped_post_parquet:
                    bumped_post_parquet = True
                    svc._generation += 1
                    svc._contracts[CID_MES].generation += 1
                return res

            monkeypatch.setattr(parquet, "upsert_bars", _bump_after_45m_upsert)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert bumped_post_parquet is True
            cov_aborted = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_aborted)
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"

            # 3) Concurrent 15m quarantine between 15m Parquet read and HTF SQLite commit
            #    must be rejected by require_source_complete_key -> HTF stays CORRUPTED (P1-01).
            quarantined_mid_repair = False

            async def _quarantine_15m_during_upsert(
                k: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> Any:
                nonlocal quarantined_mid_repair
                res = await orig_upsert(k, *args, **kwargs)
                if k == key_45m and not quarantined_mid_repair:
                    quarantined_mid_repair = True
                    await sqlite.commit_quarantine_rule_a(
                        key_15m, t_1815, t_1830, quarantined_count=1
                    )
                return res

            monkeypatch.setattr(parquet, "upsert_bars", _quarantine_15m_during_upsert)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert quarantined_mid_repair is True
            cov_after_15m_q = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_after_15m_q)
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"

            # 4) Concurrent 15m version replacement (COMPLETE -> COMPLETE with new fence_seq)
            #    between 15m Parquet read and HTF SQLite commit must be rejected by
            #    require_source_snapshot -> HTF stays CORRUPTED (P2-03).
            heal_15m_seq = await sqlite.begin_paired_repair(key_15m, t_1800, t_1845)
            assert await sqlite.commit_paired_repair(
                key_15m, t_1800, t_1845, fence_seq=heal_15m_seq, parquet_write=None
            )
            replaced_15m_mid_repair = False

            async def _replace_15m_during_upsert(
                k: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> Any:
                nonlocal replaced_15m_mid_repair
                res = await orig_upsert(k, *args, **kwargs)
                if k == key_45m and not replaced_15m_mid_repair:
                    replaced_15m_mid_repair = True
                    new_15m_seq = await sqlite.begin_paired_repair(key_15m, t_1800, t_1845)
                    assert await sqlite.commit_paired_repair(
                        key_15m, t_1800, t_1845, fence_seq=new_15m_seq, parquet_write=None
                    )
                return res

            monkeypatch.setattr(parquet, "upsert_bars", _replace_15m_during_upsert)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert replaced_15m_mid_repair is True
            cov_after_15m_rep = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_after_15m_rep)
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"

            # 5) Concurrent 1m quarantine after Case A bucket approval ->
            #    require_1m_verified_ancient rejects commit and HTF stays CORRUPTED (P1-01).
            quarantined_1m_mid_repair = False

            async def _quarantine_1m_during_upsert(
                k: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> Any:
                nonlocal quarantined_1m_mid_repair
                res = await orig_upsert(k, *args, **kwargs)
                if k == key_45m and not quarantined_1m_mid_repair:
                    quarantined_1m_mid_repair = True
                    await sqlite.commit_quarantine_rule_a(
                        key_1m, t_1810, t_1810 + 180, quarantined_count=1
                    )
                return res

            monkeypatch.setattr(parquet, "upsert_bars", _quarantine_1m_during_upsert)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert quarantined_1m_mid_repair is True
            cov_after_1m_q = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_after_1m_q)
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"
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
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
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

            # 1) Primary Case B contract: also include the 45m bucket in c_state.affected_intervals
            #    (ending 5m before closed_1m_horizon while 1m gap is >15m old) -> stale bar deleted,
            #    CORRUPTED -> PROVIDER_GAP, affected_intervals retired, and LIVE in the same cycle!
            svc._contracts[CID_MES].affected_intervals.setdefault("45m", set()).add(
                (t_1800, t_1845)
            )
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
            assert not svc._contracts[CID_MES].affected_intervals.get("45m")
            assert svc.get_status_snapshot()["feed_state"] == "LIVE"

            # 2) Failure boundary A: if Parquet delete fails, CORRUPTED stays intact & DEGRADED!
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

            # 3) Failure boundary B: generation bump AFTER Parquet delete completes but BEFORE
            #    SQLite commit_paired_repair commits must leave CORRUPTED intact (P1-01/P2-01).
            bumped_post_del = False

            async def _bump_after_45m_del(k: StorageDatasetKey, *args: Any, **kwargs: Any) -> Any:
                nonlocal bumped_post_del
                res = await orig_del(k, *args, **kwargs)
                if k == key_45m and not bumped_post_del:
                    bumped_post_del = True
                    svc._generation += 1
                    svc._contracts[CID_MES].generation += 1
                return res

            monkeypatch.setattr(parquet, "delete_bars_in_ranges", _bump_after_45m_del)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert bumped_post_del is True
            cov_after_bump = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_after_bump)
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"

            # 4) Case B interrupted AFTER PROVIDER_GAP commit and BEFORE fence retirement,
            #    then retried at the SAME clock -> still qualifies ancient 1m PGAP, retires
            #    unknown_floor, and reaches LIVE (P1-04).
            monkeypatch.setattr(parquet, "delete_bars_in_ranges", orig_del)
            orig_rm_fence = sqlite.remove_startup_pending_fence_intervals
            interrupted_before_fence_rm = False

            async def _interrupt_htf_fence_rm(
                k: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> int:
                nonlocal interrupted_before_fence_rm
                if k == key_45m and not interrupted_before_fence_rm:
                    interrupted_before_fence_rm = True
                    raise RuntimeError("simulated crash before fence retirement")
                return await orig_rm_fence(k, *args, **kwargs)

            monkeypatch.setattr(
                sqlite, "remove_startup_pending_fence_intervals", _interrupt_htf_fence_rm
            )
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert interrupted_before_fence_rm is True
            assert not any(
                r.status == "CORRUPTED" for r in await sqlite.get_coverage_intervals(key_45m)
            )
            assert await sqlite.get_startup_pending_fences(key=key_45m)
            assert svc.get_status_snapshot()["feed_state"] == "DEGRADED"

            monkeypatch.setattr(sqlite, "remove_startup_pending_fence_intervals", orig_rm_fence)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert await sqlite.get_startup_pending_fences(key=key_45m) == []
            assert svc.get_status_snapshot()["feed_state"] == "LIVE"

            # 5) Concurrent 1m truncated=True PROVIDER_GAP arriving after Case B bucket approval
            #    must be rejected by require_1m_verified_ancient -> HTF stays CORRUPTED (P1-01).
            await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
            await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])
            trunc_1m_mid_case_b = False

            async def _truncate_1m_during_del(
                k: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> Any:
                nonlocal trunc_1m_mid_case_b
                res = await orig_del(k, *args, **kwargs)
                if k == key_45m and not trunc_1m_mid_case_b:
                    trunc_1m_mid_case_b = True
                    await sqlite.record_coverage(
                        key_1m,
                        t_1805,
                        t_1805 + 180,
                        status="PROVIDER_GAP",
                        truncated=True,
                        provider_gap=True,
                    )
                return res

            monkeypatch.setattr(parquet, "delete_bars_in_ranges", _truncate_1m_during_del)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert trunc_1m_mid_case_b is True
            assert any(
                r.status == "CORRUPTED" for r in await sqlite.get_coverage_intervals(key_45m)
            )
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"

            # 6) Concurrent writer repairing HTF to COMPLETE right before Case B
            #    begin_paired_repair: begin_paired_repair returns None, valid HTF bar is NOT
            #    deleted, and coverage stays COMPLETE (P2-01).
            monkeypatch.setattr(parquet, "delete_bars_in_ranges", orig_del)
            await sqlite.record_coverage(
                key_1m, t_1805, t_1805 + 180, status="PROVIDER_GAP", truncated=False,
                provider_gap=True,
            )
            valid_45m_bar = OHLCVBar(t_1800, 6100.0, 6110.0, 6090.0, 6105.0, 99.0, is_closed=True)
            orig_begin = sqlite.begin_paired_repair
            repaired_before_begin = False
            begin_returned_none = False

            async def _race_complete_before_begin(
                k: StorageDatasetKey, s_ts: int, e_ts: int, **kw: Any
            ) -> Any:
                nonlocal repaired_before_begin, begin_returned_none
                if (
                    k == key_45m
                    and kw.get("require_existing_corrupted")
                    and not repaired_before_begin
                ):
                    repaired_before_begin = True
                    win_seq = await orig_begin(key_45m, t_1800, t_1845)
                    assert await sqlite.commit_paired_repair(
                        key_45m,
                        t_1800,
                        t_1845,
                        fence_seq=win_seq,
                        parquet_write=lambda: parquet.upsert_bars(
                            key_45m, [valid_45m_bar], root_symbol="MES", now_utc=t_now
                        ),
                    )
                res = await orig_begin(k, s_ts, e_ts, **kw)
                if k == key_45m and kw.get("require_existing_corrupted") and res is None:
                    begin_returned_none = True
                return res

            monkeypatch.setattr(sqlite, "begin_paired_repair", _race_complete_before_begin)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert repaired_before_begin is True
            assert begin_returned_none is True
            kept_bars = await parquet.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845 - 1)
            assert len(kept_bars) == 1 and kept_bars[0].close == 6105.0
            cov_race = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "COMPLETE" for r in cov_race)
            assert not any(r.status == "CORRUPTED" for r in cov_race)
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
    c1 = _StoragePublicationCoordinator()
    db1 = SqliteStore(tmp_path / "m1.db", coordinator=c1)
    db1.initialize()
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
    c2 = _StoragePublicationCoordinator()
    db2 = SqliteStore(tmp_path / "m2.db", coordinator=c2)
    db2.initialize()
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
    """Contract: SqliteStore.initialize() and prune_coverage_fence_log delete old superseded
    rows (including completed REPAIR_IN_PROGRESS rows) under self._lock in a single transaction
    (using SAVEPOINT inside open outer transactions) while strictly preserving active
    un-terminated REPAIR_IN_PROGRESS rows and the global MAX(fence_seq) row across restarts.

    Defect caught: Unbounded coverage_fence_log bloat, orphaned completed REPAIR_IN_PROGRESS
    rows, missing retention pruning on initialize(), and partial delete in outer transactions.
    """
    db_path = tmp_path / "fence_prune.db"
    coord1 = _StoragePublicationCoordinator()
    sqlite = SqliteStore(db_path, coordinator=coord1)
    sqlite.initialize()
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    now_ts = int(datetime.now(UTC).timestamp())
    old_ts = now_ts - (3 * 86_400)
    recent_ts = now_ts - 60

    try:
        # 1) Execute real completed begin_paired_repair + commit_paired_repair pairs (each creates
        #    a REPAIR_IN_PROGRESS row AND a terminal COMPLETE row with the same fence_seq), plus
        #    one active un-terminated begin_paired_repair, and backdate old completed pairs > 24h.
        completed_old_seqs: list[int] = []
        for idx in range(5):
            span_s = 10_000 + idx * 900
            seq = await sqlite.begin_paired_repair(key_15m, span_s, span_s + 900)
            ok = await sqlite.commit_paired_repair(
                key_15m, span_s, span_s + 900, fence_seq=seq, parquet_write=None
            )
            assert ok is True
            completed_old_seqs.append(seq)

        active_seq = await sqlite.begin_paired_repair(key_15m, 20_000, 20_900)

        recent_seq = await sqlite.begin_paired_repair(key_15m, 30_000, 30_900)
        assert (
            await sqlite.commit_paired_repair(
                key_15m, 30_000, 30_900, fence_seq=recent_seq, parquet_write=None
            )
            is True
        )

        # Backdate the 5 old completed pairs and also backdate the active un-terminated repair,
        # plus add an old COMPLETE row holding global MAX(fence_seq)=9999.
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            conn.executemany(
                "UPDATE coverage_fence_log SET created_at_utc = ? WHERE fence_seq = ?",
                [(old_ts, seq) for seq in completed_old_seqs],
            )
            conn.execute(
                "UPDATE coverage_fence_log SET created_at_utc = ? WHERE fence_seq = ?",
                (old_ts, active_seq),
            )
            conn.execute(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
                """,
                ("topstepx", 0, CID_MES, "15m", 40_000, 40_900, 9999, old_ts),
            )
            conn.commit()
    finally:
        sqlite.close()

    # 2) Reopen & initialize(): automatic pruning removes old completed COMPLETE AND old completed
    #    REPAIR_IN_PROGRESS rows, while preserving the active un-terminated REPAIR_IN_PROGRESS
    #    row, recent rows, and the global MAX(fence_seq)=9999 row!
    coord2 = _StoragePublicationCoordinator()
    sqlite2 = SqliteStore(db_path, coordinator=coord2)
    sqlite2.initialize()
    try:
        with sqlite2._lock:
            conn = sqlite2._ensure_conn_locked()
            total_after_init = int(
                conn.execute("SELECT COUNT(*) FROM coverage_fence_log").fetchone()[0]
            )
            in_prog_seqs = [
                int(r[0])
                for r in conn.execute(
                    "SELECT fence_seq FROM coverage_fence_log WHERE status = 'REPAIR_IN_PROGRESS'"
                ).fetchall()
            ]
            max_seq_row = conn.execute(
                "SELECT COALESCE(MAX(fence_seq), 0) FROM coverage_fence_log"
            ).fetchone()
            max_seq = int(max_seq_row[0])

        # Only: active_seq (REPAIR_IN_PROGRESS), recent_seq (REPAIR_IN_PROGRESS + COMPLETE),
        # and global MAX row (9999) should remain -> 4 rows total (the 10 old rows pruned!).
        assert total_after_init == 4
        assert active_seq in in_prog_seqs
        assert not any(s in in_prog_seqs for s in completed_old_seqs)
        assert max_seq == 9999

        next_seq = await sqlite2.begin_paired_repair(key_15m, 50_000, 50_900)
        assert next_seq > 9999

        # 3) Test SAVEPOINT atomicity inside an ALREADY-OPEN outer transaction when a trigger
        #    fails ONLY the 2nd DELETE (cap delete), rolling back the 1st DELETE (age delete)
        #    without losing the outer transaction's earlier insert or any existing row!
        with sqlite2._lock:
            conn = sqlite2._ensure_conn_locked()
            conn.executemany(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
                """,
                [
                    ("topstepx", 0, CID_MES, "15m", 60_000 + i, 60_900 + i, 100 + i, old_ts)
                    for i in range(10)
                ]
                + [
                    ("topstepx", 0, CID_MES, "15m", 70_000 + i, 70_900 + i, 200 + i, recent_ts)
                    for i in range(5)
                ],
            )
            conn.commit()
            before_count = int(
                conn.execute("SELECT COUNT(*) FROM coverage_fence_log").fetchone()[0]
            )
            conn.execute(
                """
                CREATE TEMP TRIGGER abort_only_second_delete
                BEFORE DELETE ON coverage_fence_log
                WHEN OLD.fence_seq >= 200
                BEGIN
                    SELECT RAISE(ABORT, 'forced cap delete failure');
                END;
                """
            )
            conn.commit()

            # Start an explicit outer transaction with a sentinel row BEFORE calling prune!
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
                """,
                ("topstepx", 0, CID_MES, "15m", 80_000, 80_900, 12345, recent_ts),
            )
            with pytest.raises(sqlite3.DatabaseError, match="forced cap delete failure"):
                sqlite2.prune_coverage_fence_log_sync(
                    retention_sec=86_400, max_rows=1, now_utc=now_ts, cold_startup=True
                )
            # Outer transaction must still be intact and commit the sentinel row + ALL old rows!
            conn.commit()
            conn.execute("DROP TRIGGER IF EXISTS abort_only_second_delete")
            conn.commit()
            after_count = int(
                conn.execute("SELECT COUNT(*) FROM coverage_fence_log").fetchone()[0]
            )
        assert after_count == before_count + 1
    finally:
        sqlite2.close()


@pytest.mark.asyncio
async def test_mid_transaction_commit_fence_guard_and_superseded_repair_pruning(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract:
    1. A mid-transaction commit_fence_guard flip right before conn.commit() rolls back SQLite
       coverage mutation and preserves CORRUPTED (without coupling to exact call index).
    2. 32 overlapping begin_paired_repair calls + 1 final commit_paired_repair prune superseded
       REPAIR_IN_PROGRESS rows down to the bounded cap while retaining fence ownership in
       coverage_intervals so stale fence_seq commits are still rejected after pruning.
    3. Partial overlap ([100, 300) vs [200, 300)) and multi-piece commit (TRUNCATED [100, 200)
       for REPAIR_IN_PROGRESS [100, 300)) preserve active REPAIR_IN_PROGRESS rows, and runtime
       pruning (cold_startup=False) after PROVIDER_GAP deletion preserves range MAX(fence_seq).
    """
    db_path = tmp_path / "fence_ownership_and_guard.db"
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(db_path, coordinator=coord)
    sqlite.initialize()
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")
    key_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
    t_s, t_e = 100_000, 102_700

    try:
        # 1) Mid-transaction commit_fence_guard flip right before conn.commit() via
        #    _trim_non_complete_rows_locked hook (all pre-mutation checks see True; pre-commit
        #    re-check sees False -> rolls back transaction and keeps CORRUPTED intact).
        seq_guard = await sqlite.begin_paired_repair(key_45m, t_s, t_e)
        guard_ok = True
        orig_trim = sqlite._trim_non_complete_rows_locked

        def _flip_mid_tx(*args: Any, **kwargs: Any) -> None:
            nonlocal guard_ok
            orig_trim(*args, **kwargs)
            guard_ok = False

        monkeypatch.setattr(sqlite, "_trim_non_complete_rows_locked", _flip_mid_tx)
        committed = await sqlite.commit_paired_repair(
            key_45m,
            t_s,
            t_e,
            fence_seq=seq_guard,
            parquet_write=None,
            commit_fence_guard=lambda: guard_ok,
        )
        assert committed is False
        assert guard_ok is False
        cov_after = await sqlite.get_coverage_intervals(key_45m)
        assert any(r.status == "CORRUPTED" for r in cov_after)
        assert not any(r.status == "COMPLETE" for r in cov_after)
        monkeypatch.setattr(sqlite, "_trim_non_complete_rows_locked", orig_trim)

        # 2) 32 overlapping begin_paired_repair calls + 1 final commit_paired_repair ->
        #    pruning to max_rows=5 removes superseded REPAIR_IN_PROGRESS rows, yet stale seq_0
        #    is STILL rejected by commit_paired_repair via coverage_intervals.fence_seq (P2-01).
        overlapping_seqs = [
            await sqlite.begin_paired_repair(key_45m, t_s, t_e) for _ in range(32)
        ]
        stale_seq = overlapping_seqs[0]
        winning_seq = overlapping_seqs[-1]
        assert await sqlite.commit_paired_repair(
            key_45m, t_s, t_e, fence_seq=winning_seq, parquet_write=None
        )

        deleted = await sqlite.prune_coverage_fence_log(
            retention_sec=86_400,
            max_rows=5,
        )
        assert deleted >= 25
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            remaining_rows = int(
                conn.execute("SELECT COUNT(*) FROM coverage_fence_log").fetchone()[0]
            )
            max_seq_row = conn.execute(
                "SELECT COALESCE(MAX(fence_seq), 0) FROM coverage_fence_log"
            ).fetchone()
            max_seq_val = int(max_seq_row[0])
        assert remaining_rows <= 5
        assert max_seq_val == winning_seq

        assert (
            await sqlite.commit_paired_repair(
                key_45m,
                t_s,
                t_e,
                fence_seq=stale_seq,
                parquet_write=None,
                terminal_status="PROVIDER_GAP",
                provider_gap=True,
            )
            is False
        )
        cov_final = await sqlite.get_coverage_intervals(key_45m)
        assert len(cov_final) == 1 and cov_final[0].status == "COMPLETE"

        # 3) Partial overlap ([100, 300) vs [200, 300)) and multi-piece commit ([100, 200) TRUNCATED
        #    on REPAIR_IN_PROGRESS [100, 300)) must NOT prune the un-covered REPAIR_IN_PROGRESS!
        seq_partial = await sqlite.begin_paired_repair(key_5m, 100, 300)
        seq_newer_partial = await sqlite.begin_paired_repair(key_5m, 200, 300)
        assert await sqlite.commit_paired_repair(
            key_5m, 200, 300, fence_seq=seq_newer_partial, parquet_write=None
        )

        seq_multi = await sqlite.begin_paired_repair(key_5m, 1_100, 1_300)
        # Simulate only first piece (TRUNCATED [1100, 1200)) committed with seq_multi.
        await sqlite.record_coverage(
            key_5m,
            1_100,
            1_200,
            status="TRUNCATED",
            truncated=True,
            fence_seq=seq_multi,
            repair_reason="paired_repair_truncated",
            repair_fence_seq=seq_multi,
        )
        # Also test runtime pruning after PROVIDER_GAP deletion preserves MAX(fence_seq) on range.
        seq_pgap = await sqlite.begin_paired_repair(key_5m, 2_000, 2_300)
        assert await sqlite.commit_paired_repair(
            key_5m,
            2_000,
            2_300,
            fence_seq=seq_pgap,
            parquet_write=None,
            terminal_status="PROVIDER_GAP",
            provider_gap=True,
        )
        assert await sqlite.clear_provider_gap_intervals(key_5m, [(2_000, 2_300)]) >= 1

        now_prune = int(datetime.now(UTC).timestamp()) + 2 * 86_400
        sqlite.prune_coverage_fence_log_sync(
            retention_sec=86_400, max_rows=1, now_utc=now_prune, cold_startup=False
        )
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            in_prog_5m = {
                int(r[0])
                for r in conn.execute(
                    "SELECT fence_seq FROM coverage_fence_log "
                    "WHERE timeframe = '5m' AND status = 'REPAIR_IN_PROGRESS'"
                ).fetchall()
            }
            max_pgap_seq = sqlite._max_overlapping_fence_seq_locked(conn, key_5m, 2_000, 2_300)
            # Also backdate seq_pgap > 48h old so initialize() (which passes cold_startup=False)
            # evaluates it by age and still preserves it because PROVIDER_GAP was deleted!
            old_created = int(datetime.now(UTC).timestamp()) - (3 * 86_400)
            conn.execute(
                "UPDATE coverage_fence_log SET created_at_utc = ? WHERE fence_seq = ?",
                (old_created, seq_pgap),
            )
            conn.commit()
        assert seq_partial in in_prog_5m
        assert seq_multi in in_prog_5m
        assert max_pgap_seq >= seq_pgap
    finally:
        sqlite.close()

    sqlite_reopened = SqliteStore(db_path, coordinator=_StoragePublicationCoordinator())
    sqlite_reopened.initialize()
    try:
        with sqlite_reopened._lock:
            conn_reopened = sqlite_reopened._ensure_conn_locked()
            max_pgap_after_init = sqlite_reopened._max_overlapping_fence_seq_locked(
                conn_reopened, key_5m, 2_000, 2_300
            )
        assert max_pgap_after_init >= seq_pgap
    finally:
        sqlite_reopened.close()


@pytest.mark.asyncio
async def test_case_b_aborts_on_uncovered_1m_hole_and_concurrent_15m_complete(
    tmp_path: Path,
) -> None:
    """Contract:
    1. Case B paired repair MUST verify full [start_ts, end_ts) 1m coverage (no uncovered hole
       if one of two ancient 1m PROVIDER_GAP rows is deleted mid-repair).
    2. Case B paired repair for 15m-aligned HTFs MUST abort if 15m concurrently becomes COMPLETE
       mid-repair, leaving HTF CORRUPTED rather than writing PROVIDER_GAP.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1810 = _et_ts(2026, 11, 10, 18, 10, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    t_1820 = _et_ts(2026, 11, 10, 18, 20, 0)
    t_1825 = _et_ts(2026, 11, 10, 18, 25, 0)
    t_1845 = _et_ts(2026, 11, 10, 18, 45, 0)
    recent_cutoff = t_1845

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "case_b_guards.db", coordinator=coord)
    sqlite.initialize()
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        # 1) Two ancient 1m PROVIDER_GAP rows + COMPLETE elsewhere covering [18:00, 18:45).
        await sqlite.record_coverage(key_1m, t_1800, t_1810, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, t_1810, t_1815, status="PROVIDER_GAP", provider_gap=True
        )
        await sqlite.record_coverage(key_1m, t_1815, t_1820, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, t_1820, t_1825, status="PROVIDER_GAP", provider_gap=True
        )
        await sqlite.record_coverage(key_1m, t_1825, t_1845, status="COMPLETE")
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)

        seq1 = await sqlite.begin_paired_repair(
            key_45m,
            t_1800,
            t_1845,
            require_existing_corrupted=True,
            require_1m_verified_ancient=(key_1m, recent_cutoff),
            forbid_source_complete_key=key_15m,
        )
        assert seq1 is not None

        async def _delete_one_1m_pgap() -> None:
            assert await sqlite.clear_provider_gap_intervals(key_1m, [(t_1810, t_1815)]) >= 1

        committed1 = await sqlite.commit_paired_repair(
            key_45m,
            t_1800,
            t_1845,
            fence_seq=seq1,
            parquet_write=_delete_one_1m_pgap,
            terminal_status="PROVIDER_GAP",
            provider_gap=True,
            require_1m_verified_ancient=(key_1m, recent_cutoff),
            forbid_source_complete_key=key_15m,
        )
        assert committed1 is False
        assert any(
            r.status == "CORRUPTED" for r in await sqlite.get_coverage_intervals(key_45m)
        )

        # 2) Restore 1m PROVIDER_GAP [18:10, 18:15); now 15m becomes COMPLETE mid-repair ->
        #    forbid_source_complete_key rejects Case B commit and keeps CORRUPTED intact!
        await sqlite.record_coverage(
            key_1m, t_1810, t_1815, status="PROVIDER_GAP", provider_gap=True
        )
        seq2 = await sqlite.begin_paired_repair(
            key_45m,
            t_1800,
            t_1845,
            require_existing_corrupted=True,
            require_1m_verified_ancient=(key_1m, recent_cutoff),
            forbid_source_complete_key=key_15m,
        )
        assert seq2 is not None

        async def _mark_15m_complete() -> None:
            await sqlite.record_coverage(key_15m, t_1800, t_1845, status="COMPLETE")

        committed2 = await sqlite.commit_paired_repair(
            key_45m,
            t_1800,
            t_1845,
            fence_seq=seq2,
            parquet_write=_mark_15m_complete,
            terminal_status="PROVIDER_GAP",
            provider_gap=True,
            require_1m_verified_ancient=(key_1m, recent_cutoff),
            forbid_source_complete_key=key_15m,
        )
        assert committed2 is False
        cov_45m = await sqlite.get_coverage_intervals(key_45m)
        assert any(r.status == "CORRUPTED" for r in cov_45m)
        assert not any(r.status == "PROVIDER_GAP" for r in cov_45m)
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_case_a_clean_htf_fallback_does_not_overwrite_with_stale_1m_bars(
    tmp_path: Path,
) -> None:
    """Contract (F03-HTF-01): When Case A repairs a CORRUPTED HTF bucket from clean 15m bars,
    the trailing clean-span HTF fallback must NEVER emit closed_htf bars overlapping
    persisted_non_blocking_1m_spans (even when clean_htf_spans is empty due to stale 1m
    Parquet bars inside the ancient 1m PROVIDER_GAP producing a 1m-derived closed_htf bar).
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    t_1800 = _et_ts(2026, 3, 2, 18, 0)
    t_1805 = t_1800 + 5 * 60
    t_1808 = t_1800 + 8 * 60
    t_1815 = t_1800 + 15 * 60
    t_1830 = t_1800 + 30 * 60
    t_1845 = t_1800 + 45 * 60
    t_now = t_1845 + 60

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        # Clean 15m COMPLETE bars with authoritative OHLCV (6100..6105) covering [t_1800, t_1845).
        await parquet.upsert_bars(
            key_15m,
            [
                OHLCVBar(t_1800, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1815, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1830, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
            ],
        )
        await sqlite.record_coverage(key_15m, t_1800, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, t_1830)

        # Persisted 1m coverage has an ancient non-truncated PROVIDER_GAP [t_1805, t_1808), PLUS
        # stale 1m bars in Parquet inside [t_1800, t_1815) (o=5000, l=4998) so
        # reconcile_from_1m_bars produces a conflicting 45m bar in closed_htf while
        # clean_htf_spans is empty.
        stale_1m_bars = [
            OHLCVBar(t_1800 + i * 60, 5000.0, 5002.0, 4998.0, 5001.0, 5.0, is_closed=True)
            for i in range(15)
        ] + [
            OHLCVBar(
                t_1800 + i * 60,
                6100.0,
                6110.0 if i % 15 == 0 else 6105.0,
                6090.0 if i % 15 == 0 else 6100.0,
                6105.0,
                100.0 if i % 15 == 0 else 0.0,
                is_closed=True,
            )
            for i in range(15, 45)
        ]
        await parquet.upsert_bars(key_1m, stale_1m_bars)
        await sqlite.record_coverage(key_1m, t_1800, t_1805, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, t_1805, t_1808, status="PROVIDER_GAP", truncated=False, provider_gap=True
        )
        await sqlite.record_coverage(key_1m, t_1808, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1845 - 60, force=True)

        await parquet.upsert_bars(
            key_45m,
            [OHLCVBar(t_1800, 9999.0, 9999.0, 9999.0, 9999.0, 1.0, is_closed=True)],
        )
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
        await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])

        hub = _ConnectedStubHub([CID_MES])
        rest_stub = _RangeRestStub(omit_minutes={t_1805, t_1805 + 60, t_1805 + 120})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-f03-htf-01")
            svc = LiveFeedService(
                settings,
                auth,
                rest_stub,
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
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

        bars_45m = await parquet.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845)
        assert len(bars_45m) == 1
        assert bars_45m[0].time == t_1800
        # Must match authoritative 15m resample (6100..6105, vol=300), NOT stale 1m (5000..5001).
        assert bars_45m[0].open == 6100.0
        assert bars_45m[0].low == 6090.0
        assert bars_45m[0].volume == 300.0
        cov_45m = await sqlite.get_coverage_intervals(key_45m)
        assert any(r.status == "COMPLETE" for r in cov_45m)
        assert not any(r.status == "CORRUPTED" for r in cov_45m)
        assert svc.get_status_snapshot()["feed_state"] == "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_case_a_and_b_raise_stale_generation_abort_when_parquet_mutations_blocked(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-002): When commit_paired_repair returns False solely because commit_guard()
    flipped (e.g., _parquet_mutations_blocked=True while _generation and contract generation
    remain unchanged), both Case A and Case B must raise _StaleGenerationAbort and preserve
    CORRUPTED without releasing the contract to LIVE.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    t_1800 = _et_ts(2026, 3, 2, 18, 0)
    t_1805 = t_1800 + 5 * 60
    t_1815 = t_1800 + 15 * 60
    t_1830 = t_1800 + 30 * 60
    t_1845 = t_1800 + 45 * 60
    t_now = t_1845 + 60

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        # 1) Case A: 15m clean bars present + 1m ancient PROVIDER_GAP + 45m CORRUPTED.
        await parquet.upsert_bars(
            key_15m,
            [
                OHLCVBar(t_1800, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1815, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1830, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
            ],
        )
        await sqlite.record_coverage(key_15m, t_1800, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, t_1830)
        await sqlite.record_coverage(
            key_1m, t_1805, t_1805 + 180, status="PROVIDER_GAP", truncated=False, provider_gap=True
        )
        await parquet.upsert_bars(
            key_45m,
            [OHLCVBar(t_1800, 9999.0, 9999.0, 9999.0, 9999.0, 1.0, is_closed=True)],
        )
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
        await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])

        hub = _ConnectedStubHub([CID_MES])
        rest_stub = _RangeRestStub(omit_minutes={t_1805, t_1805 + 60, t_1805 + 120})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-002")
            svc = LiveFeedService(
                settings,
                auth,
                rest_stub,
                parquet,
                sqlite,
                aggregator=BarAggregator(timeframes=("1m", "15m", "45m")),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "15m", "45m"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.run_startup_integrity_barrier(now_utc=t_now)
            orig_commit = sqlite.commit_paired_repair
            orig_recover_htf = svc._recover_higher_timeframes_from_1m
            observed_aborts: list[str] = []

            async def _spy_recover_htf(*args: Any, **kwargs: Any) -> Any:
                try:
                    return await orig_recover_htf(*args, **kwargs)
                except _StaleGenerationAbort:
                    observed_aborts.append("aborted")
                    raise

            async def _block_before_45m_commit(
                k: StorageDatasetKey, *args: Any, **kwargs: Any
            ) -> bool:
                if k == key_45m:
                    svc._parquet_mutations_blocked = True
                return await orig_commit(k, *args, **kwargs)

            monkeypatch.setattr(svc, "_recover_higher_timeframes_from_1m", _spy_recover_htf)
            monkeypatch.setattr(sqlite, "commit_paired_repair", _block_before_45m_commit)

            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert observed_aborts == ["aborted"]
            assert any(
                r.status == "CORRUPTED" for r in await sqlite.get_coverage_intervals(key_45m)
            )
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"

            # 2) Case B: drop 15m COMPLETE coverage and reset _parquet_mutations_blocked=False.
            svc._parquet_mutations_blocked = False
            observed_aborts.clear()
            with sqlite._lock:
                conn = sqlite._ensure_conn_locked()
                conn.execute("DELETE FROM coverage_intervals WHERE timeframe = '15m'")
                conn.commit()

            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert observed_aborts == ["aborted"]
            cov_b = await sqlite.get_coverage_intervals(key_45m)
            assert any(r.status == "CORRUPTED" for r in cov_b)
            assert not any(r.status == "PROVIDER_GAP" for r in cov_b)
            assert svc.get_status_snapshot()["feed_state"] != "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_legacy_fence_seq_zero_backfill_and_split_interval_retention(
    tmp_path: Path,
) -> None:
    """Contract (P1-001 & R03-RETENTION-01):
    1. SqliteStore.initialize() backfills legacy COMPLETE coverage_intervals rows with
       fence_seq=0 to the MAX overlapping fence_seq BEFORE running cold-path retention pruning,
       so stale fence_seq commits remain rejected even after pruning old fence_log rows.
    2. Runtime pruning (cold_startup=False) recognizes split adjacent coverage_intervals
       whose union covers a wider coverage_fence_log row, while still preserving uncovered rows.
    """
    # 1) Legacy fence_seq=0 COMPLETE row + 2,501 old coverage_fence_log rows -> initialize().
    legacy_db = tmp_path / "legacy_backfill.db"
    coord = _StoragePublicationCoordinator()
    sqlite_setup = SqliteStore(legacy_db, coordinator=coord)
    sqlite_setup.initialize()
    sqlite_setup.close()

    old_ts = 1_000
    raw = sqlite3.connect(legacy_db)
    try:
        raw.execute(
            """
            INSERT INTO coverage_intervals (
                provider, live_mode, contract_id, timeframe,
                start_ts, end_ts, status, quarantined_count,
                truncated, provider_gap, fence_seq, updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, 'COMPLETE', 0, 0, 0, 0, ?)
            """,
            ("topstepx", 0, CID_MES, "45m", 0, 300, old_ts),
        )
        raw.executemany(
            """
            INSERT INTO coverage_fence_log (
                provider, live_mode, contract_id, timeframe,
                start_ts, end_ts, fence_seq, status, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
            """,
            [("topstepx", 0, CID_MES, "45m", 0, 300, seq, old_ts) for seq in range(1, 2502)],
        )
        raw.commit()
    finally:
        raw.close()

    sqlite_migrated = SqliteStore(legacy_db, coordinator=coord)
    sqlite_migrated.initialize()
    try:
        key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")
        with sqlite_migrated._lock:
            conn = sqlite_migrated._ensure_conn_locked()
            ci_seq = conn.execute(
                """
                SELECT fence_seq FROM coverage_intervals
                WHERE contract_id = ? AND timeframe = '45m' AND start_ts = 0 AND end_ts = 300
                """,
                (CID_MES,),
            ).fetchone()[0]
            log_count, max_seq = conn.execute(
                "SELECT COUNT(*), MAX(fence_seq) FROM coverage_fence_log"
            ).fetchone()
        assert int(ci_seq) == 2501
        assert int(max_seq) == 2501
        assert int(log_count) < 2501
        # Stale commit below backfilled fence_seq must be rejected!
        assert not await sqlite_migrated.commit_paired_repair(
            key_45m, 0, 300, fence_seq=100, parquet_write=None
        )
    finally:
        sqlite_migrated.close()

    # 2) Runtime retention (cold_startup=False) with split adjacent coverage_intervals.
    split_db = tmp_path / "split_retention.db"
    sqlite_split = SqliteStore(split_db, coordinator=_StoragePublicationCoordinator())
    sqlite_split.initialize()
    try:
        now_ts = 1_000_000
        with sqlite_split._lock:
            conn = sqlite_split._ensure_conn_locked()
            conn.execute(
                """
                INSERT INTO coverage_intervals (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, status, quarantined_count,
                    truncated, provider_gap, fence_seq, updated_at_utc
                ) VALUES
                ('topstepx', 0, ?, '45m', 0, 150, 'COMPLETE', 0, 0, 0, 300, ?),
                ('topstepx', 0, ?, '45m', 150, 300, 'COMPLETE', 0, 0, 0, 400, ?)
                """,
                (CID_MES, old_ts, CID_MES, old_ts),
            )
            # Covered wider rows [0, 300) (fence_seq 1..10 and 200 <= 300 & 400) -> prunable.
            # Uncovered wider row [0, 400) (fence_seq=250) -> NOT fully covered, preserved!
            # Stream & global max sentinel [0, 300) (fence_seq=400) -> preserved!
            conn.executemany(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'COMPLETE', ?)
                """,
                [
                    ("topstepx", 0, CID_MES, "45m", 0, 300, seq, old_ts)
                    for seq in (*range(1, 11), 200, 400)
                ]
                + [("topstepx", 0, CID_MES, "45m", 0, 400, 250, old_ts)],
            )
            conn.commit()

        deleted = sqlite_split.prune_coverage_fence_log_sync(
            retention_sec=86_400, max_rows=2, now_utc=now_ts, cold_startup=False
        )
        assert deleted == 11
        with sqlite_split._lock:
            conn = sqlite_split._ensure_conn_locked()
            remaining = [
                tuple(r)
                for r in conn.execute(
                    "SELECT start_ts, end_ts, fence_seq FROM coverage_fence_log ORDER BY fence_seq"
                ).fetchall()
            ]
        assert remaining == [(0, 400, 250), (0, 300, 400)]
    finally:
        sqlite_split.close()


@pytest.mark.asyncio
async def test_fence_log_pruning_scales_n_log_n_and_handles_multipiece_terminal_coalescing(
    tmp_path: Path,
) -> None:
    """Contract (P2-R03-01, P1-01, P2-R03-02):
    1. Runtime pruning of 4,000 disjoint fence_log rows + 100 two-piece (TRUNCATED + COMPLETE)
       completed repairs runs in O(N log N) without O(N^2) scans (< 0.5s).
    2. A REPAIR_IN_PROGRESS [base, base+300) row terminated by two adjacent pieces
       (TRUNCATED [base, base+150) + COMPLETE [base+150, base+300)) at the same fence_seq
       is recognized as terminated and pruned, while an active unterminated REPAIR_IN_PROGRESS
       row and stream/global MAX(fence_seq) are preserved.
    """
    db_path = tmp_path / "nlogn_prune.db"
    sqlite = SqliteStore(db_path, coordinator=_StoragePublicationCoordinator())
    sqlite.initialize()
    try:
        old_ts = 1_000
        now_ts = 1_000_000
        ci_rows: list[tuple[str, int, str, str, int, int, str, int, int]] = []
        log_rows: list[tuple[str, int, str, str, int, int, int, str, int]] = []

        # 4,000 disjoint superseded COMPLETE rows covered by matching coverage_intervals.
        for i in range(4_000):
            s_ts = i * 100
            e_ts = s_ts + 60
            seq = i + 1
            ci_rows.append(("topstepx", 0, CID_MES, "45m", s_ts, e_ts, "COMPLETE", seq, old_ts))
            log_rows.append(("topstepx", 0, CID_MES, "45m", s_ts, e_ts, seq, "COMPLETE", old_ts))

        # 1 active unterminated REPAIR_IN_PROGRESS at fence_seq=4500.
        log_rows.append(
            (
                "topstepx",
                0,
                CID_MES,
                "45m",
                9_000_000,
                9_000_300,
                4_500,
                "REPAIR_IN_PROGRESS",
                old_ts,
            )
        )

        # 100 two-piece completed repairs (fence_seq 5000..5099).
        for i in range(100):
            base = 5_000_000 + i * 1_000
            seq = 5_000 + i
            ci_rows.append(
                ("topstepx", 0, CID_MES, "45m", base, base + 150, "TRUNCATED", seq, old_ts)
            )
            ci_rows.append(
                ("topstepx", 0, CID_MES, "45m", base + 150, base + 300, "COMPLETE", seq, old_ts)
            )
            log_rows.append(
                ("topstepx", 0, CID_MES, "45m", base, base + 300, seq, "REPAIR_IN_PROGRESS", old_ts)
            )
            log_rows.append(
                ("topstepx", 0, CID_MES, "45m", base, base + 150, seq, "TRUNCATED", old_ts)
            )
            log_rows.append(
                ("topstepx", 0, CID_MES, "45m", base + 150, base + 300, seq, "COMPLETE", old_ts)
            )

        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            conn.executemany(
                """
                INSERT INTO coverage_intervals (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, status, quarantined_count,
                    truncated, provider_gap, fence_seq, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?)
                """,
                ci_rows,
            )
            conn.executemany(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                log_rows,
            )
            conn.commit()

        t0 = time.perf_counter()
        deleted = sqlite.prune_coverage_fence_log_sync(
            retention_sec=86_400, max_rows=5, now_utc=now_ts, cold_startup=False
        )
        elapsed = time.perf_counter() - t0
        assert elapsed < 0.5
        assert deleted == 4_299
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            rem = [
                (int(r["fence_seq"]), str(r["status"]))
                for r in conn.execute(
                    "SELECT fence_seq, status FROM coverage_fence_log ORDER BY fence_seq, id"
                ).fetchall()
            ]
        assert rem == [(4_500, "REPAIR_IN_PROGRESS"), (5_099, "COMPLETE")]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_case_a_heals_when_15m_complete_covers_bucket_despite_partial_unrecorded_1m(
    tmp_path: Path,
) -> None:
    """Contract (P1-03): Case A must heal a CORRUPTED HTF bucket when 15m is verified
    COMPLETE over [b_s, b_e) and 1m has an ancient non-truncated PROVIDER_GAP overlap, even
    when 1m outside the backfill window has unrecorded (missing) coverage intervals.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    t_1800 = _et_ts(2026, 3, 2, 18, 0)
    t_1810 = t_1800 + 10 * 60
    t_1813 = t_1800 + 13 * 60
    t_1815 = t_1800 + 15 * 60
    t_1830 = t_1800 + 30 * 60
    t_1835 = t_1800 + 35 * 60
    t_1845 = t_1800 + 45 * 60
    t_now = t_1845 + 60

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        await parquet.upsert_bars(
            key_15m,
            [
                OHLCVBar(t_1800, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1815, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1830, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
            ],
        )
        await sqlite.record_coverage(key_15m, t_1800, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, t_1830)

        # Leave [t_1800, t_1810) and [t_1813, t_1835) UNRECORDED on 1m!
        # Only ancient [t_1810, t_1813) PGAP + [t_1835, t_1845) COMPLETE exist.
        await sqlite.record_coverage(
            key_1m, t_1810, t_1813, status="PROVIDER_GAP", truncated=False, provider_gap=True
        )
        await sqlite.record_coverage(key_1m, t_1835, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1845 - 60, force=True)

        await parquet.upsert_bars(
            key_45m,
            [OHLCVBar(t_1800, 9999.0, 9999.0, 9999.0, 9999.0, 1.0, is_closed=True)],
        )
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
        await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])

        hub = _ConnectedStubHub([CID_MES])
        rest_stub = _RangeRestStub(omit_minutes={t_1810, t_1810 + 60, t_1810 + 120})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-03")
            svc = LiveFeedService(
                settings,
                auth,
                rest_stub,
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
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

        bars_45m = await parquet.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845)
        assert len(bars_45m) == 1
        assert bars_45m[0].open == 6100.0
        assert bars_45m[0].volume == 300.0
        cov_45m = await sqlite.get_coverage_intervals(key_45m)
        assert any(r.status == "COMPLETE" for r in cov_45m)
        assert not any(r.status == "CORRUPTED" for r in cov_45m)
        assert svc.get_status_snapshot()["feed_state"] == "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_case_a_rejects_invalid_15m_source_bar_and_preserves_corrupted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P2-R04-01): If any 15m source bar overlapping [b_s, b_e) fails
    validate_ohlcv_bar (e.g. negative volume -5.0), Case A must skip that bucket and
    preserve CORRUPTED rather than healing from invalid data or downgrading to Case B.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    t_1800 = _et_ts(2026, 3, 2, 18, 0)
    t_1805 = t_1800 + 5 * 60
    t_1808 = t_1800 + 8 * 60
    t_1815 = t_1800 + 15 * 60
    t_1830 = t_1800 + 30 * 60
    t_1845 = t_1800 + 45 * 60
    t_now = t_1845 + 60

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        await parquet.upsert_bars(
            key_15m,
            [
                OHLCVBar(t_1800, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1815, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1830, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
            ],
        )
        await sqlite.record_coverage(key_15m, t_1800, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, t_1830)

        await sqlite.record_coverage(key_1m, t_1800, t_1805, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, t_1805, t_1808, status="PROVIDER_GAP", truncated=False, provider_gap=True
        )
        await sqlite.record_coverage(key_1m, t_1808, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1845 - 60, force=True)

        await parquet.upsert_bars(
            key_45m,
            [OHLCVBar(t_1800, 9999.0, 9999.0, 9999.0, 9999.0, 1.0, is_closed=True)],
        )
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
        await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])

        orig_read_bars = parquet.read_bars

        async def _inject_invalid_15m_vol(
            k: StorageDatasetKey, *args: Any, **kwargs: Any
        ) -> list[OHLCVBar]:
            bars = await orig_read_bars(k, *args, **kwargs)
            if k == key_15m:
                return [
                    OHLCVBar(b.time, b.open, b.high, b.low, b.close, -5.0, is_closed=b.is_closed)
                    if b.time == t_1815
                    else b
                    for b in bars
                ]
            return bars

        monkeypatch.setattr(parquet, "read_bars", _inject_invalid_15m_vol)

        hub = _ConnectedStubHub([CID_MES])
        rest_stub = _RangeRestStub(omit_minutes={t_1805, t_1805 + 60, t_1805 + 120})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p2-r04-01")
            svc = LiveFeedService(
                settings,
                auth,
                rest_stub,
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
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

        cov_45m = await sqlite.get_coverage_intervals(key_45m)
        assert any(r.status == "CORRUPTED" for r in cov_45m)
        assert not any(r.status == "COMPLETE" for r in cov_45m)
        cov_15m = await sqlite.get_coverage_intervals(key_15m)
        assert any(
            r.status == "CORRUPTED" and r.start_ts == t_1815 and r.end_ts == t_1830
            for r in cov_15m
        )
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            qi_codes = [
                str(r["issue_code"])
                for r in conn.execute(
                    "SELECT issue_code FROM data_quality_issues WHERE timeframe = '15m'"
                ).fetchall()
            ]
        assert qi_codes
        assert svc.get_status_snapshot()["feed_state"] != "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_trailing_pgap_delete_guard_preserves_concurrently_repaired_complete_bar(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-02): If a concurrent writer repairs an HTF PROVIDER_GAP interval to
    COMPLETE before trailing qualified_pgap_htf Parquet deletion runs, _htf_del_fence_guard
    (via is_span_provider_gap_only_sync under Parquet's write lock) must abort deletion and
    preserve the newly repaired COMPLETE bar.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    t_1800 = _et_ts(2026, 3, 2, 18, 0)
    t_1805 = t_1800 + 5 * 60
    t_1808 = t_1800 + 8 * 60
    t_1845 = t_1800 + 45 * 60
    t_now = t_1845 + 60

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        await sqlite.record_coverage(key_1m, t_1800, t_1805, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, t_1805, t_1808, status="PROVIDER_GAP", truncated=False, provider_gap=True
        )
        await sqlite.record_coverage(key_1m, t_1808, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1845 - 60, force=True)

        # Pre-existing 45m PROVIDER_GAP with a stale bar so trailing qualified_pgap_htf triggers.
        stale_bar = OHLCVBar(t_1800, 9999.0, 9999.0, 9999.0, 9999.0, 1.0, is_closed=True)
        await parquet.upsert_bars(key_45m, [stale_bar])
        await sqlite.record_coverage(
            key_45m, t_1800, t_1845, status="PROVIDER_GAP", truncated=False, provider_gap=True
        )
        await sqlite.upsert_watermark(key_45m, t_1800, force=True)

        repaired_bar = OHLCVBar(t_1800, 6200.0, 6210.0, 6190.0, 6205.0, 50.0, is_closed=True)
        orig_delete = parquet.delete_bars_in_ranges
        concurrent_repair_fired = False

        async def _concurrent_complete_before_pgap_delete(
            k: StorageDatasetKey,
            ranges: Any,
            *args: Any,
            **kwargs: Any,
        ) -> int:
            nonlocal concurrent_repair_fired
            if k == key_45m and not concurrent_repair_fired:
                concurrent_repair_fired = True
                # Simulate a concurrent writer committing valid COMPLETE coverage + bar.
                # Temporarily clear active fence guard to write the concurrent repair, then
                # delegate back to orig_delete under the caller's _htf_del_fence_guard!
                with coord.active_fence_guard(lambda: True):
                    await parquet.upsert_bars(key_45m, [repaired_bar])
                await sqlite.record_coverage(
                    key_45m, t_1800, t_1845, status="COMPLETE", heal_existing=True
                )
            return await orig_delete(k, ranges, *args, **kwargs)

        monkeypatch.setattr(
            parquet, "delete_bars_in_ranges", _concurrent_complete_before_pgap_delete
        )

        hub = _ConnectedStubHub([CID_MES])
        rest_stub = _RangeRestStub(omit_minutes={t_1805, t_1805 + 60, t_1805 + 120})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-02")
            svc = LiveFeedService(
                settings,
                auth,
                rest_stub,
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
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

        assert concurrent_repair_fired is True
        bars_45m = await parquet.read_bars(key_45m, start_ts=t_1800, end_ts=t_1845)
        assert len(bars_45m) == 1
        assert bars_45m[0].open == 6200.0
        cov_45m = await sqlite.get_coverage_intervals(key_45m)
        assert any(r.status == "COMPLETE" for r in cov_45m)
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_interval_cover_dsu_and_descending_disjoint_pruning(
    tmp_path: Path,
) -> None:
    """Contract (P1-01 & P2-R03-01):
    1. _IntervalCoverDSU marks and queries coalesced adjacent intervals in amortized O(alpha(N)).
    2. Pruning 20,000 disjoint rows whose timestamps strictly decrease as fence_seq descends
       (worst case for list-slice shifting) completes within a Windows-safe 3.0s ceiling via
       _IntervalCoverDSU (catching O(N^2) regressions taking >15s).
    """
    from app.storage.sqlite_store import _IntervalCoverDSU

    dsu = _IntervalCoverDSU([0, 10, 20, 30, 40])
    dsu.mark_covered(20, 30)
    dsu.mark_covered(0, 20)
    assert dsu.is_covered(0, 30) is True
    assert dsu.is_covered(0, 40) is False
    assert dsu.is_covered(10, 10) is False

    # Verify O(alpha(N)) path compression across 1,000 reverse-ordered adjacent intervals.
    rev_n = 1_000
    dsu_rev = _IntervalCoverDSU([i * 10 for i in range(rev_n + 1)])
    for i in range(rev_n - 1, -1, -1):
        dsu_rev.mark_covered(i * 10, (i + 1) * 10)
    assert dsu_rev.is_covered(0, rev_n * 10) is True
    assert dsu_rev._find(0) == rev_n
    assert all(p == rev_n for p in dsu_rev._parent[:-1])

    db_path = tmp_path / "dsu_20k.db"
    sqlite = SqliteStore(db_path, coordinator=_StoragePublicationCoordinator())
    sqlite.initialize()
    try:
        old_ts = 1_000
        now_ts = 1_000_000
        n_rows = 20_000
        ci_rows = [
            ("topstepx", 0, CID_MES, "45m", i * 100, i * 100 + 60, "COMPLETE", i + 1, old_ts)
            for i in range(n_rows)
        ]
        log_rows = [
            ("topstepx", 0, CID_MES, "45m", i * 100, i * 100 + 60, i + 1, "COMPLETE", old_ts)
            for i in range(n_rows)
        ]
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            conn.executemany(
                """
                INSERT INTO coverage_intervals (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, status, quarantined_count,
                    truncated, provider_gap, fence_seq, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?)
                """,
                ci_rows,
            )
            conn.executemany(
                """
                INSERT INTO coverage_fence_log (
                    provider, live_mode, contract_id, timeframe,
                    start_ts, end_ts, fence_seq, status, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                log_rows,
            )
            conn.commit()

        t0 = time.perf_counter()
        deleted = sqlite.prune_coverage_fence_log_sync(
            retention_sec=86_400, max_rows=5, now_utc=now_ts, cold_startup=False
        )
        elapsed = time.perf_counter() - t0
        assert elapsed < 3.0
        assert deleted == n_rows - 1
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            rem = [
                int(r["fence_seq"])
                for r in conn.execute("SELECT fence_seq FROM coverage_fence_log").fetchall()
            ]
        assert rem == [n_rows]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_case_a_rejects_off_boundary_15m_source_bar_and_preserves_corrupted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P2-R05-01): An off-boundary 15m source bar (e.g. +1s timestamp offset)
    inside [b_s, b_e) must reject Case A and preserve CORRUPTED on the HTF bucket.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    t_1800 = _et_ts(2026, 3, 2, 18, 0)
    t_1805 = t_1800 + 5 * 60
    t_1808 = t_1800 + 8 * 60
    t_1815 = t_1800 + 15 * 60
    t_1830 = t_1800 + 30 * 60
    t_1845 = t_1800 + 45 * 60
    t_now = t_1845 + 60

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        await parquet.upsert_bars(
            key_15m,
            [
                OHLCVBar(t_1800, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1815, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
                OHLCVBar(t_1830, 6100.0, 6110.0, 6090.0, 6105.0, 100.0, is_closed=True),
            ],
        )
        await sqlite.record_coverage(key_15m, t_1800, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, t_1830)

        await sqlite.record_coverage(key_1m, t_1800, t_1805, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, t_1805, t_1808, status="PROVIDER_GAP", truncated=False, provider_gap=True
        )
        await sqlite.record_coverage(key_1m, t_1808, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1845 - 60, force=True)

        await parquet.upsert_bars(
            key_45m,
            [OHLCVBar(t_1800, 9999.0, 9999.0, 9999.0, 9999.0, 1.0, is_closed=True)],
        )
        await sqlite.commit_quarantine_rule_a(key_45m, t_1800, t_1845, quarantined_count=1)
        await sqlite.add_startup_pending_fences(key_45m, [(0, t_1845, "unknown_floor")])

        orig_read_bars = parquet.read_bars

        async def _inject_off_boundary_15m(
            k: StorageDatasetKey, *args: Any, **kwargs: Any
        ) -> list[OHLCVBar]:
            bars = await orig_read_bars(k, *args, **kwargs)
            if k == key_15m:
                return [
                    OHLCVBar(
                        b.time + 1, b.open, b.high, b.low, b.close, b.volume, is_closed=b.is_closed
                    )
                    if b.time == t_1815
                    else b
                    for b in bars
                ]
            return bars

        monkeypatch.setattr(parquet, "read_bars", _inject_off_boundary_15m)

        hub = _ConnectedStubHub([CID_MES])
        rest_stub = _RangeRestStub(omit_minutes={t_1805, t_1805 + 60, t_1805 + 120})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p2-r05-01")
            svc = LiveFeedService(
                settings,
                auth,
                rest_stub,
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
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

        cov_45m = await sqlite.get_coverage_intervals(key_45m)
        assert any(r.status == "CORRUPTED" for r in cov_45m)
        assert not any(r.status == "COMPLETE" for r in cov_45m)
        cov_15m = await sqlite.get_coverage_intervals(key_15m)
        assert any(
            r.status == "CORRUPTED" and r.start_ts == t_1815 and r.end_ts == t_1830
            for r in cov_15m
        )
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            qi_codes = [
                str(r["issue_code"])
                for r in conn.execute(
                    "SELECT issue_code FROM data_quality_issues WHERE timeframe = '15m'"
                ).fetchall()
            ]
        assert "unaligned_bar_timestamp" in qi_codes
        assert svc.get_status_snapshot()["feed_state"] != "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_htf_watermark_upsert_generation_bump_aborts_before_mutating_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-03): A generation bump during await self._sqlite.upsert_watermark(key_htf, ...)
    must raise _StaleGenerationAbort before mutating c_state.watermarks[htf] or calling
    aggregator.set_last_closed_time.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    t_1800 = _et_ts(2026, 3, 2, 18, 0)
    t_1845 = t_1800 + 45 * 60
    t_now = t_1845 + 60

    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MES, "45m")

    try:
        bars_1m = [
            OHLCVBar(t_1800 + i * 60, 6000.0, 6005.0, 5995.0, 6002.0, 5.0, is_closed=True)
            for i in range(45)
        ]
        await parquet.upsert_bars(key_1m, bars_1m)
        await sqlite.record_coverage(key_1m, t_1800, t_1845, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_1845 - 60, force=True)

        hub = _ConnectedStubHub([CID_MES])
        rest_stub = _RangeRestStub()
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-03-wm")
            svc = LiveFeedService(
                settings,
                auth,
                rest_stub,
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

            orig_upsert_wm = sqlite.upsert_watermark
            orig_recover_htf = svc._recover_higher_timeframes_from_1m
            orig_set_last_closed = svc._aggregator.set_last_closed_time
            aborted = False
            mutated_after_wm: list[str] = []

            async def _bump_on_45m_wm(k: StorageDatasetKey, *args: Any, **kwargs: Any) -> Any:
                res = await orig_upsert_wm(k, *args, **kwargs)
                if k == key_45m:
                    svc._generation += 1
                return res

            async def _spy_recover_htf(*args: Any, **kwargs: Any) -> Any:
                nonlocal aborted
                try:
                    return await orig_recover_htf(*args, **kwargs)
                except _StaleGenerationAbort:
                    aborted = True
                    raise

            def _spy_set_last_closed(
                cid_arg: str,
                live_arg: bool,
                tf_arg: str,
                ts_arg: int,
                *,
                authoritative: bool = False,
            ) -> None:
                if tf_arg == "45m" and authoritative:
                    mutated_after_wm.append(f"set_last_closed:{ts_arg}")
                orig_set_last_closed(
                    cid_arg, live_arg, tf_arg, ts_arg, authoritative=authoritative
                )

            monkeypatch.setattr(sqlite, "upsert_watermark", _bump_on_45m_wm)
            monkeypatch.setattr(svc, "_recover_higher_timeframes_from_1m", _spy_recover_htf)
            monkeypatch.setattr(svc._aggregator, "set_last_closed_time", _spy_set_last_closed)

            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            assert aborted is True
            assert mutated_after_wm == []
            assert "45m" not in svc._contracts[CID_MES].watermarks
    finally:
        sqlite.close()
