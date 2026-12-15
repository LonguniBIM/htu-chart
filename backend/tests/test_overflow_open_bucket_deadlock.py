"""Regression tests for open-bucket overflow CORRUPTED/journal deadlock (F03, R05)."""

from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    bucket_bounds,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
    timeframe_seconds,
)
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.publication import PairedRepairAbortedError, _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.signalr_hub import SignalRTickEvent

_NY_TZ = ZoneInfo("America/New_York")
CID_MES = "CON.F.US.MES.H27"
RECOVERY_TFS = ("1m", "5m", "15m", "135m", "405m", "1d")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


class _ConnectedStubHub:
    def __init__(self, contracts: list[str], *, live_mode: bool = True) -> None:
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
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-open-bucket"})
    )


@pytest.mark.asyncio
async def test_overflow_does_not_persist_corrupted_or_journal_for_open_1d_bucket(
    tmp_path: Path,
) -> None:
    """Contract: Overflow writes durable CORRUPTED + journal only for closed or 1m buckets.

    Defect caught: _record_contract_recovery_overflow persisting CORRUPTED coverage and
    close_intent_journal entries for still-open 1d/HTF buckets (b_end > ref_now), causing
    a 23-hour DEGRADED deadlock until daily session close.
    """
    t_now = _et_ts(2026, 12, 14, 18, 10, 30)
    tick_ts = _et_ts(2026, 12, 14, 18, 9, 30)
    clock_ref = [t_now]

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MES], live_mode=True)

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-open-ovf", live=True)
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=RECOVERY_TFS,
                clock=lambda: clock_ref[0],
            )
            await svc.set_active_contracts([CID_MES], live_mode=True)
            c_state = svc._contracts[CID_MES]
            c_state.state = "RECOVERING"

            svc._record_contract_recovery_overflow(
                c_state,
                tick=SignalRTickEvent(
                    CID_MES,
                    True,
                    tick_ts,
                    6000.5,
                    2.0,
                    "GatewayTrade",
                    time.monotonic(),
                ),
                eff_now=t_now,
            )
            await svc.flush_pending_tasks()

            day_start, day_end = bucket_bounds(tick_ts, "1d", root_symbol="MES")
            m1_start, m1_end = bucket_bounds(tick_ts, "1m", root_symbol="MES")
            assert m1_end <= t_now
            assert day_end > t_now
            assert (day_start, day_end) in c_state.affected_intervals.get("1d", set())
            assert (m1_start, m1_end) in c_state.affected_intervals.get("1m", set())

            key_1m = StorageDatasetKey("topstepx", True, CID_MES, "1m")
            key_1d = StorageDatasetKey("topstepx", True, CID_MES, "1d")

            cov_1m = await sqlite.get_coverage_intervals(key_1m)
            assert any(
                iv.status == "CORRUPTED" and iv.start_ts == m1_start and iv.end_ts == m1_end
                for iv in cov_1m
            )

            cov_1d = await sqlite.get_coverage_intervals(key_1d)
            assert not any(iv.status == "CORRUPTED" for iv in cov_1d)

            j_path = Path(settings.data_dir) / "close_intent_journal.json"
            assert j_path.exists()
            j_data = json.loads(j_path.read_text(encoding="utf-8"))
            entries = list(j_data.get("entries", {}).values())
            assert any(e.get("timeframe") == "1m" for e in entries)
            assert not any(e.get("timeframe") == "1d" for e in entries)
            for open_tf in ("15m", "135m", "405m"):
                assert not any(e.get("timeframe") == open_tf for e in entries)
                cov_open = await sqlite.get_coverage_intervals(
                    StorageDatasetKey("topstepx", True, CID_MES, open_tf)
                )
                assert not any(iv.status == "CORRUPTED" for iv in cov_open)

            # Follow-up clean recovery at 18:11:00 EST heals 1m/5m and releases MES to LIVE.
            clock_ref[0] = _et_ts(2026, 12, 14, 18, 11, 0)
            await svc.trigger_contract_recovery(CID_MES, now_utc=clock_ref[0])
            await svc.flush_pending_tasks()
            assert c_state.state == "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_recovery_self_heals_preexisting_unclosed_1d_corrupted_and_startup_fence(
    tmp_path: Path,
) -> None:
    """Contract: Clean recovery heals unclosed 1d CORRUPTED, journal, and startup fence.

    Defect caught: Pre-existing unclosed 1d CORRUPTED row + startup_pending_fences +
    close_intent_journal entry (start_ts >= closed_end, end_ts > now_utc) never cleared
    during clean recovery, trapping contract in DEGRADED with scanner_ready=False.
    """
    day_open, day_close = bucket_bounds(
        _et_ts(2026, 12, 14, 18, 0, 0), "1d", root_symbol="MES"
    )
    t_rec = _et_ts(2026, 12, 15, 5, 45, 0)
    assert latest_closed_bucket_end_utc(t_rec, "1d", root_symbol="MES") == day_open
    assert day_close > t_rec

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MES], live_mode=True)

    try:
        key_1m = StorageDatasetKey("topstepx", True, CID_MES, "1m")
        key_1d = StorageDatasetKey("topstepx", True, CID_MES, "1d")

        # Seed prior clean 1m & 1d history before day_open.
        prev_day_open, prev_day_close = bucket_bounds(
            day_open - 3600 * 2, "1d", root_symbol="MES"
        )
        await parquet.upsert_bars(
            key_1d,
            [OHLCVBar(prev_day_open, 5990.0, 6005.0, 5985.0, 6000.0, 100.0, is_closed=True)],
            root_symbol="MES",
            now_utc=prev_day_close,
        )
        await sqlite.record_coverage(key_1d, prev_day_open, prev_day_close, status="COMPLETE")
        await sqlite.upsert_watermark(key_1d, prev_day_open)

        seed_1m_start = day_open - 300
        seed_1m_bars = [
            OHLCVBar(ts, 5999.0, 6001.0, 5998.0, 6000.0, 5.0, is_closed=True)
            for ts in range(seed_1m_start, day_open, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        if seed_1m_bars:
            await parquet.upsert_bars(
                key_1m, seed_1m_bars, root_symbol="MES", now_utc=day_open
            )
            await sqlite.record_coverage(
                key_1m, seed_1m_bars[0].time, seed_1m_bars[-1].time + 60, status="COMPLETE"
            )
            await sqlite.upsert_watermark(key_1m, seed_1m_bars[-1].time)

        # Seed pre-existing unclosed 1d CORRUPTED + startup_pending_fences + close_intent_journal.
        await sqlite.record_coverage(
            key_1d, day_open, day_close, status="CORRUPTED", quarantined_count=1
        )
        await sqlite.add_startup_pending_fences(
            key_1d, [(day_open, day_close, "journal_close_intent")]
        )
        j_path = Path(settings.data_dir) / "close_intent_journal.json"
        j_path.parent.mkdir(parents=True, exist_ok=True)
        j_id = LiveFeedService._journal_entry_id(key_1d, day_open, day_close)
        j_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "entries": {
                        j_id: {
                            "provider": "topstepx",
                            "contract_id": CID_MES,
                            "live_mode": True,
                            "timeframe": "1d",
                            "interval_start": day_open,
                            "interval_end": day_close,
                            "root_symbol": "MES",
                            "created_at_utc": _et_ts(2026, 12, 14, 18, 10, 30),
                        }
                    },
                }
            ),
            encoding="utf-8",
        )

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-self-heal", live=True)
            svc = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=RECOVERY_TFS,
                scanner_enabled=True,
                scanner_symbols=("MES",),
                scanner_bootstrap_days=2,
                clock=lambda: t_rec,
            )
            svc._running = True
            svc._scanner_contracts = {CID_MES: "MES"}
            await svc.set_active_contracts([CID_MES], live_mode=True)
            await svc.run_startup_integrity_barrier(now_utc=t_rec)

            await svc.trigger_contract_recovery(CID_MES, now_utc=t_rec)
            await svc.flush_pending_tasks()

            c_state = svc._contracts[CID_MES]
            assert c_state.state == "LIVE"
            snap = svc.get_status_snapshot()
            assert snap["contracts"][CID_MES]["scanner_ready"] is True
            assert snap["scanner"]["contracts"][CID_MES]["ready"] is True

            cov_1d = await sqlite.get_coverage_intervals(key_1d)
            assert not any(
                iv.status == "CORRUPTED" and iv.start_ts == day_open and iv.end_ts == day_close
                for iv in cov_1d
            )
            assert await sqlite.get_startup_pending_fences(key=key_1d) == []
            assert svc._has_journal_entries_for_contract(CID_MES, True) is False
            assert svc._dirty_startup_active is False
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_clear_unclosed_corrupted_preserves_closed_corrupted_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: clear_unclosed_corrupted_coverage preserves closed & non-CORRUPTED rows.

    Defect caught: Deleting closed-bar CORRUPTED rows (start_ts < closed_end_ts or
    end_ts <= now_utc) or non-CORRUPTED rows, or skipping rollback/coordinator notify.
    """
    closed_end = _et_ts(2026, 12, 14, 18, 0, 0)
    now_utc = _et_ts(2026, 12, 15, 5, 45, 0)
    day_close = _et_ts(2026, 12, 15, 17, 0, 0)

    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    sqlite._coordinator = coord
    key = StorageDatasetKey("topstepx", True, CID_MES, "1d")
    other_key = StorageDatasetKey("topstepx", True, "CON.F.US.MNQ.H27", "1d")
    span_key = StorageDatasetKey("topstepx", True, "CON.F.US.MYM.H27", "1d")

    try:
        # Closed historical CORRUPTED (start_ts < closed_end, end_ts <= now_utc)
        await sqlite.record_coverage(
            key, closed_end - 86400, closed_end - 3600, status="CORRUPTED", quarantined_count=1
        )
        # Closed boundary CORRUPTED (start_ts >= closed_end, end_ts == now_utc -> NOT > now_utc)
        await sqlite.record_coverage(
            key, closed_end, now_utc, status="CORRUPTED", quarantined_count=1
        )
        # Non-CORRUPTED unclosed intervals (must never be touched)
        await sqlite.record_coverage(key, now_utc, now_utc + 3600, status="TRUNCATED")
        await sqlite.record_coverage(
            key, now_utc + 3600, now_utc + 7200, status="PROVIDER_GAP", provider_gap=True
        )
        await sqlite.record_coverage(key, now_utc + 7200, now_utc + 10800, status="COMPLETE")
        # Unclosed CORRUPTED on target key (must be deleted)
        await sqlite.record_coverage(
            key, now_utc + 10800, day_close, status="CORRUPTED", quarantined_count=1
        )
        # Unclosed CORRUPTED on another contract key (must stay untouched)
        await sqlite.record_coverage(
            other_key, now_utc + 10800, day_close, status="CORRUPTED", quarantined_count=1
        )
        # Spanning CORRUPTED starting before closed_end and ending > now_utc (must stay untouched)
        await sqlite.record_coverage(
            span_key, closed_end - 60, day_close, status="CORRUPTED", quarantined_count=1
        )

        with pytest.raises(ValueError):
            await sqlite.clear_unclosed_corrupted_coverage(
                key, closed_end_ts=-1, now_utc=now_utc
            )
        with pytest.raises(ValueError):
            await sqlite.clear_unclosed_corrupted_coverage(
                key, closed_end_ts=closed_end, now_utc=-1
            )

        pre_qual_ver = coord._get_tracker_locked(key).quality_version_before(closed_end + 1)
        deleted = await sqlite.clear_unclosed_corrupted_coverage(
            key, closed_end_ts=closed_end, now_utc=now_utc
        )
        assert deleted == 1
        assert coord._get_tracker_locked(key).quality_version_before(closed_end + 1) > pre_qual_ver

        rows = await sqlite.get_coverage_intervals(key)
        assert {(r.start_ts, r.end_ts, r.status) for r in rows} == {
            (closed_end - 86400, closed_end - 3600, "CORRUPTED"),
            (closed_end, now_utc, "CORRUPTED"),
            (now_utc, now_utc + 3600, "TRUNCATED"),
            (now_utc + 3600, now_utc + 7200, "PROVIDER_GAP"),
            (now_utc + 7200, now_utc + 10800, "COMPLETE"),
        }
        other_rows = await sqlite.get_coverage_intervals(other_key)
        assert [(r.start_ts, r.end_ts, r.status) for r in other_rows] == [
            (now_utc + 10800, day_close, "CORRUPTED")
        ]
        span_deleted = await sqlite.clear_unclosed_corrupted_coverage(
            span_key, closed_end_ts=closed_end, now_utc=now_utc
        )
        assert span_deleted == 0
        span_rows = await sqlite.get_coverage_intervals(span_key)
        assert [(r.start_ts, r.end_ts, r.status) for r in span_rows] == [
            (closed_end - 60, day_close, "CORRUPTED")
        ]

        # Rollback / coordinator end_write(committed=False) on failure after DELETE.
        await sqlite.record_coverage(
            key, now_utc + 10800, day_close, status="CORRUPTED", quarantined_count=1
        )
        end_write_calls: list[bool] = []
        orig_end_write = coord.end_write

        def _spy_end_write(
            k: StorageDatasetKey,
            *,
            committed: bool,
            min_ts: int | None = None,
            is_quality_mutation: bool = False,
        ) -> None:
            end_write_calls.append(committed)
            orig_end_write(
                k,
                committed=committed,
                min_ts=min_ts,
                is_quality_mutation=is_quality_mutation,
            )

        monkeypatch.setattr(coord, "end_write", _spy_end_write)
        real_conn = sqlite._ensure_conn_locked()

        class _FailCommitConn:
            def __getattr__(self, name: str) -> Any:
                return getattr(real_conn, name)

            def commit(self) -> None:
                raise RuntimeError("simulated commit failure")

        monkeypatch.setattr(sqlite, "_ensure_conn_locked", lambda: _FailCommitConn())
        with pytest.raises(RuntimeError, match="simulated commit failure"):
            await sqlite.clear_unclosed_corrupted_coverage(
                key, closed_end_ts=closed_end, now_utc=now_utc
            )
        assert end_write_calls == [False]
        monkeypatch.undo()
        assert not real_conn.in_transaction
        rows_after_rb = await sqlite.get_coverage_intervals(key)
        assert any(
            r.start_ts == now_utc + 10800 and r.end_ts == day_close and r.status == "CORRUPTED"
            for r in rows_after_rb
        )
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_recovery_self_heals_unclosed_1m_and_preserves_on_unclean_or_stale_gen(
    tmp_path: Path,
) -> None:
    """Contract: Clean 1m recovery heals unclosed fences; unclean recovery preserves them.

    Defect caught: Native 1m missing unclosed self-heal, or stale/unclean recovery deleting
    unclosed CORRUPTED rows or fences when 1m has an active gap or generation was superseded.
    """
    t_rec = _et_ts(2026, 12, 15, 5, 45, 30)
    m1_open, m1_close = bucket_bounds(t_rec, "1m", root_symbol="MES")
    day_open, day_close = bucket_bounds(t_rec, "1d", root_symbol="MES")
    assert m1_close > t_rec
    assert day_close > t_rec

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_MES], live_mode=True)

    try:
        key_1m = StorageDatasetKey("topstepx", True, CID_MES, "1m")
        key_1d = StorageDatasetKey("topstepx", True, CID_MES, "1d")

        await sqlite.record_coverage(
            key_1m, m1_open, m1_close, status="CORRUPTED", quarantined_count=1
        )
        await sqlite.add_startup_pending_fences(
            key_1m, [(m1_open, m1_close, "journal_close_intent")]
        )
        await sqlite.record_coverage(
            key_1d, day_open, day_close, status="CORRUPTED", quarantined_count=1
        )
        await sqlite.add_startup_pending_fences(
            key_1d, [(day_open, day_close, "journal_close_intent")]
        )

        # 1) When 1m REST fails (unclean), NEITHER 1m NOR 1d unclosed CORRUPTED/fences are cleared.
        class _FailRest:
            async def retrieve_bars_paginated(self, **_kw: Any) -> Any:
                raise RuntimeError("REST outage")

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-unclean", live=True)
            svc_fail = LiveFeedService(
                settings,
                auth,
                _FailRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                clock=lambda: t_rec,
            )
            await svc_fail.set_active_contracts([CID_MES], live_mode=True)
            await svc_fail.trigger_contract_recovery(CID_MES, now_utc=t_rec)
            assert svc_fail._contracts[CID_MES].state == "DEGRADED"
            assert any(
                iv.status == "CORRUPTED" and iv.start_ts == m1_open
                for iv in await sqlite.get_coverage_intervals(key_1m)
            )
            assert any(
                iv.status == "CORRUPTED" and iv.start_ts == day_open
                for iv in await sqlite.get_coverage_intervals(key_1d)
            )
            assert len(await sqlite.get_startup_pending_fences(key=key_1m)) == 1
            assert len(await sqlite.get_startup_pending_fences(key=key_1d)) == 1

            # 2) Clean recovery heals both 1m and 1d unclosed CORRUPTED + fences -> LIVE.
            svc_ok = LiveFeedService(
                settings,
                auth,
                _CleanRestStub(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                clock=lambda: t_rec,
            )
            await svc_ok.set_active_contracts([CID_MES], live_mode=True)
            await svc_ok.trigger_contract_recovery(CID_MES, now_utc=t_rec)
            assert svc_ok._contracts[CID_MES].state == "LIVE"
            assert not any(
                iv.status == "CORRUPTED"
                for iv in await sqlite.get_coverage_intervals(key_1m)
            )
            assert not any(
                iv.status == "CORRUPTED"
                for iv in await sqlite.get_coverage_intervals(key_1d)
            )
            assert await sqlite.get_startup_pending_fences(key=key_1m) == []
            assert await sqlite.get_startup_pending_fences(key=key_1d) == []
            assert svc_ok._dirty_startup_active is False
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_clear_unclosed_corrupted_aborts_on_stale_commit_fence_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Stale commit_fence_guard aborts clear_unclosed_corrupted_coverage before commit.

    Defect caught: Stale generation committing unclosed CORRUPTED deletion inside
    _await_shielded after generation/fence supersession.
    """
    closed_end = _et_ts(2026, 12, 14, 18, 0, 0)
    now_utc = _et_ts(2026, 12, 15, 5, 45, 0)
    day_close = _et_ts(2026, 12, 15, 17, 0, 0)

    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    sqlite._coordinator = coord
    key = StorageDatasetKey("topstepx", True, CID_MES, "1d")

    try:
        await sqlite.record_coverage(
            key, closed_end, day_close, status="CORRUPTED", quarantined_count=1
        )
        end_write_committed: list[bool] = []
        orig_end_write = coord.end_write

        def _spy_end_write(
            k: StorageDatasetKey,
            *,
            committed: bool,
            min_ts: int | None = None,
            is_quality_mutation: bool = False,
        ) -> None:
            end_write_committed.append(committed)
            orig_end_write(
                k,
                committed=committed,
                min_ts=min_ts,
                is_quality_mutation=is_quality_mutation,
            )

        monkeypatch.setattr(coord, "end_write", _spy_end_write)

        # 1) Pre-DELETE guard returning False aborts cleanly.
        with pytest.raises(PairedRepairAbortedError):
            await sqlite.clear_unclosed_corrupted_coverage(
                key,
                closed_end_ts=closed_end,
                now_utc=now_utc,
                commit_fence_guard=lambda: False,
            )

        # 2) Post-DELETE / pre-COMMIT guard returning False rolls back DELETE cleanly.
        calls = 0

        def _fail_before_commit() -> bool:
            nonlocal calls
            calls += 1
            return calls == 1

        with pytest.raises(PairedRepairAbortedError):
            await sqlite.clear_unclosed_corrupted_coverage(
                key,
                closed_end_ts=closed_end,
                now_utc=now_utc,
                commit_fence_guard=_fail_before_commit,
            )

        assert calls == 2
        assert end_write_committed == [False, False]
        assert not sqlite._ensure_conn_locked().in_transaction
        rows = await sqlite.get_coverage_intervals(key)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
            (closed_end, day_close, "CORRUPTED")
        ]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_clear_unclosed_corrupted_rejects_active_transaction_without_committing(
    tmp_path: Path,
) -> None:
    """Contract: Active transaction on shared SQLite conn rejects without committing it.

    Defect caught: Skipping BEGIN IMMEDIATE when conn.in_transaction is True and
    committing an unrelated caller's uncommitted transaction.
    """
    closed_end = _et_ts(2026, 12, 14, 18, 0, 0)
    now_utc = _et_ts(2026, 12, 15, 5, 45, 0)
    day_close = _et_ts(2026, 12, 15, 17, 0, 0)

    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    key = StorageDatasetKey("topstepx", True, CID_MES, "1d")

    try:
        await sqlite.record_coverage(
            key, closed_end, day_close, status="CORRUPTED", quarantined_count=1
        )
        conn = sqlite._ensure_conn_locked()
        conn.execute("BEGIN")
        conn.execute(
            """
            INSERT INTO startup_pending_fences (
                provider, live_mode, contract_id, timeframe,
                start_ts, end_ts, reason, created_at_utc
            ) VALUES ('topstepx', 1, ?, '1d', ?, ?, 'unrelated_tx', ?)
            """,
            (CID_MES, closed_end, day_close, now_utc),
        )
        assert conn.in_transaction

        with pytest.raises(sqlite3.OperationalError, match="no active transaction"):
            await sqlite.clear_unclosed_corrupted_coverage(
                key, closed_end_ts=closed_end, now_utc=now_utc
            )

        # Unrelated transaction stayed open and uncommitted, then rolls back cleanly.
        assert conn.in_transaction
        conn.rollback()
        assert await sqlite.get_startup_pending_fences(key=key) == []
        rows = await sqlite.get_coverage_intervals(key)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
            (closed_end, day_close, "CORRUPTED")
        ]
    finally:
        sqlite.close()
