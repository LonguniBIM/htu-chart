"""Follow-up regression and concurrency tests for BT_7H PROVIDER_GAP parity and atomicity."""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.alert_engine import AlertEngine
from app.engine.bar_aggregator import AggregatedBarEvent, BarAggregator
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    bucket_bounds,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
)
from app.notify.telegram import TelegramClient
from app.services.alert_service import AlertService
from app.services.bt7h_dataset_service import Bt7hDatasetService
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService

TEST_PASSWORD_HASH = PasswordHasher().hash("bt7h-followup-test-pass")
CID_MYM = "CON.F.US.MYM.Z26"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


class _MutableClock:
    def __init__(self, initial_utc: int) -> None:
        self.now = initial_utc

    def __call__(self) -> int:
        return self.now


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
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    vol: float = 5.0,
) -> dict[str, Any]:
    return {"t": ts, "o": open_p, "h": high_p, "l": low_p, "c": close_p, "v": vol}


async def test_p1_01_p2_01_dataset_service_parity_with_stale_htf_and_1m_pgap_red_repro(
    tmp_path: Path,
) -> None:
    """Contract (P1-01/P2-01): Bt7hDatasetService.get_zones and _run_scan_pipeline match
    AlertService when 405m, 135m, 45m, and 1m carry stale PROVIDER_GAP rows fully covered by
    COMPLETE 15m REST coverage and clean closed 15m bars (even with stale direct HTF bars).

    Defect caught: Bt7hDatasetService._load_all_causal_bars treated HTF and 1m PROVIDER_GAPs as
    unresolved defects and dropped 15m-resampled HTF bars inside HTF PROVIDER_GAPs.
    """
    cid = CID_MYM
    live_mode = False
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)
    _, curr_135_end = bucket_bounds(b_curr_135, "135m", root_symbol="MYM")
    _, zone_405_curr_end = bucket_bounds(b_zone_405_curr, "405m", root_symbol="MYM")
    t_now = curr_135_end + 60

    # Provide >20 405m buckets of clean 15m history so prefix_truncated is False.
    history_start = _et_ts(2026, 11, 2, 18, 0, 0)
    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(history_start, "15m")
    while cursor + 900 <= curr_135_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            o_p, h_p, l_p, c_p = 42002.0, 42005.0, 42000.5, 42004.0
            if b_zone_405_prev <= cursor < b_zone_405_curr:
                o_p, h_p, l_p, c_p = 42010.0, 42011.0, 41989.0, 41990.0
            elif b_zone_405_curr <= cursor < b_curr_135:
                if cursor >= b_prev_135:
                    o_p, h_p, l_p, c_p = 42002.0, 42011.0, 42001.0, 42010.0
                else:
                    o_p, h_p, l_p, c_p = 41992.0, 42008.0, 41991.0, 42006.0
            elif b_curr_135 <= cursor < curr_135_end:
                o_p, h_p, l_p, c_p = 42001.0, 42005.0, 41999.0, 42004.0
            bars_15m.append(OHLCVBar(cursor, o_p, h_p, l_p, c_p, 25.0, is_closed=True))
        cursor += 900

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-followup-p101",
        telegram_chat_id="-10099887766",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(
            key_15m, bars_15m[0].time, curr_135_end, status="COMPLETE"
        )

        # Bogus direct 405m bar inside 405m PROVIDER_GAP must be ignored in favor of 15m.
        await parquet_store.upsert_bars(
            key_405m,
            [OHLCVBar(b_zone_405_curr, 43000.0, 43025.0, 42990.0, 43020.0, 1.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=clock.now,
        )

        # Un-cleared PROVIDER_GAP rows across 405m, 135m, 45m, 5m, and 1m covered by 15m COMPLETE.
        for tf, g_s, g_e in (
            ("405m", b_zone_405_prev, zone_405_curr_end),
            ("135m", b_prev_135, curr_135_end),
            ("45m", b_prev_135, curr_135_end),
            ("5m", b_prev_135 + 300, b_prev_135 + 600),
            ("5m", b_curr_135 + 300, b_curr_135 + 600),
            ("1m", b_prev_135 + 60, b_prev_135 + 120),
            ("1m", b_curr_135 + 60, b_curr_135 + 120),
        ):
            await sqlite_store.record_coverage(
                StorageDatasetKey("topstepx", live_mode, cid, tf),
                g_s,
                g_e,
                status="PROVIDER_GAP",
                provider_gap=True,
            )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-followup"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )
            curr_135 = OHLCVBar(
                b_curr_135, 42001.0, 42005.0, 41999.0, 42004.0, 225.0, is_closed=True
            )
            alert_res = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                tag=None,
            )
            # bt7h_v3 drops color filter on CASE_5_POST_BREAK, so invalidated HIGH also alerts.
            assert len(alert_res) == 2
            live_events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
            assert len(live_events) == 2
            assert {e.case_type for e in live_events} == {
                "CASE_1_SUPER_REVERSE",
                "CASE_5_POST_BREAK",
            }

            dataset_svc = Bt7hDatasetService(
                settings,
                parquet_store=parquet_store,
                sqlite_store=sqlite_store,
                clock=clock,
            )
            ds_zones = await dataset_svc.get_zones(
                contract_id=cid,
                live_mode=live_mode,
                symbol="MYM",
                as_of_ts=curr_135_end,
                status_filter="ACTIVE",
            )
            assert ds_zones["count"] == 1
            assert (
                ds_zones["zones"][0]["bot"],
                ds_zones["zones"][0]["mid"],
                ds_zones["zones"][0]["top"],
            ) == (41992.0, 42001.0, 42010.0)
            assert "defective_405m_coverage" not in ds_zones["quality_flags"]

            _, batch_res, _ = await dataset_svc._run_scan_pipeline(
                contract_id=cid,
                root_symbol="MYM",
                live_mode=live_mode,
                start_ts=b_curr_135,
                end_ts=curr_135_end,
                backfill=False,
            )
            assert batch_res.total == 2
            hist_page = await dataset_svc.query_events(
                contract_id=cid,
                live_mode=live_mode,
                observed_historical=True,
            )
            assert len(hist_page.items) == 2
            assert {(e.zone_id, e.case_type) for e in hist_page.items} == {
                (e.zone_id, e.case_type) for e in live_events
            }
            hist_ev = next(
                e for e in hist_page.items if e.case_type == "CASE_1_SUPER_REVERSE"
            )
            live_rev = next(e for e in live_events if e.case_type == "CASE_1_SUPER_REVERSE")
            assert hist_ev.zone_id == live_rev.zone_id
            assert hist_ev.case_type == live_rev.case_type
            hist_flags = json.loads(hist_ev.quality_flags_json)
            for flag_name in (
                "defective_405m_coverage",
                "defective_135m_coverage",
                "defective_45m_coverage",
                "defective_5m_source_coverage",
                "defective_1m_source_coverage",
            ):
                assert flag_name not in hist_flags
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_p1_02_live_feed_1m_recovery_concurrent_complete_backfill_race_red_repro(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-02): If a concurrent 15m or HTF COMPLETE backfill lands right before
    LiveFeedService._recover_higher_timeframes_from_1m writes PROVIDER_GAP, the atomic
    skip_if_complete / skip_if_source_complete_key check rolls back without stamping
    PROVIDER_GAP or splitting the newly committed COMPLETE interval.

    Defect caught: Unprotected check-then-act in _recover_higher_timeframes_from_1m allowed
    concurrent 15m/HTF COMPLETE backfill to be overwritten by stale HTF PROVIDER_GAP.
    """
    t0 = int(datetime(2026, 11, 9, 12, 30, tzinfo=UTC).timestamp())
    old_gap = t0 + 120
    now_ts = int(datetime(2026, 11, 10, 19, 20, 10, tzinfo=UTC).timestamp())
    closed_end = int(datetime(2026, 11, 10, 19, 20, 0, tzinfo=UTC).timestamp())
    tfs = ("1m", "5m", "15m", "45m", "1h", "135m", "4h", "405m", "1d")

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)
        key_15m = StorageDatasetKey("topstepx", False, CID_MYM, "15m")
        key_135m = StorageDatasetKey("topstepx", False, CID_MYM, "135m")
        key_405m = StorageDatasetKey("topstepx", False, CID_MYM, "405m")
        b135_s, b135_e = bucket_bounds(t0, "135m", root_symbol="MYM")
        b405_s, b405_e = bucket_bounds(t0, "405m", root_symbol="MYM")

        orig_record_coverage = sqlite_store.record_coverage
        raced_135 = False
        raced_405 = False

        async def racing_record_coverage(
            key: StorageDatasetKey,
            start_ts: int,
            end_ts: int,
            **kwargs: Any,
        ) -> None:
            nonlocal raced_135, raced_405
            status = kwargs.get("status")
            if key == key_135m and status == "PROVIDER_GAP" and not raced_135:
                raced_135 = True
                # Concurrent 135m COMPLETE backfill wins just before PROVIDER_GAP write.
                await orig_record_coverage(
                    key_135m, b135_s, b135_e, status="COMPLETE", heal_existing=True
                )
            elif key == key_405m and status == "PROVIDER_GAP" and not raced_405:
                raced_405 = True
                # Concurrent 15m COMPLETE backfill wins just before 405m PROVIDER_GAP write.
                await orig_record_coverage(
                    key_15m, b405_s, b405_e, status="COMPLETE", heal_existing=True
                )
            await orig_record_coverage(key, start_ts, end_ts, **kwargs)

        monkeypatch.setattr(sqlite_store, "record_coverage", racing_record_coverage)

        class _ZeroTradeGapRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                bars = [
                    _wire_bar(ts, 42000.0, 42002.0, 41999.0, 42001.0, 2.0)
                    for ts in range(s_ts - (s_ts % 60), min(e_ts, closed_end), 60)
                    if ts != old_gap
                    and has_open_session_in_range(ts, ts + 60, root_symbol="MYM")
                ]
                return type(
                    "R",
                    (),
                    {"raw_bars": bars, "truncated": False, "provider_gap": False},
                )()

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p102"})
            )
        ) as auth_http:
            auth = TopstepAuthService(settings, auth_http)
            await auth.login("alice", "key-p102")
            svc = LiveFeedService(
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
                await svc.set_active_contracts([CID_MYM], live_mode=False)
                svc._last_connected_utc = now_ts - 60
                await svc.trigger_recovery(now_utc=now_ts)

                assert raced_135 is True
                assert raced_405 is True
                assert await sqlite_store.is_interval_complete(key_135m, b135_s, b135_e)
                cov_135m = await sqlite_store.get_coverage_intervals(key_135m)
                assert not any(c.status == "PROVIDER_GAP" for c in cov_135m)
                cov_405m = await sqlite_store.get_coverage_intervals(key_405m)
                assert not any(c.status == "PROVIDER_GAP" for c in cov_405m)
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


async def test_p1_03_alert_service_concurrent_15m_corrupted_after_resample_red_repro(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-03): If a concurrent 15m CORRUPTED commit lands after cov_15m_after and
    before the post-loop target/15m atomic snapshot re-read in AlertService._load_causal_tf_bars,
    the resampled 405m bar is dropped, defective_15m_for_405m is set, and the unresolved 405m
    PROVIDER_GAP defect range is preserved.

    Defect caught: _load_causal_tf_bars only re-read key_target after the fallback loop,
    missing a concurrent 15m CORRUPTED commit and returning the resampled 405m bar with
    empty defective ranges.
    """
    cid = CID_MYM
    live_mode = False
    b_405 = _et_ts(2026, 11, 16, 0, 45, 0)
    _, b_405_end = bucket_bounds(b_405, "405m", root_symbol="MYM")
    t_now = b_405_end + 60

    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(b_405, "15m")
    while cursor + 900 <= b_405_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            bars_15m.append(
                OHLCVBar(cursor, 42000.0, 42005.0, 41998.0, 42003.0, 10.0, is_closed=True)
            )
        cursor += 900

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(key_15m, b_405, b_405_end, status="COMPLETE")
        await sqlite_store.record_coverage(
            key_405m, b_405, b_405_end, status="PROVIDER_GAP", provider_gap=True
        )

        orig_get_cov = sqlite_store.get_coverage_intervals
        cov_15m_calls = 0
        injected = False

        async def racing_get_coverage_intervals(key: StorageDatasetKey) -> list[Any]:
            nonlocal cov_15m_calls, injected
            rows = await orig_get_cov(key)
            if key == key_15m:
                cov_15m_calls += 1
                # Call 3 is cov_15m_after inside the 15m fallback iteration; commit 15m CORRUPTED
                # right after cov_15m_after returns and before the post-loop snapshot check.
                if cov_15m_calls == 3 and not injected:
                    injected = True
                    await sqlite_store.record_coverage(
                        key_15m,
                        b_405,
                        b_405 + 900,
                        status="CORRUPTED",
                        quarantined_count=1,
                    )
            return rows

        monkeypatch.setattr(sqlite_store, "get_coverage_intervals", racing_get_coverage_intervals)

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p103"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )
            bars, flags, defective = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            assert injected is True
            assert bars == []
            assert flags.get("defective_15m_for_405m") is True
            assert flags.get("defective_405m_coverage") is True
            assert defective == [(b_405, b_405_end)]
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_sqlite_get_coverage_intervals_batch_atomic_snapshot_and_dedup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: get_coverage_intervals_batch preserves all deduplicated keys (mapping empty
    keys to []), returns sorted CoverageIntervals, leaves conn.in_transaction False, and reads
    all keys from a single SQLite WAL deferred read snapshot without acquiring a write lock.
    """
    db_path = tmp_path / "meta.db"
    store_a = SqliteStore(db_path)
    store_b = SqliteStore(db_path)
    store_a.initialize()
    store_b.initialize()
    try:
        key_15m = StorageDatasetKey("topstepx", False, CID_MYM, "15m")
        key_405m = StorageDatasetKey("topstepx", False, CID_MYM, "405m")
        key_empty = StorageDatasetKey("topstepx", False, CID_MYM, "135m")

        await store_a.record_coverage(key_15m, 1800, 3600, status="COMPLETE")
        await store_a.record_coverage(key_15m, 900, 1800, status="COMPLETE")
        await store_a.record_coverage(
            key_405m, 900, 3600, status="PROVIDER_GAP", provider_gap=True
        )

        assert await store_a.get_coverage_intervals_batch([]) == {}

        batch = await store_a.get_coverage_intervals_batch(
            [key_405m, key_empty, key_15m, key_405m]
        )
        assert list(batch.keys()) == [key_405m, key_empty, key_15m]
        assert batch[key_empty] == []
        assert len(batch[key_15m]) == 1
        assert (batch[key_15m][0].start_ts, batch[key_15m][0].end_ts) == (900, 3600)
        assert len(batch[key_405m]) == 1
        assert batch[key_405m][0].status == "PROVIDER_GAP"
        assert store_a._ensure_conn_locked().in_transaction is False

        # Prove single-snapshot isolation during a real get_coverage_intervals_batch call:
        # store_b commits CORRUPTED on key_405m right after key_15m is SELECTed inside
        # store_a's live BEGIN DEFERRED batch transaction.
        orig_fetch = store_a._fetch_coverage_intervals_locked
        injected = False

        def racing_fetch(conn: sqlite3.Connection, key: StorageDatasetKey) -> list[Any]:
            nonlocal injected
            rows = orig_fetch(conn, key)
            if key == key_15m and not injected:
                injected = True
                store_b._record_coverage_sync(
                    key_405m, 900, 1800, status="CORRUPTED", quarantined_count=1
                )
            return rows

        monkeypatch.setattr(store_a, "_fetch_coverage_intervals_locked", racing_fetch)
        snap_batch = await store_a.get_coverage_intervals_batch([key_15m, key_405m])
        assert injected is True
        assert len(snap_batch[key_15m]) == 1
        assert len(snap_batch[key_405m]) == 1
        assert snap_batch[key_405m][0].status == "PROVIDER_GAP"
        assert store_a._ensure_conn_locked().in_transaction is False

        # Fresh batch read after snapshot end sees store_b's committed CORRUPTED row.
        after = await store_a.get_coverage_intervals_batch([key_15m, key_405m])
        assert [iv.status for iv in after[key_405m]] == ["CORRUPTED", "PROVIDER_GAP"]
        assert store_a._ensure_conn_locked().in_transaction is False
    finally:
        store_b.close()
        store_a.close()


async def test_sqlite_record_coverage_skip_if_source_complete_key_and_begin_immediate(
    tmp_path: Path,
) -> None:
    """Contract: record_coverage with skip_if_source_complete_key skips PROVIDER_GAP with zero
    commits and in_transaction == False when source_key is COMPLETE and free of non-COMPLETE
    overlaps, writes only uncovered/defective sub-spans when source_key is partial/defective,
    ignores the guard for COMPLETE writes, and serializes behind concurrent BEGIN IMMEDIATE writers.
    """
    db_path = tmp_path / "meta.db"
    store_a = SqliteStore(db_path)
    store_b = SqliteStore(db_path)
    store_a.initialize()
    store_b.initialize()
    try:
        key_15m = StorageDatasetKey("topstepx", False, CID_MYM, "15m")
        key_405m = StorageDatasetKey("topstepx", False, CID_MYM, "405m")
        await store_a.record_coverage(key_15m, 1000, 5000, status="COMPLETE")

        conn_a = store_a._ensure_conn_locked()
        changes_before = conn_a.total_changes
        traced_sql: list[str] = []
        conn_a.set_trace_callback(traced_sql.append)
        try:
            # 1) Covered by 15m COMPLETE -> skipped with zero changes, zero COMMIT, only ROLLBACK.
            await store_a.record_coverage(
                key_405m,
                1000,
                5000,
                status="PROVIDER_GAP",
                provider_gap=True,
                skip_if_complete=True,
                skip_if_source_complete_key=key_15m,
            )
        finally:
            conn_a.set_trace_callback(None)
        assert await store_a.get_coverage_intervals(key_405m) == []
        assert conn_a.total_changes == changes_before
        assert conn_a.in_transaction is False
        assert any("ROLLBACK" in sql.upper() for sql in traced_sql)
        assert not any("COMMIT" in sql.upper() for sql in traced_sql)

        # 2) Partial 15m COMPLETE [1000, 5000) -> atomic HTF PROVIDER_GAP writes full [1000, 6000).
        await store_a.record_coverage(
            key_405m,
            1000,
            6000,
            status="PROVIDER_GAP",
            provider_gap=True,
            skip_if_complete=True,
            skip_if_source_complete_key=key_15m,
        )
        cov_partial = await store_a.get_coverage_intervals(key_405m)
        assert len(cov_partial) == 1 and (cov_partial[0].start_ts, cov_partial[0].end_ts) == (
            1000,
            6000,
        )

        # 3) status="COMPLETE" still writes even when skip_if_source_complete_key is passed.
        await store_a.record_coverage(
            key_405m,
            1000,
            6000,
            status="COMPLETE",
            heal_existing=True,
            skip_if_source_complete_key=key_15m,
        )
        assert await store_a.is_interval_complete(key_405m, 1000, 6000)

        # 4) Overlapping non-COMPLETE on source_key -> atomic HTF PROVIDER_GAP writes [1000, 5000).
        key_135m = StorageDatasetKey("topstepx", False, CID_MYM, "135m")
        await store_a.record_coverage(
            key_15m, 2000, 2900, status="CORRUPTED", quarantined_count=1
        )
        await store_a.record_coverage(
            key_135m,
            1000,
            5000,
            status="PROVIDER_GAP",
            provider_gap=True,
            skip_if_complete=True,
            skip_if_source_complete_key=key_15m,
        )
        cov_135_after = await store_a.get_coverage_intervals(key_135m)
        assert len(cov_135_after) == 1
        assert cov_135_after[0].status == "PROVIDER_GAP"
        assert (cov_135_after[0].start_ts, cov_135_after[0].end_ts) == (1000, 5000)

        # 5) Two-connection BEGIN IMMEDIATE serialization: store_a commits COMPLETE on key_15m
        # while holding BEGIN IMMEDIATE; store_b waits on BEGIN IMMEDIATE, then sees COMPLETE
        # and rolls back without writing PROVIDER_GAP onto key_45m or altering COMPLETE.
        key_45m = StorageDatasetKey("topstepx", False, CID_MYM, "45m")
        await store_a.record_coverage(key_45m, 10000, 15000, status="COMPLETE")
        raw_a = sqlite3.connect(db_path, timeout=5.0, check_same_thread=False)
        raw_a.execute("BEGIN IMMEDIATE")
        raw_a.execute(
            """
            DELETE FROM coverage_intervals
            WHERE provider = 'topstepx' AND live_mode = 0 AND contract_id = ? AND timeframe = '15m'
            """,
            (CID_MYM,),
        )
        raw_a.execute(
            """
            INSERT INTO coverage_intervals (
                provider, live_mode, contract_id, timeframe,
                start_ts, end_ts, status, quarantined_count,
                truncated, provider_gap, updated_at_utc
            ) VALUES ('topstepx', 0, ?, '15m', 10000, 20000, 'COMPLETE', 0, 0, 0, 1)
            """,
            (CID_MYM,),
        )

        entered_begin_immediate = threading.Event()
        conn_b = store_b._ensure_conn_locked()
        conn_b.set_trace_callback(
            lambda sql: entered_begin_immediate.set()
            if "BEGIN IMMEDIATE" in sql.upper()
            else None
        )
        errors: list[BaseException] = []

        def _worker() -> None:
            try:
                store_b._record_coverage_sync(
                    key_45m,
                    10000,
                    20000,
                    status="PROVIDER_GAP",
                    provider_gap=True,
                    skip_if_complete=True,
                    skip_if_source_complete_key=key_15m,
                )
            except BaseException as exc:
                errors.append(exc)

        t = threading.Thread(target=_worker)
        t.start()
        try:
            assert entered_begin_immediate.wait(timeout=2.0)
            t.join(timeout=0.05)
            assert t.is_alive()
            raw_a.commit()
        finally:
            conn_b.set_trace_callback(None)
            raw_a.close()
        t.join(timeout=5.0)
        assert not t.is_alive()
        assert not errors
        assert await store_b.is_interval_complete(key_15m, 10000, 20000)
        rows_45m_lock = await store_b.get_coverage_intervals(key_45m)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows_45m_lock] == [
            (10000, 15000, "COMPLETE")
        ]
        assert conn_b.in_transaction is False
    finally:
        store_b.close()
        store_a.close()


async def test_bt7h_dataset_historical_scan_two_month_1m_pgap_healed_by_15m_complete(
    tmp_path: Path,
) -> None:
    """Contract: Across a 2-month historical scan, stale 1m PROVIDER_GAP intervals inside
    15m-COMPLETE buckets (including prefix zones, trigger 135m bars, and forward excursions)
    are healed without setting defective_1m_source_coverage, matching AlertService.
    """
    cid = CID_MYM
    live_mode = False
    scan_start = _et_ts(2026, 9, 17, 18, 0, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    _, curr_135_end = bucket_bounds(b_curr_135, "135m", root_symbol="MYM")
    horizon_end = curr_135_end + (6 * 135 * 60)
    t_now = horizon_end + 60

    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(scan_start, "15m")
    while cursor + 900 <= horizon_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            o_p, h_p, l_p, c_p = 42002.0, 42005.0, 42000.5, 42004.0
            if b_zone_405_prev <= cursor < b_zone_405_curr:
                o_p, h_p, l_p, c_p = 42010.0, 42011.0, 41989.0, 41990.0
            elif b_zone_405_curr <= cursor < b_curr_135:
                if cursor >= b_prev_135:
                    o_p, h_p, l_p, c_p = 42002.0, 42011.0, 42001.0, 42010.0
                else:
                    o_p, h_p, l_p, c_p = 41992.0, 42008.0, 41991.0, 42006.0
            elif b_curr_135 <= cursor < curr_135_end:
                o_p, h_p, l_p, c_p = 42001.0, 42005.0, 41999.0, 42004.0
            elif cursor >= curr_135_end:
                o_p, h_p, l_p, c_p = 42004.0, 42014.0, 42002.0, 42012.0
            bars_15m.append(OHLCVBar(cursor, o_p, h_p, l_p, c_p, 25.0, is_closed=True))
        cursor += 900

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-2mo-scan",
        telegram_chat_id="-10099887766",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_5m = StorageDatasetKey("topstepx", live_mode, cid, "5m")
        key_1m = StorageDatasetKey("topstepx", live_mode, cid, "1m")
        key_135m = StorageDatasetKey("topstepx", live_mode, cid, "135m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(
            key_15m, bars_15m[0].time, horizon_end, status="COMPLETE"
        )

        # Scatter PROVIDER_GAP intervals across ALL FOUR timeframes (1m, 5m, 135m, 405m)
        # across month 1, month 2, zone, trigger, and forward horizon, all covered by 15m COMPLETE.
        _, zone_405_curr_end = bucket_bounds(b_zone_405_curr, "405m", root_symbol="MYM")
        for g_s, g_e in (
            (_et_ts(2026, 9, 21, 9, 30, 0), _et_ts(2026, 9, 21, 9, 32, 0)),
            (_et_ts(2026, 10, 20, 14, 0, 0), _et_ts(2026, 10, 20, 14, 3, 0)),
            (b_zone_405_curr + 60, b_zone_405_curr + 180),
            (b_prev_135 + 60, b_prev_135 + 120),
            (b_curr_135 + 60, b_curr_135 + 120),
            (curr_135_end + 60, curr_135_end + 120),
        ):
            await sqlite_store.record_coverage(
                key_1m, g_s, g_e, status="PROVIDER_GAP", provider_gap=True
            )
        for g_s, g_e in (
            (_et_ts(2026, 9, 22, 10, 0, 0), _et_ts(2026, 9, 22, 10, 5, 0)),
            (_et_ts(2026, 10, 21, 11, 0, 0), _et_ts(2026, 10, 21, 11, 5, 0)),
            (b_zone_405_curr + 300, b_zone_405_curr + 600),
            (b_prev_135 + 300, b_prev_135 + 600),
            (b_curr_135 + 300, b_curr_135 + 600),
            (curr_135_end + 300, curr_135_end + 600),
        ):
            await sqlite_store.record_coverage(
                key_5m, g_s, g_e, status="PROVIDER_GAP", provider_gap=True
            )
        for g_s, g_e in (
            (_et_ts(2026, 9, 23, 9, 45, 0), _et_ts(2026, 9, 23, 12, 0, 0)),
            (_et_ts(2026, 10, 22, 9, 45, 0), _et_ts(2026, 10, 22, 12, 0, 0)),
            (b_prev_135, curr_135_end),
            (curr_135_end, curr_135_end + 135 * 60),
        ):
            await sqlite_store.record_coverage(
                key_135m, g_s, g_e, status="PROVIDER_GAP", provider_gap=True
            )
        for g_s, g_e in (
            (_et_ts(2026, 9, 24, 0, 45, 0), _et_ts(2026, 9, 24, 7, 30, 0)),
            (_et_ts(2026, 10, 23, 0, 45, 0), _et_ts(2026, 10, 23, 7, 30, 0)),
            (b_zone_405_prev, zone_405_curr_end),
        ):
            await sqlite_store.record_coverage(
                key_405m, g_s, g_e, status="PROVIDER_GAP", provider_gap=True
            )

        dataset_svc = Bt7hDatasetService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=clock,
        )
        _, batch_res, _ = await dataset_svc._run_scan_pipeline(
            contract_id=cid,
            root_symbol="MYM",
            live_mode=live_mode,
            start_ts=scan_start,
            end_ts=curr_135_end,
            backfill=False,
        )
        assert batch_res.inserted >= 1
        hist_page = await dataset_svc.query_events(
            contract_id=cid,
            live_mode=live_mode,
            observed_historical=True,
        )
        matching = [ev for ev in hist_page.items if ev.bar_135m_time_utc == b_curr_135]
        # bt7h_v3 drops color filter on CASE_5_POST_BREAK, so invalidated HIGH also triggers.
        assert len(matching) == 2
        assert {e.case_type for e in matching} == {"CASE_1_SUPER_REVERSE", "CASE_5_POST_BREAK"}
        ev = next(e for e in matching if e.case_type == "CASE_1_SUPER_REVERSE")
        assert ev.zone_bot == 41992.0 and ev.zone_top == 42010.0
        assert ev.horizon_1bar_complete is True
        expected_mfe = 10.0  # (42014.0 forward high - 42004.0 entry close) / 1.0 MYM tick
        assert ev.mfe_1bar_ticks == pytest.approx(expected_mfe, abs=1e-6)
        assert ev.mae_1bar_ticks == pytest.approx(2.0, abs=1e-6)
        flags = json.loads(ev.quality_flags_json)
        assert "defective_1m_source_coverage" not in flags
        assert "defective_5m_source_coverage" not in flags
        assert "defective_135m_coverage" not in flags
        assert "defective_405m_coverage" not in flags
    finally:
        sqlite_store.close()


async def test_bt7h_dataset_and_alert_strict_blocking_corrupted_truncated_and_uncovered(
    tmp_path: Path,
) -> None:
    """Contract: Bt7hDatasetService and AlertService both strictly block signals/zones on
    CORRUPTED, TRUNCATED, 15m PROVIDER_GAP, or uncovered 1m/135m PROVIDER_GAP missing 15m
    coverage or sub-bars.
    """
    cid = CID_MYM
    live_mode = False
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)
    _, curr_135_end = bucket_bounds(b_curr_135, "135m", root_symbol="MYM")
    history_start = _et_ts(2026, 11, 13, 18, 0, 0)
    t_now = curr_135_end + 60

    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(history_start, "15m")
    while cursor + 900 <= curr_135_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            o_p, h_p, l_p, c_p = 42002.0, 42005.0, 42000.5, 42004.0
            if b_zone_405_prev <= cursor < b_zone_405_curr:
                o_p, h_p, l_p, c_p = 42010.0, 42011.0, 41989.0, 41990.0
            elif b_zone_405_curr <= cursor < b_curr_135:
                if cursor >= b_prev_135:
                    o_p, h_p, l_p, c_p = 42002.0, 42011.0, 42001.0, 42010.0
                else:
                    o_p, h_p, l_p, c_p = 41992.0, 42008.0, 41991.0, 42006.0
            elif b_curr_135 <= cursor < curr_135_end:
                o_p, h_p, l_p, c_p = 42001.0, 42005.0, 41999.0, 42004.0
            bars_15m.append(OHLCVBar(cursor, o_p, h_p, l_p, c_p, 25.0, is_closed=True))
        cursor += 900

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_135m = StorageDatasetKey("topstepx", live_mode, cid, "135m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")
        key_1m = StorageDatasetKey("topstepx", live_mode, cid, "1m")

        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        # Leave last 15m of b_curr_135 uncovered initially while 1m has PROVIDER_GAP inside it.
        await sqlite_store.record_coverage(
            key_15m, bars_15m[0].time, curr_135_end - 900, status="COMPLETE"
        )
        await sqlite_store.record_coverage(
            key_1m,
            curr_135_end - 600,
            curr_135_end - 540,
            status="PROVIDER_GAP",
            provider_gap=True,
        )

        dataset_svc = Bt7hDatasetService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=clock,
        )
        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-block"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )
            curr_135 = OHLCVBar(
                b_curr_135, 42001.0, 42005.0, 41999.0, 42004.0, 225.0, is_closed=True
            )

            async def _assert_both_blocked() -> None:
                res_alert = await alert_svc.handle_bar_signal(
                    AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                    tag=None,
                )
                assert res_alert == []
                _, batch_res, _ = await dataset_svc._run_scan_pipeline(
                    contract_id=cid,
                    root_symbol="MYM",
                    live_mode=live_mode,
                    start_ts=b_curr_135,
                    end_ts=curr_135_end,
                    backfill=False,
                )
                assert batch_res.inserted == 0

            # 1) Uncovered 1m PROVIDER_GAP (15m partial) -> both blocked.
            await _assert_both_blocked()

            # Complete 15m, then verify 15m PROVIDER_GAP blocks both.
            await sqlite_store.record_coverage(
                key_15m, curr_135_end - 900, curr_135_end, status="COMPLETE"
            )
            await sqlite_store.record_coverage(
                key_15m, b_prev_135, b_prev_135 + 900, status="PROVIDER_GAP", provider_gap=True
            )
            await _assert_both_blocked()

            # Heal 15m, then verify 1m TRUNCATED blocks both.
            await sqlite_store.record_coverage(
                key_15m, b_prev_135, b_prev_135 + 900, status="COMPLETE", heal_existing=True
            )
            await sqlite_store.record_coverage(
                key_1m, b_curr_135 + 300, b_curr_135 + 360, status="TRUNCATED", truncated=True
            )
            await _assert_both_blocked()

            # Heal 1m TRUNCATED, then verify 405m CORRUPTED blocks zones & signals.
            await sqlite_store.record_coverage(
                key_1m, b_curr_135 + 300, b_curr_135 + 360, status="COMPLETE", heal_existing=True
            )
            await sqlite_store.record_coverage(
                key_405m,
                b_zone_405_curr,
                b_zone_405_curr + 900,
                status="CORRUPTED",
                quarantined_count=1,
            )
            ds_corrupt = await dataset_svc.get_zones(
                contract_id=cid, live_mode=live_mode, symbol="MYM", as_of_ts=curr_135_end
            )
            assert ds_corrupt["count"] == 0
            assert ds_corrupt["quality_flags"].get("defective_405m_coverage") is True
            await _assert_both_blocked()

            # Clear 405m CORRUPTED and check 135m TRUNCATED -> still blocked.
            await sqlite_store.record_coverage(
                key_405m,
                b_zone_405_curr,
                b_zone_405_curr + 900,
                status="COMPLETE",
                heal_existing=True,
            )
            await sqlite_store.record_coverage(
                key_135m, b_prev_135, b_prev_135 + 900, status="TRUNCATED", truncated=True
            )
            await _assert_both_blocked()
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_alert_service_p1_03_p2_02_blocks_15m_corrupted_even_with_5m_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-03 & P2-02): When 15m becomes CORRUPTED after cov_15m_after even without a
    405m PROVIDER_GAP row, BOTH a 15m-only 405m bar AND any 5m fallback bar intersecting
    defective_15m_latest are dropped (bars == [] and defective_15m_for_405m is True).
    """
    cid = CID_MYM
    live_mode = False
    b_405 = _et_ts(2026, 11, 16, 0, 45, 0)
    _, b_405_end = bucket_bounds(b_405, "405m", root_symbol="MYM")
    t_now = b_405_end + 60

    bars_15m: list[OHLCVBar] = []
    c15 = first_bucket_open_at_or_after(b_405, "15m")
    while c15 + 900 <= b_405_end:
        if has_open_session_in_range(c15, c15 + 900, root_symbol="MYM"):
            bars_15m.append(
                OHLCVBar(c15, 42000.0, 42005.0, 41998.0, 42003.0, 10.0, is_closed=True)
            )
        c15 += 900

    bars_5m: list[OHLCVBar] = []
    c5 = first_bucket_open_at_or_after(b_405, "5m")
    while c5 + 300 <= b_405_end:
        if has_open_session_in_range(c5, c5 + 300, root_symbol="MYM"):
            bars_5m.append(
                OHLCVBar(c5, 42001.0, 42006.0, 41999.0, 42004.0, 4.0, is_closed=True)
            )
        c5 += 300

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_5m = StorageDatasetKey("topstepx", live_mode, cid, "5m")
        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(key_15m, b_405, b_405_end, status="COMPLETE")

        orig_get_cov = sqlite_store.get_coverage_intervals
        cov_15m_calls = 0

        async def racing_get_coverage_intervals(key: StorageDatasetKey) -> list[Any]:
            nonlocal cov_15m_calls
            rows = await orig_get_cov(key)
            if key == key_15m:
                cov_15m_calls += 1
                # Call 2 is cov_15m_after when target_tf has no pgap_target.
                if cov_15m_calls == 2:
                    await sqlite_store.record_coverage(
                        key_15m, b_405, b_405 + 900, status="CORRUPTED", quarantined_count=1
                    )
            return rows

        monkeypatch.setattr(sqlite_store, "get_coverage_intervals", racing_get_coverage_intervals)

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p103-b"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )

            # A) 15m-only (no 5m) with no target PROVIDER_GAP -> 15m CORRUPTED drops 405m bar.
            bars_a, flags_a, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            assert bars_a == []
            assert flags_a.get("defective_15m_for_405m") is True

            # Reset 15m COMPLETE, add clean 5m bars + COMPLETE, repeat race -> Packet §1.2 strictly
            # filters all merged fallback bars against defective_15m_latest (bars == []).
            await sqlite_store.record_coverage(
                key_15m, b_405, b_405 + 900, status="COMPLETE", heal_existing=True
            )
            await parquet_store.upsert_bars(key_5m, bars_5m, root_symbol="MYM", now_utc=clock.now)
            await sqlite_store.record_coverage(key_5m, b_405, b_405_end, status="COMPLETE")
            cov_15m_calls = 0

            bars_b, flags_b, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            assert bars_b == []
            assert flags_b.get("defective_15m_for_405m") is True
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_sqlite_record_coverage_partial_overlap_preserves_complete_quarantined_and_truncated(
    tmp_path: Path,
) -> None:
    """Contract (P1-01/P2-01): Guarded PROVIDER_GAP write over a partial-overlap range preserves
    existing COMPLETE, CORRUPTED, and TRUNCATED intervals untouched, keeps atomic HTF
    PROVIDER_GAP whole when skip_if_source_complete_key only partially covers pending_pieces,
    and skips with ROLLBACK and zero COMMITs when target + source COMPLETE cover all pieces.
    """
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        key_15m = StorageDatasetKey("topstepx", False, CID_MYM, "15m")
        key_405m = StorageDatasetKey("topstepx", False, CID_MYM, "405m")
        key_135m = StorageDatasetKey("topstepx", False, CID_MYM, "135m")
        key_45m = StorageDatasetKey("topstepx", False, CID_MYM, "45m")

        await store.record_coverage(key_405m, 100, 150, status="COMPLETE")
        await store.record_coverage(key_405m, 160, 170, status="CORRUPTED", quarantined_count=2)
        await store.record_coverage(key_405m, 175, 185, status="TRUNCATED", truncated=True)

        await store.record_coverage(
            key_405m,
            100,
            200,
            status="PROVIDER_GAP",
            provider_gap=True,
            skip_if_complete=True,
            skip_if_source_complete_key=key_15m,
        )
        rows = await store.get_coverage_intervals(key_405m)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
            (100, 150, "COMPLETE"),
            (150, 160, "PROVIDER_GAP"),
            (160, 170, "CORRUPTED"),
            (170, 175, "PROVIDER_GAP"),
            (175, 185, "TRUNCATED"),
            (185, 200, "PROVIDER_GAP"),
        ]
        assert rows[2].quarantined_count == 2
        assert rows[4].truncated is True

        # Atomic HTF invariant: 15m only partially covers [100, 200) (COMPLETE [100, 150) +
        # PROVIDER_GAP [150, 200)) -> key_135m keeps full [100, 200) PROVIDER_GAP.
        await store.record_coverage(key_15m, 100, 150, status="COMPLETE")
        await store.record_coverage(key_15m, 150, 200, status="PROVIDER_GAP", provider_gap=True)
        await store.record_coverage(
            key_135m,
            100,
            200,
            status="PROVIDER_GAP",
            provider_gap=True,
            skip_if_complete=True,
            skip_if_source_complete_key=key_15m,
        )
        rows_135m = await store.get_coverage_intervals(key_135m)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows_135m] == [
            (100, 200, "PROVIDER_GAP"),
        ]

        # Combined coverage: target COMPLETE [100, 150) + 15m COMPLETE [150, 200) cover all
        # remaining pending_pieces -> skips cleanly with ROLLBACK and zero COMMITs.
        await store.record_coverage(key_45m, 100, 150, status="COMPLETE")
        await store.record_coverage(key_15m, 150, 200, status="COMPLETE", heal_existing=True)
        conn = store._ensure_conn_locked()
        changes_before = conn.total_changes
        traced_sql: list[str] = []
        conn.set_trace_callback(traced_sql.append)
        try:
            await store.record_coverage(
                key_45m,
                100,
                200,
                status="PROVIDER_GAP",
                provider_gap=True,
                skip_if_complete=True,
                skip_if_source_complete_key=key_15m,
            )
        finally:
            conn.set_trace_callback(None)
        assert conn.total_changes == changes_before
        assert conn.in_transaction is False
        assert any("ROLLBACK" in sql.upper() for sql in traced_sql)
        assert not any("COMMIT" in sql.upper() for sql in traced_sql)
        rows_45m = await store.get_coverage_intervals(key_45m)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows_45m] == [
            (100, 150, "COMPLETE"),
        ]
    finally:
        store.close()


async def test_sqlite_record_coverage_before_insert_trigger_abort_rolls_back_trimmed_rows(
    tmp_path: Path,
) -> None:
    """Contract: A mid-transaction failure after deleting/trimming existing coverage_intervals
    rolls back cleanly so pre-existing rows remain 100% intact and conn.in_transaction is False.
    """
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        key_45m = StorageDatasetKey("topstepx", False, CID_MYM, "45m")
        await store.record_coverage(key_45m, 100, 150, status="COMPLETE")
        await store.record_coverage(key_45m, 150, 200, status="PROVIDER_GAP", provider_gap=True)
        await store.record_coverage(key_45m, 210, 260, status="PROVIDER_GAP", provider_gap=True)

        conn = store._ensure_conn_locked()
        conn.execute(
            """
            CREATE TEMP TRIGGER abort_cov_insert
            BEFORE INSERT ON coverage_intervals
            WHEN NEW.timeframe = '45m' AND NEW.status = 'PROVIDER_GAP'
            BEGIN
                SELECT RAISE(ABORT, 'injected insert abort');
            END;
            """
        )
        try:
            with pytest.raises(sqlite3.IntegrityError, match="injected insert abort"):
                await store.record_coverage(
                    key_45m,
                    100,
                    220,
                    status="PROVIDER_GAP",
                    provider_gap=True,
                    skip_if_complete=True,
                )
        finally:
            conn.execute("DROP TRIGGER IF EXISTS abort_cov_insert")

        assert conn.in_transaction is False
        rows = await store.get_coverage_intervals(key_45m)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
            (100, 150, "COMPLETE"),
            (150, 200, "PROVIDER_GAP"),
            (210, 260, "PROVIDER_GAP"),
        ]
    finally:
        store.close()


async def test_p1_02_missing_15m_sub_bar_blocks_live_and_historical_with_direct_135m(
    tmp_path: Path,
) -> None:
    """Contract (P1-02): When 15m metadata is COMPLETE, one 15m sub-bar is missing from Parquet,
    1m and 5m have PROVIDER_GAP, and a direct 135m bar exists in Parquet, BOTH Live
    (AlertService._bucket_intersects_defective_coverage / handle_bar_signal) AND Historical
    (Bt7hDatasetService._load_all_causal_bars / _run_scan_pipeline) block the bucket.
    """
    from app.engine.bt7h_signals import bar_intersects_ranges

    cid = CID_MYM
    live_mode = False
    b_curr_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    b_prev_135 = _et_ts(2026, 11, 16, 5, 15, 0)
    b_zone_405_prev = _et_ts(2026, 11, 15, 18, 0, 0)
    b_zone_405_curr = _et_ts(2026, 11, 16, 0, 45, 0)
    _, curr_135_end = bucket_bounds(b_curr_135, "135m", root_symbol="MYM")
    t_now = curr_135_end + 60
    missing_15m_slot = b_curr_135 + 900

    history_start = _et_ts(2026, 11, 2, 18, 0, 0)
    bars_15m: list[OHLCVBar] = []
    cursor = first_bucket_open_at_or_after(history_start, "15m")
    while cursor + 900 <= curr_135_end:
        if has_open_session_in_range(cursor, cursor + 900, root_symbol="MYM"):
            if cursor != missing_15m_slot:
                o_p, h_p, l_p, c_p = 42002.0, 42005.0, 42000.5, 42004.0
                if b_zone_405_prev <= cursor < b_zone_405_curr:
                    o_p, h_p, l_p, c_p = 42010.0, 42011.0, 41989.0, 41990.0
                elif b_zone_405_curr <= cursor < b_curr_135:
                    if cursor >= b_prev_135:
                        o_p, h_p, l_p, c_p = 42002.0, 42011.0, 42001.0, 42010.0
                    else:
                        o_p, h_p, l_p, c_p = 41992.0, 42008.0, 41991.0, 42006.0
                elif b_curr_135 <= cursor < curr_135_end:
                    o_p, h_p, l_p, c_p = 42001.0, 42005.0, 41999.0, 42004.0
                bars_15m.append(OHLCVBar(cursor, o_p, h_p, l_p, c_p, 25.0, is_closed=True))
        cursor += 900

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-p102-missing15m",
        telegram_chat_id="-10099887766",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_135m = StorageDatasetKey("topstepx", live_mode, cid, "135m")
        key_5m = StorageDatasetKey("topstepx", live_mode, cid, "5m")
        key_1m = StorageDatasetKey("topstepx", live_mode, cid, "1m")

        await parquet_store.upsert_bars(key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(
            key_15m, bars_15m[0].time, curr_135_end, status="COMPLETE"
        )

        # Direct 135m bar exists (and 135m metadata is COMPLETE), while 1m & 5m have PROVIDER_GAP.
        prev_135 = OHLCVBar(b_prev_135, 42002.0, 42011.0, 42001.0, 42010.0, 225.0, is_closed=True)
        curr_135 = OHLCVBar(b_curr_135, 42001.0, 42005.0, 41999.0, 42004.0, 225.0, is_closed=True)
        await parquet_store.upsert_bars(
            key_135m, [prev_135, curr_135], root_symbol="MYM", now_utc=clock.now
        )
        await sqlite_store.record_coverage(key_135m, b_prev_135, curr_135_end, status="COMPLETE")
        await sqlite_store.record_coverage(
            key_1m,
            missing_15m_slot,
            missing_15m_slot + 60,
            status="PROVIDER_GAP",
            provider_gap=True,
        )
        await sqlite_store.record_coverage(
            key_5m,
            missing_15m_slot,
            missing_15m_slot + 300,
            status="PROVIDER_GAP",
            provider_gap=True,
        )

        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-missing15m"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )
            assert (
                await alert_svc._bucket_intersects_defective_coverage(
                    live_mode=live_mode,
                    contract_id=cid,
                    start_ts=b_curr_135,
                    end_ts=curr_135_end,
                    timeframes=("135m", "15m", "5m", "1m"),
                    root_symbol="MYM",
                )
                is True
            )
            assert (
                await alert_svc.handle_bar_signal(
                    AggregatedBarEvent(cid, live_mode, "135m", curr_135, root_symbol="MYM"),
                    tag=None,
                )
                == []
            )

            dataset_svc = Bt7hDatasetService(
                settings,
                parquet_store=parquet_store,
                sqlite_store=sqlite_store,
                clock=clock,
            )
            _, _, defective_135_all, _, _ = await dataset_svc._load_all_causal_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                horizon_close_utc=curr_135_end,
                target_start_ts=b_curr_135,
                target_end_ts=curr_135_end,
            )
            assert bar_intersects_ranges(b_curr_135, curr_135_end, defective_135_all) is True
            _, batch_res, _ = await dataset_svc._run_scan_pipeline(
                contract_id=cid,
                root_symbol="MYM",
                live_mode=live_mode,
                start_ts=b_curr_135,
                end_ts=curr_135_end,
                backfill=False,
            )
            assert batch_res.inserted == 0
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_p1_01_p2_02_405m_5m_fallback_blocked_on_15m_defects_while_direct_complete_survives(
    tmp_path: Path,
) -> None:
    """Contract (P1-01/P2-02): A 405m bucket with full clean 5m fallback bars, clean target 405m
    coverage, and 15m PROVIDER_GAP (or 15m CORRUPTED) is dropped from fallback in BOTH
    AlertService._load_causal_tf_bars AND Bt7hDatasetService._load_all_causal_bars, while a
    direct 405m bar backed by 405m COMPLETE coverage is preserved in BOTH.
    """
    cid = CID_MYM
    live_mode = False
    b_405 = _et_ts(2026, 11, 16, 0, 45, 0)
    _, b_405_end = bucket_bounds(b_405, "405m", root_symbol="MYM")
    t_now = b_405_end + 60

    bars_5m: list[OHLCVBar] = []
    c5 = first_bucket_open_at_or_after(b_405, "5m")
    while c5 + 300 <= b_405_end:
        if has_open_session_in_range(c5, c5 + 300, root_symbol="MYM"):
            bars_5m.append(
                OHLCVBar(c5, 42000.0, 42005.0, 41998.0, 42003.0, 5.0, is_closed=True)
            )
        c5 += 300

    settings = Settings(data_dir=tmp_path / "data", app_password_hash=TEST_PASSWORD_HASH)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    clock = _MutableClock(t_now)

    try:
        key_5m = StorageDatasetKey("topstepx", live_mode, cid, "5m")
        key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
        key_405m = StorageDatasetKey("topstepx", live_mode, cid, "405m")

        await parquet_store.upsert_bars(key_5m, bars_5m, root_symbol="MYM", now_utc=clock.now)
        await sqlite_store.record_coverage(key_5m, b_405, b_405_end, status="COMPLETE")
        await sqlite_store.record_coverage(
            key_15m, b_405, b_405 + 900, status="PROVIDER_GAP", provider_gap=True
        )

        dataset_svc = Bt7hDatasetService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=clock,
        )
        up_http = httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p202"})
            )
        )
        tg_http = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
        )
        try:
            auth = TopstepAuthService(settings, up_http)
            engine = AlertEngine(scanner_enabled=True)
            tg_client = TelegramClient(settings, tg_http)
            alert_svc = AlertService(
                settings,
                engine,
                sqlite_store,
                tg_client,
                auth,
                parquet_store=parquet_store,
                clock=clock,
            )

            # 1) 15m PROVIDER_GAP drops 5m-resampled 405m fallback bar in BOTH Alert & Dataset.
            live_bars_pgap, live_flags_pgap, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            hist_merged_pgap, _, _, hist_flags_pgap, _ = (
                await dataset_svc._load_all_causal_bars(
                    contract_id=cid,
                    live_mode=live_mode,
                    root_symbol="MYM",
                    horizon_close_utc=b_405_end,
                    target_start_ts=b_405,
                    target_end_ts=b_405_end,
                )
            )
            assert live_bars_pgap == []
            assert hist_merged_pgap["405m"] == []
            assert live_flags_pgap.get("defective_15m_for_405m") is True
            assert hist_flags_pgap.get("defective_15m_coverage") is True

            # 2) 15m CORRUPTED variant also drops 5m-resampled 405m fallback bar in BOTH.
            await sqlite_store.record_coverage(
                key_15m, b_405, b_405 + 900, status="COMPLETE", heal_existing=True
            )
            await sqlite_store.record_coverage(
                key_15m, b_405, b_405 + 900, status="CORRUPTED", quarantined_count=1
            )
            live_bars_corr, _, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            hist_merged_corr, _, _, _, _ = await dataset_svc._load_all_causal_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                horizon_close_utc=b_405_end,
                target_start_ts=b_405,
                target_end_ts=b_405_end,
            )
            assert live_bars_corr == []
            assert hist_merged_corr["405m"] == []

            # 3) Direct 405m bar with 405m COMPLETE coverage survives in BOTH even with 15m defects.
            direct_405 = OHLCVBar(
                b_405, 42010.0, 42020.0, 42008.0, 42018.0, 99.0, is_closed=True
            )
            await parquet_store.upsert_bars(
                key_405m, [direct_405], root_symbol="MYM", now_utc=clock.now
            )
            await sqlite_store.record_coverage(key_405m, b_405, b_405_end, status="COMPLETE")
            live_bars_direct, _, _ = await alert_svc._load_causal_tf_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                target_tf="405m",
                trigger_close_utc=b_405_end,
            )
            hist_merged_direct, _, _, _, _ = await dataset_svc._load_all_causal_bars(
                contract_id=cid,
                live_mode=live_mode,
                root_symbol="MYM",
                horizon_close_utc=b_405_end,
                target_start_ts=b_405,
                target_end_ts=b_405_end,
            )
            assert live_bars_direct == [direct_405]
            assert hist_merged_direct["405m"] == [direct_405]
        finally:
            await up_http.aclose()
            await tg_http.aclose()
    finally:
        sqlite_store.close()


async def test_p1_02_p2_01_bucket_intersects_defective_atomic_recheck_during_parquet_read(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-02/P2-01): In AlertService._bucket_intersects_defective_coverage, if initial
    batch snapshot sees 1m PROVIDER_GAP + 15m COMPLETE, and during parquet_store.read_bars(key_15m)
    a concurrent writer commits 135m CORRUPTED (or 5m CORRUPTED) while 15m stays COMPLETE with
    full bars, the post-Parquet atomic multi-key batch re-read catches it and returns True.
    """
    cid = CID_MYM
    live_mode = False
    b_135 = _et_ts(2026, 11, 16, 7, 30, 0)
    _, b_135_end = bucket_bounds(b_135, "135m", root_symbol="MYM")
    t_now = b_135_end + 60

    bars_15m: list[OHLCVBar] = []
    c15 = first_bucket_open_at_or_after(b_135, "15m")
    while c15 + 900 <= b_135_end:
        if has_open_session_in_range(c15, c15 + 900, root_symbol="MYM"):
            bars_15m.append(
                OHLCVBar(c15, 42000.0, 42005.0, 41998.0, 42003.0, 20.0, is_closed=True)
            )
        c15 += 900

    async def _run_concurrent_corrupt_case(corrupt_tf: str) -> None:
        case_dir = tmp_path / f"case_{corrupt_tf}"
        settings = Settings(data_dir=case_dir / "data", app_password_hash=TEST_PASSWORD_HASH)
        sqlite_store = SqliteStore(case_dir / "meta.db")
        sqlite_store.initialize()
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        clock = _MutableClock(t_now)

        try:
            key_15m = StorageDatasetKey("topstepx", live_mode, cid, "15m")
            key_1m = StorageDatasetKey("topstepx", live_mode, cid, "1m")
            key_corrupt = StorageDatasetKey("topstepx", live_mode, cid, corrupt_tf)

            await parquet_store.upsert_bars(
                key_15m, bars_15m, root_symbol="MYM", now_utc=clock.now
            )
            await sqlite_store.record_coverage(key_15m, b_135, b_135_end, status="COMPLETE")
            await sqlite_store.record_coverage(
                key_1m, b_135 + 60, b_135 + 120, status="PROVIDER_GAP", provider_gap=True
            )

            orig_read_bars = parquet_store.read_bars
            injected = False

            async def racing_read_bars(
                key: StorageDatasetKey,
                *args: Any,
                **kwargs: Any,
            ) -> list[OHLCVBar]:
                nonlocal injected
                bars = await orig_read_bars(key, *args, **kwargs)
                if key == key_15m and not injected:
                    injected = True
                    await sqlite_store.record_coverage(
                        key_corrupt,
                        b_135,
                        b_135 + 300,
                        status="CORRUPTED",
                        quarantined_count=1,
                    )
                return bars

            monkeypatch.setattr(parquet_store, "read_bars", racing_read_bars)

            up_http = httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p102-b"})
                )
            )
            tg_http = httpx.AsyncClient(
                transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
            )
            try:
                auth = TopstepAuthService(settings, up_http)
                engine = AlertEngine(scanner_enabled=True)
                tg_client = TelegramClient(settings, tg_http)
                alert_svc = AlertService(
                    settings,
                    engine,
                    sqlite_store,
                    tg_client,
                    auth,
                    parquet_store=parquet_store,
                    clock=clock,
                )
                blocked = await alert_svc._bucket_intersects_defective_coverage(
                    live_mode=live_mode,
                    contract_id=cid,
                    start_ts=b_135,
                    end_ts=b_135_end,
                    timeframes=("135m", "15m", "5m", "1m"),
                    root_symbol="MYM",
                )
                assert injected is True
                assert blocked is True
            finally:
                await up_http.aclose()
                await tg_http.aclose()
        finally:
            sqlite_store.close()

    for corrupt_tf in ("135m", "5m"):
        await _run_concurrent_corrupt_case(corrupt_tf)


async def test_p1_03_sqlite_record_coverage_source_guard_whole_input_span_isolation(
    tmp_path: Path,
) -> None:
    """Contract (P1-03): skip_if_source_complete_key skips PROVIDER_GAP ONLY when the WHOLE input
    span [start_ts, end_ts) is verified COMPLETE on source_key. With target COMPLETE [100, 150)
    and source COMPLETE [150, 200) (missing [100, 150) on source), guarded record_coverage
    preserves target COMPLETE [100, 150) AND writes PROVIDER_GAP [150, 200). With full source
    COMPLETE [100, 200), it skips cleanly with ROLLBACK and zero COMMITs.
    """
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        key_15m = StorageDatasetKey("topstepx", False, CID_MYM, "15m")
        key_iso = StorageDatasetKey("topstepx", False, CID_MYM, "405m")
        key_full = StorageDatasetKey("topstepx", False, CID_MYM, "135m")

        await store.record_coverage(key_iso, 100, 150, status="COMPLETE")
        await store.record_coverage(key_15m, 150, 200, status="COMPLETE")
        await store.record_coverage(
            key_iso,
            100,
            200,
            status="PROVIDER_GAP",
            provider_gap=True,
            skip_if_complete=True,
            skip_if_source_complete_key=key_15m,
        )
        rows_iso = await store.get_coverage_intervals(key_iso)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows_iso] == [
            (100, 150, "COMPLETE"),
            (150, 200, "PROVIDER_GAP"),
        ]

        # Full source COMPLETE [100, 200) skips cleanly with zero COMMITs on a fresh target key.
        await store.record_coverage(key_full, 100, 150, status="COMPLETE")
        await store.record_coverage(key_15m, 100, 150, status="COMPLETE")
        conn = store._ensure_conn_locked()
        changes_before = conn.total_changes
        traced_sql: list[str] = []
        conn.set_trace_callback(traced_sql.append)
        try:
            await store.record_coverage(
                key_full,
                100,
                200,
                status="PROVIDER_GAP",
                provider_gap=True,
                skip_if_complete=True,
                skip_if_source_complete_key=key_15m,
            )
        finally:
            conn.set_trace_callback(None)
        assert conn.total_changes == changes_before
        assert conn.in_transaction is False
        assert any("ROLLBACK" in sql.upper() for sql in traced_sql)
        assert not any("COMMIT" in sql.upper() for sql in traced_sql)
        rows_full = await store.get_coverage_intervals(key_full)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows_full] == [
            (100, 150, "COMPLETE"),
        ]
    finally:
        store.close()
