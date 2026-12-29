"""Regression and V2 benchmark tests for DR-005 HTF batching and DR-007 dirty-startup scoping."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time
import tracemalloc
from datetime import datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.agent.context_service import ChartContextService, DataQualityError
from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    bucket_bounds,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
)
from app.services.command_service import CommandService
from app.services.live_feed_service import (
    LiveFeedService,
    _coalesce_spans,
    _overlapping_htf_bucket_spans,
    _subtract_spans,
)
from app.storage.parquet_store import ParquetStore
from app.storage.publication import (
    PairedRepairAbortedError,
    _StoragePublicationCoordinator,
)
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService

_NY_TZ = ZoneInfo("America/New_York")
CID_MYM_H27 = "CON.F.US.MYM.H27"
CID_MES_Z26 = "CON.F.US.MES.Z26"
CID_MES_H27 = "CON.F.US.MES.H27"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-htf-batch"})
    )


class _ConnectedStubHub:
    def __init__(self, contracts: list[str] | None = None) -> None:
        self._connected = True
        self.live_mode = False
        self.contracts = list(contracts or [])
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


def _collect_open_5m_buckets(start_ts: int, count: int, root_symbol: str = "MYM") -> list[int]:
    buckets: list[int] = []
    cursor = start_ts
    while len(buckets) < count:
        b_s, b_e = bucket_bounds(cursor, "5m", root_symbol=root_symbol)
        if b_e - b_s == 300 and has_open_session_in_range(b_s, b_e, root_symbol=root_symbol):
            buckets.append(b_s)
        cursor += 300
    return buckets


def _make_1m_bars_for_5m_bucket(b_s: int, idx: int) -> list[OHLCVBar]:
    base = 44000.0 + float(idx % 500)
    bars: list[OHLCVBar] = []
    for m in range(5):
        t_m = b_s + m * 60
        o_p = base + m * 0.5
        bars.append(
            OHLCVBar(
                time=t_m,
                open=o_p,
                high=o_p + 3.0 + (m * 0.25),
                low=o_p - 2.0 - (m * 0.1),
                close=o_p + 1.25,
                volume=10.0 + m,
                is_closed=True,
            )
        )
    return bars


@pytest.mark.asyncio
async def test_dr005_disjoint_spans_preserve_middle_and_concurrent_complete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: begin_paired_repair_spans fences only disjoint target spans under one fence_seq
    while preserving unrelated middle intervals, rolling back cleanly on guard/SQL errors,
    and rejecting commit_paired_repair when any target span is superseded by a higher fence.

    Defect caught: Mutating unrelated middle intervals between disjoint spans, leaving
    conn.in_transaction=True on rollback, or committing after a target span was superseded.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0, 0)
    s1, e1 = t0, t0 + 300
    m_s, m_e = t0 + 300, t0 + 600
    s3, e3 = t0 + 600, t0 + 900
    ind_s, ind_e = t0 + 1800, t0 + 2100
    disjoint = [(s1, e1), (s3, e3)]

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_5m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "5m")

    def _raw_complete_meta(target_s: int, target_e: int) -> tuple[int, int, str]:
        row = sqlite._ensure_conn_locked().execute(
            """
            SELECT id, updated_at_utc, repair_reason
            FROM coverage_intervals
            WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
              AND status = 'COMPLETE' AND start_ts = ? AND end_ts = ?
            """,
            (*sqlite._key_params(key_5m), target_s, target_e),
        ).fetchone()
        assert row is not None
        return (int(row["id"]), int(row["updated_at_utc"]), str(row["repair_reason"] or ""))

    try:
        # Seed unrelated COMPLETE middle span [m_s, m_e) + independent [ind_s, ind_e) in Parquet.
        mid_bar = OHLCVBar(m_s, 44100.0, 44110.0, 44095.0, 44105.0, 50.0, is_closed=True)
        ind_bar = OHLCVBar(ind_s, 44150.0, 44160.0, 44145.0, 44155.0, 45.0, is_closed=True)
        await parquet.upsert_bars(key_5m, [mid_bar, ind_bar], root_symbol="MYM", now_utc=ind_e)
        await sqlite.record_coverage(key_5m, m_s, m_e, status="COMPLETE")
        await sqlite.record_coverage(key_5m, ind_s, ind_e, status="COMPLETE")
        orig_mid_meta = _raw_complete_meta(m_s, m_e)
        orig_ind_meta = _raw_complete_meta(ind_s, ind_e)

        # 1) commit_fence_guard failure on begin_paired_repair_spans rolls back cleanly.
        with pytest.raises(PairedRepairAbortedError):
            await sqlite.begin_paired_repair_spans(
                key_5m,
                disjoint,
                commit_fence_guard=lambda: False,
            )
        conn = sqlite._ensure_conn_locked()
        assert conn.in_transaction is False
        cov_after_guard_abort = await sqlite.get_coverage_intervals(key_5m)
        assert [(c.start_ts, c.end_ts, c.status) for c in cov_after_guard_abort] == [
            (m_s, m_e, "COMPLETE"),
            (ind_s, ind_e, "COMPLETE"),
        ]

        # 2) SQL error mid-transaction rolls back cleanly with in_transaction=False.
        orig_trim = sqlite._trim_non_complete_rows_locked

        def _failing_trim(*_args: Any, **_kwargs: Any) -> None:
            raise sqlite3.OperationalError("injected sqlite failure")

        monkeypatch.setattr(sqlite, "_trim_non_complete_rows_locked", _failing_trim)
        with pytest.raises(sqlite3.OperationalError):
            await sqlite.begin_paired_repair_spans(key_5m, disjoint)
        assert conn.in_transaction is False
        monkeypatch.setattr(sqlite, "_trim_non_complete_rows_locked", orig_trim)

        # 3) Atomic disjoint begin_paired_repair_spans fences ONLY [s1, e1) and [s3, e3),
        #    leaving both middle [m_s, m_e) and independent [ind_s, ind_e) row ids untouched.
        sqlite.claim_active_repair(key_5m)
        fence_seq: int | None = None
        try:
            fence_seq = await sqlite.begin_paired_repair_spans(key_5m, disjoint)
            sqlite.register_active_repair_fence(fence_seq)
            assert fence_seq > 0

            cov_mid = await sqlite.get_coverage_intervals(key_5m)
            assert [
                (c.start_ts, c.end_ts, c.status, c.fence_seq, c.repair_reason)
                for c in cov_mid
            ] == [
                (s1, e1, "CORRUPTED", fence_seq, "repair_in_progress"),
                (m_s, m_e, "COMPLETE", 0, ""),
                (s3, e3, "CORRUPTED", fence_seq, "repair_in_progress"),
                (ind_s, ind_e, "COMPLETE", 0, ""),
            ]
            assert _raw_complete_meta(m_s, m_e) == orig_mid_meta
            assert _raw_complete_meta(ind_s, ind_e) == orig_ind_meta

            # 4) Concurrent higher fence on [s3, e3) causes commit_paired_repair to reject cleanly.
            conc_fence = await sqlite.begin_paired_repair(key_5m, s3, e3)
            assert conc_fence is not None and conc_fence > fence_seq
            assert await sqlite.commit_paired_repair(
                key_5m, s3, e3, fence_seq=conc_fence, parquet_write=None
            ) is True
            upsert_calls = 0

            async def _should_not_write() -> None:
                nonlocal upsert_calls
                upsert_calls += 1

            rejected = await sqlite.commit_paired_repair(
                key_5m,
                s1,
                s1,
                fence_seq=fence_seq,
                parquet_write=_should_not_write,
                extra_complete_spans=disjoint,
            )
            assert rejected is False
            assert upsert_calls == 0
        finally:
            sqlite.release_active_repair(key_5m, fence_seq)

        with sqlite._active_repair_lock:
            assert key_5m not in sqlite._active_repair_keys
            assert fence_seq not in sqlite._active_repair_fences

        # 5) Attempting to commit an unfenced span in extra_complete_spans fails before Parquet.
        disjoint2 = [(s1, e1), (s3 + 300, e3 + 300)]
        bars2 = [
            OHLCVBar(s1, 44090.0, 44095.0, 44085.0, 44092.0, 20.0, is_closed=True),
            OHLCVBar(s3 + 300, 44120.0, 44125.0, 44115.0, 44122.0, 30.0, is_closed=True),
        ]
        sqlite.claim_active_repair(key_5m)
        fence2: int | None = None
        try:
            fence2 = await sqlite.begin_paired_repair_spans(key_5m, disjoint2)
            sqlite.register_active_repair_fence(fence2)
            unfenced_writes = 0

            async def _unfenced_should_not_write() -> None:
                nonlocal unfenced_writes
                unfenced_writes += 1

            unfenced_rejected = await sqlite.commit_paired_repair(
                key_5m,
                s1,
                s1,
                fence_seq=fence2,
                parquet_write=_unfenced_should_not_write,
                extra_complete_spans=[*disjoint2, (s3 + 600, e3 + 600)],
            )
            assert unfenced_rejected is False
            assert unfenced_writes == 0

            committed = await sqlite.commit_paired_repair(
                key_5m,
                s1,
                s1,
                fence_seq=fence2,
                parquet_write=lambda: parquet.upsert_bars(
                    key_5m, bars2, root_symbol="MYM", now_utc=e3 + 300
                ),
                extra_complete_spans=disjoint2,
            )
            assert committed is True
        finally:
            sqlite.release_active_repair(key_5m, fence2)

        # Independent non-overlapping COMPLETE row [ind_s, ind_e) keeps exact id & updated_at_utc.
        assert _raw_complete_meta(ind_s, ind_e) == orig_ind_meta

        # Batch PROVIDER_GAP outside [ind_s, ind_e) also preserves [ind_s, ind_e) metadata.
        await sqlite.record_provider_gaps_batch(
            key_5m, [(ind_e + 300, ind_e + 600), (ind_e + 600, ind_e + 900)]
        )
        assert _raw_complete_meta(ind_s, ind_e) == orig_ind_meta

        final_cov = await sqlite.get_coverage_intervals(key_5m)
        assert [(c.start_ts, c.end_ts, c.status) for c in final_cov] == [
            (s1, e3 + 300, "COMPLETE"),
            (ind_s, ind_e, "COMPLETE"),
            (ind_e + 300, ind_e + 600, "PROVIDER_GAP"),
            (ind_e + 600, ind_e + 900, "PROVIDER_GAP"),
        ]
        final_bars = await parquet.read_bars(key_5m)
        assert [b.time for b in final_bars] == [s1, m_s, s3 + 300, ind_s]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr005_gap_batch_exact_serial_predicates_and_crash_convergence(
    tmp_path: Path,
) -> None:
    """Contract: record_provider_gaps_batch matches serial record_coverage predicates exactly
    (full-span skip_if_source_complete_key, target COMPLETE subtraction, CORRUPTED/TRUNCATED
    protection, rollback on guard failure, returning exact mutated_gap_spans),
    filter_provider_gap_only_spans_sync filters strictly PROVIDER_GAP-only spans, and crash
    between Parquet upsert and commit_paired_repair converges cleanly on replay.

    Defect caught: False skip on partial source COMPLETE overlap, overwriting target COMPLETE/
    CORRUPTED, deleting non-gap-only Parquet spans, or failing crash convergence.
    """
    t_day = _et_ts(2026, 11, 9, 18, 0, 0)
    # 45m spans aligned on 15m boundaries for MYM.
    g_partial_src = (t_day, t_day + 2700)  # 45m: source 15m only covers first 15m -> MUST NOT skip!
    g_full_src = (t_day + 2700, t_day + 5400)  # 45m: source 15m covers full 45m -> MUST skip!
    g_partial_tgt = (t_day + 5400, t_day + 8100)  # 45m: target COMPLETE covers [5400, 6300)
    g_corrupted_tgt = (t_day + 8100, t_day + 10800)  # 45m: target CORRUPTED covers [8100, 9000)

    settings_b = Settings(data_dir=tmp_path / "batch_data", signalr_enabled=False)
    sqlite_s = SqliteStore(tmp_path / "serial.db")
    sqlite_b = SqliteStore(tmp_path / "batch.db")
    sqlite_s.initialize()
    sqlite_b.initialize()

    key_15m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "45m")

    try:
        for db in (sqlite_s, sqlite_b):
            # Partial source coverage on g_partial_src (only 15m of 45m).
            await db.record_coverage(
                key_15m, g_partial_src[0], g_partial_src[0] + 900, status="COMPLETE"
            )
            # Full source coverage on g_full_src.
            await db.record_coverage(key_15m, g_full_src[0], g_full_src[1], status="COMPLETE")
            # Target COMPLETE partial overlap.
            await db.record_coverage(
                key_45m, g_partial_tgt[0], g_partial_tgt[0] + 900, status="COMPLETE"
            )
            # Target CORRUPTED partial overlap.
            await db.record_coverage(
                key_45m,
                g_corrupted_tgt[0],
                g_corrupted_tgt[0] + 900,
                status="CORRUPTED",
                quarantined_count=1,
            )

        gap_inputs = [g_partial_src, g_full_src, g_partial_tgt, g_corrupted_tgt]
        for gs, ge in gap_inputs:
            await sqlite_s.record_coverage(
                key_45m,
                gs,
                ge,
                status="PROVIDER_GAP",
                provider_gap=True,
                skip_if_complete=True,
                skip_if_source_complete_key=key_15m,
            )

        # Pre-commit guard failure on batch must rollback cleanly without writing anything.
        guard_calls = 0

        def _fail_second_check() -> bool:
            nonlocal guard_calls
            guard_calls += 1
            return guard_calls == 1

        with pytest.raises(PairedRepairAbortedError):
            await sqlite_b.record_provider_gaps_batch(
                key_45m,
                gap_inputs,
                skip_if_complete=True,
                skip_if_source_complete_key=key_15m,
                commit_fence_guard=_fail_second_check,
            )
        assert sqlite_b._ensure_conn_locked().in_transaction is False

        mutated = await sqlite_b.record_provider_gaps_batch(
            key_45m,
            gap_inputs,
            skip_if_complete=True,
            skip_if_source_complete_key=key_15m,
        )
        expected_mutated = [
            g_partial_src,
            (g_partial_tgt[0] + 900, g_partial_tgt[1]),
            (g_corrupted_tgt[0] + 900, g_corrupted_tgt[1]),
        ]
        assert mutated == expected_mutated

        serial_cov = [
            (c.start_ts, c.end_ts, c.status, c.quarantined_count, c.truncated, c.provider_gap)
            for c in await sqlite_s.get_coverage_intervals(key_45m)
        ]
        batch_cov = [
            (c.start_ts, c.end_ts, c.status, c.quarantined_count, c.truncated, c.provider_gap)
            for c in await sqlite_b.get_coverage_intervals(key_45m)
        ]
        assert batch_cov == serial_cov

        # filter_provider_gap_only_spans_sync excludes mixed/CORRUPTED/COMPLETE spans.
        probe_spans = [
            g_partial_src,  # strictly PROVIDER_GAP-only
            g_partial_tgt,  # overlaps COMPLETE -> excluded
            g_corrupted_tgt,  # overlaps CORRUPTED -> excluded
            (g_corrupted_tgt[0] + 900, g_corrupted_tgt[1]),  # strictly PROVIDER_GAP-only
            g_full_src,  # uncovered -> excluded
        ]
        assert sqlite_b.filter_provider_gap_only_spans_sync(key_45m, probe_spans) == [
            g_partial_src,
            (g_corrupted_tgt[0] + 900, g_corrupted_tgt[1]),
        ]

        # Crash convergence: crash between batched Parquet upsert and commit_paired_repair,
        # then replay _recover_higher_timeframes_from_1m and verify convergence to serial state.
        coord = _StoragePublicationCoordinator()
        parquet_c = ParquetStore(settings_b.data_dir, sqlite_store=sqlite_b, coordinator=coord)
        key_1m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "1m")
        key_5m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "5m")

        buckets = _collect_open_5m_buckets(t_day, 7, root_symbol="MYM")
        # Clean buckets: 0, 1, 4, 5, 6 (trailing 900s so middle gaps are <= recent_cutoff_1m).
        clean_buckets = [buckets[0], buckets[1], buckets[4], buckets[5], buckets[6]]
        gap_buckets = [buckets[2], buckets[3]]
        bars_1m: list[OHLCVBar] = []
        for idx, b_s in enumerate(clean_buckets):
            bars_1m.extend(_make_1m_bars_for_5m_bucket(b_s, idx))
        await parquet_c.upsert_bars(key_1m, bars_1m, root_symbol="MYM", now_utc=buckets[-1] + 1800)
        for b_s in clean_buckets:
            await sqlite_b.record_coverage(key_1m, b_s, b_s + 300, status="COMPLETE")
        for g_s in gap_buckets:
            await sqlite_b.record_coverage(
                key_1m, g_s, g_s + 300, status="PROVIDER_GAP", provider_gap=True
            )

        mid_gap_span = (buckets[2], buckets[3] + 300)
        await sqlite_b.record_coverage(
            key_5m, mid_gap_span[0], mid_gap_span[1], status="PROVIDER_GAP", provider_gap=True
        )
        disjoint_5m = [(buckets[0], buckets[1] + 300), (buckets[4], buckets[6] + 300)]

        # Simulate crash right after batched Parquet upsert (writing wrong/corrupt OHLCV values)
        # before commit_paired_repair finishes, so replay MUST overwrite them with true 1m OHLCV.
        bars_5m_corrupt = [
            OHLCVBar(
                b_s,
                11111.0,
                11112.0,
                11110.0,
                11111.5,
                999.0,
                is_closed=True,
            )
            for b_s in clean_buckets
        ]
        sqlite_b.claim_active_repair(key_5m)
        crash_fence: int | None = None
        try:
            crash_fence = await sqlite_b.begin_paired_repair_spans(key_5m, disjoint_5m)
            sqlite_b.register_active_repair_fence(crash_fence)

            def _crash_after_parquet() -> None:
                raise RuntimeError("simulated process crash after parquet upsert")

            with pytest.raises(RuntimeError, match="simulated process crash"):
                await sqlite_b.commit_paired_repair(
                    key_5m,
                    disjoint_5m[0][0],
                    disjoint_5m[0][0],
                    fence_seq=crash_fence,
                    parquet_write=lambda: parquet_c.upsert_bars(
                        key_5m, bars_5m_corrupt, root_symbol="MYM", now_utc=buckets[-1] + 1800
                    ),
                    post_parquet_hook=_crash_after_parquet,
                    extra_complete_spans=disjoint_5m,
                )
        finally:
            sqlite_b.release_active_repair(key_5m, crash_fence)

        # Verify crash left exact disjoint spans CORRUPTED(repair_in_progress) and middle intact.
        post_crash_cov = await sqlite_b.get_coverage_intervals(key_5m)
        assert [
            (c.start_ts, c.end_ts, c.status, c.fence_seq, c.repair_reason)
            for c in post_crash_cov
        ] == [
            (disjoint_5m[0][0], disjoint_5m[0][1], "CORRUPTED", crash_fence, "repair_in_progress"),
            (mid_gap_span[0], mid_gap_span[1], "PROVIDER_GAP", 0, ""),
            (disjoint_5m[1][0], disjoint_5m[1][1], "CORRUPTED", crash_fence, "repair_in_progress"),
        ]

        # Replay recovery via LiveFeedService._recover_higher_timeframes_from_1m -> converges!
        eff_now = buckets[-1] + 305
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings_b, client)
            await auth.login("alice", "key-crash-replay")
            svc = LiveFeedService(
                settings_b,
                auth,
                object(),
                parquet_c,
                sqlite_b,
                signalr_hub=cast(Any, _ConnectedStubHub([CID_MYM_H27])),
                coordinator=coord,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: eff_now,
            )
            c_state = svc.register_contract(CID_MYM_H27, live_mode=False)
            recon_1m = type("Recon", (), {"closed_bars": [], "open_bar": None})()
            ok = await svc._recover_higher_timeframes_from_1m(
                cid=CID_MYM_H27,
                c_state=c_state,
                higher_tfs=("5m",),
                backfill_start_1m=buckets[0],
                recon_1m=recon_1m,
                eff_now=eff_now,
                had_1m_gap=False,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
                non_blocking_1m_gap_spans=[(g_s, g_s + 300) for g_s in gap_buckets],
            )
            assert ok is True

        converged_cov = [
            (c.start_ts, c.end_ts, c.status, c.provider_gap)
            for c in await sqlite_b.get_coverage_intervals(key_5m)
        ]
        assert converged_cov == [
            (disjoint_5m[0][0], disjoint_5m[0][1], "COMPLETE", False),
            (gap_buckets[0], gap_buckets[0] + 300, "PROVIDER_GAP", True),
            (gap_buckets[1], gap_buckets[1] + 300, "PROVIDER_GAP", True),
            (disjoint_5m[1][0], disjoint_5m[1][1], "COMPLETE", False),
        ]
        from app.engine.bt7h_signals import resample_complete_buckets

        expected_5m_bars = resample_complete_buckets(
            bars_1m,
            source_tf="1m",
            target_tf="5m",
            root_symbol="MYM",
            horizon_close_utc=buckets[-1] + 300,
        )
        converged_bars = [
            (b.time, b.open, b.high, b.low, b.close, b.volume, b.is_closed)
            for b in await parquet_c.read_bars(key_5m, include_provisional=False)
        ]
        assert converged_bars == [
            (b.time, b.open, b.high, b.low, b.close, b.volume, b.is_closed)
            for b in expected_5m_bars
        ]
        wm_converged = await sqlite_b.get_watermark(key_5m)
        assert wm_converged is not None and wm_converged.last_closed_bar_time == clean_buckets[-1]
    finally:
        sqlite_s.close()
        sqlite_b.close()


@pytest.mark.asyncio
async def test_v2_benchmark_1410_gaps_and_semantic_oracle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (V2 Benchmark & Semantic Oracle): Recovering MYM.H27 5m with 1,410 PROVIDER_GAP
    + 78 clean_htf_spans achieves 100% semantic equivalence of SQLite interval sets and Parquet
    OHLCV tuples vs the serial reference, using <= 5 SQLite tx, <= 2 Parquet rewrites,
    >= 10x speedup, and < 100 MB peak memory delta.

    Defect caught: Per-span loops issuing 1,400+ serial SQLite transactions and Parquet
    rewrites, or semantic drift between batched and serial interval/OHLCV states.
    """
    t_start = _et_ts(2026, 11, 8, 18, 0, 0)
    # Construct 78 clean spans (3 buckets each = 234 buckets) alternating with 78 gap runs
    # totaling 1,410 gap buckets across 6 CME Globex days (276 buckets/day). Placing the final
    # 3-bucket clean span of each full day right before the 17:00-18:00 ET break keeps
    # clean_htf_spans at exactly 78.
    total_buckets = 1410 + 78 * 3
    all_buckets = _collect_open_5m_buckets(t_start, total_buckets, root_symbol="MYM")

    clean_bucket_indices: set[int] = set()
    gap_bucket_indices: list[int] = []
    pos = 0
    for day_idx in range(5):
        for run_in_day in range(13):
            gap_len = 21 if run_in_day == 0 else 18
            for _ in range(gap_len):
                gap_bucket_indices.append(pos)
                pos += 1
            for _ in range(3):
                clean_bucket_indices.add(pos)
                pos += 1
        assert pos == (day_idx + 1) * 276
    for run_in_day in range(13):
        gap_len = 21 if run_in_day == 12 else 17
        for _ in range(gap_len):
            gap_bucket_indices.append(pos)
            pos += 1
        for _ in range(3):
            clean_bucket_indices.add(pos)
            pos += 1
    assert pos == total_buckets
    assert len(gap_bucket_indices) == 1410
    assert len(clean_bucket_indices) == 78 * 3

    clean_buckets = [all_buckets[i] for i in sorted(clean_bucket_indices)]
    gap_buckets = [all_buckets[i] for i in gap_bucket_indices]
    # eff_now right at the end of the final 3-bucket (900s) clean span so all 1m slots are
    # covered up to closed_1m_end and all 1,410 gaps end <= closed_1m_end - 900.
    eff_now = all_buckets[-1] + 305
    assert all_buckets[-1] + 300 - all_buckets[-3] == 900
    closed_1m_end = latest_closed_bucket_end_utc(eff_now, "1m", root_symbol="MYM")

    key_1m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "1m")
    key_5m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "5m")

    bars_1m: list[OHLCVBar] = []
    for idx, b_s in enumerate(clean_buckets):
        bars_1m.extend(_make_1m_bars_for_5m_bucket(b_s, idx))
    # Include daily 17:00-18:00 ET maintenance breaks adjacent to day-end clean spans as COMPLETE
    # on 1m (matching 1m recovery's closed-break COMPLETE coverage).
    break_1m_spans: list[tuple[int, int]] = []
    for day_idx in range(5):
        day_last_clean_end = all_buckets[(day_idx + 1) * 276 - 1] + 300
        next_day_start = all_buckets[(day_idx + 1) * 276]
        if next_day_start > day_last_clean_end:
            break_1m_spans.append((day_last_clean_end, next_day_start))
    clean_1m_spans = _coalesce_spans(
        [(b_s, b_s + 300) for b_s in clean_buckets] + break_1m_spans
    )
    assert len(clean_1m_spans) == 78
    gap_1m_spans = [(g_s, g_s + 300) for g_s in gap_buckets]
    # Seed 10 stale 5m bars inside gap buckets so Parquet gap deletion also executes a rewrite.
    stale_5m_bars = [
        OHLCVBar(gap_buckets[i * 100], 43999.0, 44001.0, 43995.0, 43998.0, 1.0, is_closed=True)
        for i in range(10)
    ]

    async def _seed_fixture(
        root_dir: Path,
    ) -> tuple[Settings, SqliteStore, ParquetStore, _StoragePublicationCoordinator]:
        s = Settings(data_dir=root_dir / "data", signalr_enabled=False)
        db = SqliteStore(root_dir / "meta.db")
        db.initialize()
        crd = _StoragePublicationCoordinator()
        pq = ParquetStore(s.data_dir, sqlite_store=db, coordinator=crd)
        await pq.upsert_bars(key_1m, bars_1m, root_symbol="MYM", now_utc=eff_now)
        await pq.upsert_bars(key_5m, stale_5m_bars, root_symbol="MYM", now_utc=eff_now)
        for cs, ce in clean_1m_spans:
            await db.record_coverage(key_1m, cs, ce, status="COMPLETE")
        if hasattr(db, "record_provider_gaps_batch"):
            await db.record_provider_gaps_batch(key_1m, gap_1m_spans)
        else:
            for gs, ge in gap_1m_spans:
                await db.record_coverage(
                    key_1m, gs, ge, status="PROVIDER_GAP", provider_gap=True
                )
        return s, db, pq, crd

    # --- 1) Run Serial Reference Baseline on identical fixture ---
    s_ser, db_ser, pq_ser, crd_ser = await _seed_fixture(tmp_path / "serial")
    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client_ser:
            auth_ser = TopstepAuthService(s_ser, client_ser)
            await auth_ser.login("alice", "key-v2-serial")
            svc_ser = LiveFeedService(
                s_ser,
                auth_ser,
                object(),
                pq_ser,
                db_ser,
                signalr_hub=cast(Any, _ConnectedStubHub([CID_MYM_H27])),
                coordinator=crd_ser,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: eff_now,
            )
            c_ser = svc_ser.register_contract(CID_MYM_H27, live_mode=False)
            non_blocking_1m = _coalesce_spans(gap_1m_spans)
            ov_buckets, ov_spans = _overlapping_htf_bucket_spans(
                non_blocking_1m, "5m", horizon_end=closed_1m_end, root_symbol="MYM"
            )
            assert len(ov_buckets) == 1410
            clean_htf_ref = _subtract_spans([(all_buckets[0], closed_1m_end)], ov_spans)
            assert len(clean_htf_ref) == 78

            from app.engine.bt7h_signals import resample_complete_buckets

            resampled_ref = resample_complete_buckets(
                bars_1m,
                source_tf="1m",
                target_tf="5m",
                root_symbol="MYM",
                horizon_close_utc=closed_1m_end,
            )

            t_ser_0 = time.perf_counter()
            for b_ts in sorted(ov_buckets):
                b_s, b_e = bucket_bounds(b_ts, "5m", root_symbol="MYM")
                await db_ser.record_coverage(
                    key_5m,
                    b_s,
                    b_e,
                    status="PROVIDER_GAP",
                    provider_gap=True,
                    skip_if_complete=True,
                )
            db_ser.claim_active_repair(key_5m)
            ser_fences: list[int] = []
            try:
                for c_s, c_e in clean_htf_ref:
                    f_seq = await db_ser.begin_paired_repair(key_5m, c_s, c_e)
                    db_ser.register_active_repair_fence(f_seq)
                    ser_fences.append(f_seq)
                for (c_s, c_e), f_seq in zip(clean_htf_ref, ser_fences, strict=True):
                    span_bars = [b for b in resampled_ref if c_s <= b.time < c_e]
                    await db_ser.commit_paired_repair(
                        key_5m,
                        c_s,
                        c_e,
                        fence_seq=f_seq,
                        parquet_write=(
                            lambda sb=span_bars: pq_ser.upsert_bars(
                                key_5m, sb, root_symbol="MYM", now_utc=eff_now
                            )
                        )
                        if span_bars
                        else None,
                    )
            finally:
                for f_seq in ser_fences:
                    db_ser.release_active_repair(key_5m, f_seq)
            if resampled_ref:
                await db_ser.upsert_watermark(key_5m, max(b.time for b in resampled_ref))
            for g_s, g_e in ov_spans:
                await pq_ser.delete_bars_in_ranges(
                    key_5m,
                    [(g_s, g_e)],
                    root_symbol="MYM",
                    fence_guard=lambda gs=g_s, ge=g_e: db_ser.is_span_provider_gap_only_sync(
                        key_5m, gs, ge
                    ),
                )
            serial_elapsed = time.perf_counter() - t_ser_0
            _ = c_ser
            serial_intervals = [
                (c.start_ts, c.end_ts, c.status, c.quarantined_count, c.truncated, c.provider_gap)
                for c in await db_ser.get_coverage_intervals(key_5m)
            ]
            serial_bars = [
                (b.time, b.open, b.high, b.low, b.close, b.volume, b.is_closed)
                for b in await pq_ser.read_bars(key_5m, include_provisional=False)
            ]
            serial_wm = await db_ser.get_watermark(key_5m)
    finally:
        db_ser.close()

    # --- 2) Run Production _recover_higher_timeframes_from_1m & Instrument Counts ---
    s_bat, db_bat, pq_bat, crd_bat = await _seed_fixture(tmp_path / "batch")
    try:
        tx_counts = {"sqlite_begins": 0, "sqlite_ends": 0, "parquet_rewrites": 0}
        bat_conn = db_bat._ensure_conn_locked()

        def _trace_sqlite_commit(sql_stmt: str) -> None:
            normalized = sql_stmt.strip().upper()
            if normalized.startswith("BEGIN"):
                tx_counts["sqlite_begins"] += 1
            elif normalized.startswith(("COMMIT", "ROLLBACK")) or normalized == "END TRANSACTION":
                tx_counts["sqlite_ends"] += 1

        import app.storage.parquet_store as pq_mod

        orig_replace = pq_mod._atomic_replace_with_retry

        def _spy_replace(src: Path, dst: Path, *args: Any, **kwargs: Any) -> Any:
            tx_counts["parquet_rewrites"] += 1
            return orig_replace(src, dst, *args, **kwargs)

        monkeypatch.setattr(pq_mod, "_atomic_replace_with_retry", _spy_replace)

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client_bat:
            auth_bat = TopstepAuthService(s_bat, client_bat)
            await auth_bat.login("alice", "key-v2-batch")
            svc_bat = LiveFeedService(
                s_bat,
                auth_bat,
                object(),
                pq_bat,
                db_bat,
                signalr_hub=cast(Any, _ConnectedStubHub([CID_MYM_H27])),
                coordinator=crd_bat,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: eff_now,
            )
            c_bat = svc_bat.register_contract(CID_MYM_H27, live_mode=False)
            recon_1m = type("Recon", (), {"closed_bars": [], "open_bar": None})()

            bat_conn.set_trace_callback(_trace_sqlite_commit)
            t_bat_0 = time.perf_counter()
            ok = await svc_bat._recover_higher_timeframes_from_1m(
                cid=CID_MYM_H27,
                c_state=c_bat,
                higher_tfs=("5m",),
                backfill_start_1m=all_buckets[0],
                recon_1m=recon_1m,
                eff_now=eff_now,
                had_1m_gap=False,
                expected_gen=svc_bat._generation,
                expected_contract_gen=c_bat.generation,
                non_blocking_1m_gap_spans=_coalesce_spans(gap_1m_spans),
            )
            batch_elapsed = time.perf_counter() - t_bat_0
            bat_conn.set_trace_callback(None)
            observed_sqlite_tx = max(tx_counts["sqlite_begins"], tx_counts["sqlite_ends"])
            observed_parquet_rewrites = tx_counts["parquet_rewrites"]
            monkeypatch.setattr(pq_mod, "_atomic_replace_with_retry", orig_replace)

            # Measure peak memory delta on an identical clean fixture with tracemalloc.
            s_mem, db_mem, pq_mem, crd_mem = await _seed_fixture(tmp_path / "batch_mem")
            try:
                async with httpx.AsyncClient(transport=_make_auth_transport()) as client_mem:
                    auth_mem = TopstepAuthService(s_mem, client_mem)
                    await auth_mem.login("alice", "key-v2-mem")
                    svc_mem = LiveFeedService(
                        s_mem,
                        auth_mem,
                        object(),
                        pq_mem,
                        db_mem,
                        signalr_hub=cast(Any, _ConnectedStubHub([CID_MYM_H27])),
                        coordinator=crd_mem,
                        recovery_timeframes=("1m", "5m"),
                        scanner_enabled=False,
                        clock=lambda: eff_now,
                    )
                    c_mem = svc_mem.register_contract(CID_MYM_H27, live_mode=False)
                    tracemalloc.start()
                    tracemalloc.reset_peak()
                    ok_mem = await svc_mem._recover_higher_timeframes_from_1m(
                        cid=CID_MYM_H27,
                        c_state=c_mem,
                        higher_tfs=("5m",),
                        backfill_start_1m=all_buckets[0],
                        recon_1m=recon_1m,
                        eff_now=eff_now,
                        had_1m_gap=False,
                        expected_gen=svc_mem._generation,
                        expected_contract_gen=c_mem.generation,
                        non_blocking_1m_gap_spans=_coalesce_spans(gap_1m_spans),
                    )
                    _cur_mem, peak_mem_bytes = tracemalloc.get_traced_memory()
                    tracemalloc.stop()
                    assert ok_mem is True
            finally:
                db_mem.close()

            assert ok is True
            batch_intervals = [
                (c.start_ts, c.end_ts, c.status, c.quarantined_count, c.truncated, c.provider_gap)
                for c in await db_bat.get_coverage_intervals(key_5m)
            ]
            batch_bars = [
                (b.time, b.open, b.high, b.low, b.close, b.volume, b.is_closed)
                for b in await pq_bat.read_bars(key_5m, include_provisional=False)
            ]
            batch_wm = await db_bat.get_watermark(key_5m)

            # Exact semantic equivalence oracle (no post-hoc interval coalescing).
            assert batch_intervals == serial_intervals
            assert batch_bars == serial_bars
            assert batch_wm is not None and serial_wm is not None
            assert batch_wm.last_closed_bar_time == serial_wm.last_closed_bar_time

            speedup = serial_elapsed / max(batch_elapsed, 1e-6)
            peak_mb = peak_mem_bytes / (1024.0 * 1024.0)
            print(
                "V2_BENCHMARK_METRICS "
                f"sqlite_tx={observed_sqlite_tx} "
                f"parquet_rewrites={observed_parquet_rewrites} "
                f"serial_s={serial_elapsed:.4f} batch_s={batch_elapsed:.4f} "
                f"speedup={speedup:.2f}x peak_mb={peak_mb:.3f}"
            )
            assert observed_sqlite_tx <= 5, (
                f"Expected <= 5 SQLite tx, got {observed_sqlite_tx}"
            )
            assert observed_parquet_rewrites <= 2, (
                f"Expected <= 2 Parquet rewrites, got {observed_parquet_rewrites}"
            )
            assert speedup >= 10.0, (
                f"Expected >= 10x speedup, got {speedup:.2f}x "
                f"(serial={serial_elapsed:.3f}s, batch={batch_elapsed:.3f}s)"
            )
            assert peak_mb < 100.0, f"Expected < 100 MB peak memory delta, got {peak_mb:.2f} MB"
    finally:
        db_bat.close()


@pytest.mark.asyncio
async def test_dr007_dirty_startup_scoping_rollover_mode_toggle_and_unreadable_journal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: _refresh_dirty_startup_active scopes dirty-startup enforcement to tracked
    (contract_id, live_mode) pairs in _contracts while keeping _journal_unreadable globally
    fail-closed and NEVER deleting historical SQLite rows for retired contracts or inactive
    live_mode.

    Defect caught: Retired .Z26 fences/journal entries poisoning active .H27 dirty_startup_active,
    or deleting historical SQLite fences so retired .Z26 queries fail to block (422).
    """
    t_1800 = _et_ts(2026, 11, 9, 18, 0, 0)
    t_1805 = _et_ts(2026, 11, 9, 18, 5, 0)
    t_1810 = _et_ts(2026, 11, 9, 18, 10, 0)
    eff_now = t_1810 + 30  # closed_1m_end == t_1810 so .H27 has zero omitted tail

    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        agent_enabled=True,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    key_z26_sim = StorageDatasetKey("topstepx", False, CID_MES_Z26, "1m")
    key_h27_sim = StorageDatasetKey("topstepx", False, CID_MES_H27, "1m")

    try:
        # Seed retired .Z26 (live_mode=False) with pending SQLite fences, CORRUPTED row,
        # and close_intent_journal entry.
        await sqlite.add_startup_pending_fences(
            key_z26_sim, [(t_1800, t_1805, "omitted_tail")]
        )
        await sqlite.record_coverage(
            key_z26_sim, t_1800, t_1805, status="CORRUPTED", quarantined_count=1
        )
        # Seed active .H27 (live_mode=False) completely clean.
        h27_bars = [
            OHLCVBar(ts, 6000.0, 6002.0, 5999.0, 6001.0, 5.0, is_closed=True)
            for ts in range(t_1800, t_1810, 60)
        ]
        await parquet.upsert_bars(key_h27_sim, h27_bars, root_symbol="MES", now_utc=t_1810)
        await sqlite.record_coverage(key_h27_sim, t_1800, t_1810, status="COMPLETE")
        await sqlite.upsert_watermark(key_h27_sim, t_1810 - 60)

        j_path = Path(settings.data_dir) / "close_intent_journal.json"
        j_path.parent.mkdir(parents=True, exist_ok=True)
        j_id = LiveFeedService._journal_entry_id(key_z26_sim, t_1805, t_1810)
        j_path.write_text(
            json.dumps(
                {
                    "version": 2,
                    "entries": {
                        j_id: {
                            "provider": "topstepx",
                            "contract_id": CID_MES_Z26,
                            "live_mode": False,
                            "timeframe": "1m",
                            "interval_start": t_1805,
                            "interval_end": t_1810,
                            "root_symbol": "MES",
                            "kind": "close_intent",
                            "entry_seq": 1,
                            "created_at_utc": t_1805,
                        }
                    },
                }
            ),
            encoding="utf-8",
        )

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr007")
            hub = _ConnectedStubHub([CID_MES_H27])
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: eff_now,
            )

            # Capture exact .Z26 SQLite row IDs, bounds, and reasons before scoping transitions.
            def _z26_sqlite_snapshot() -> tuple[
                list[tuple[int, int, int, str]],
                list[tuple[int, int, int, str, str]],
            ]:
                conn = sqlite._ensure_conn_locked()
                f_rows = conn.execute(
                    """
                    SELECT id, start_ts, end_ts, reason
                    FROM startup_pending_fences
                    WHERE contract_id = ? AND live_mode = 0
                    ORDER BY id ASC
                    """,
                    (CID_MES_Z26,),
                ).fetchall()
                c_rows = conn.execute(
                    """
                    SELECT id, start_ts, end_ts, status, repair_reason
                    FROM coverage_intervals
                    WHERE contract_id = ? AND live_mode = 0 AND timeframe = '1m'
                    ORDER BY id ASC
                    """,
                    (CID_MES_Z26,),
                ).fetchall()
                return (
                    [
                        (int(r["id"]), int(r["start_ts"]), int(r["end_ts"]), str(r["reason"]))
                        for r in f_rows
                    ],
                    [
                        (
                            int(r["id"]),
                            int(r["start_ts"]),
                            int(r["end_ts"]),
                            str(r["status"]),
                            str(r["repair_reason"] or ""),
                        )
                        for r in c_rows
                    ],
                )

            initial_z26_fences, initial_z26_cov = _z26_sqlite_snapshot()
            assert len(initial_z26_fences) >= 1
            assert any(st == "CORRUPTED" for _, _, _, st, _ in initial_z26_cov)

            # 1) Active .H27 (live_mode=False) must NOT have _dirty_startup_active poisoned by .Z26.
            await svc.set_active_contracts([CID_MES_H27], live_mode=False)
            dirty = await svc.run_startup_integrity_barrier(now_utc=eff_now)
            assert dirty is False
            assert svc._dirty_startup_active is False
            assert await svc._refresh_dirty_startup_active() is False
            assert await sqlite.get_startup_pending_fences(key=key_h27_sim) == []
            post_barrier_z26_fences, post_barrier_z26_cov = _z26_sqlite_snapshot()
            assert post_barrier_z26_fences[0] == initial_z26_fences[0]
            assert post_barrier_z26_cov == initial_z26_cov

            # Historical .Z26 rows in SQLite remain completely untouched!
            z26_fences = await sqlite.get_startup_pending_fences(key=key_z26_sim)
            assert len(z26_fences) >= 1
            z26_cov = await sqlite.get_coverage_intervals(key_z26_sim)
            assert any(c.status == "CORRUPTED" for c in z26_cov)

            # ContextService: .H27 succeeds while retired .Z26 fails closed (422).
            ctx_svc = ChartContextService(
                settings,
                parquet_store=parquet,
                sqlite_store=sqlite,
                command_service=CommandService(sqlite),
                coordinator=coord,
                storage_unhealthy_provider=lambda: svc.is_storage_unhealthy,
                journal_fence_state_provider=svc.get_journal_fence_state,
            )
            await ctx_svc.update_context(
                workspace_id="ws-h27",
                active_pane_id="pane-h27",
                panes=[
                    {
                        "pane_id": "pane-h27",
                        "root_symbol": "MES",
                        "contract_id": CID_MES_H27,
                        "timeframe": "1m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            h27_res = await ctx_svc.list_indicators(
                workspace_id="ws-h27", pane_id="pane-h27"
            )
            assert h27_res["indicators"] == []

            await ctx_svc.update_context(
                workspace_id="ws-z26",
                active_pane_id="pane-z26",
                panes=[
                    {
                        "pane_id": "pane-z26",
                        "root_symbol": "MES",
                        "contract_id": CID_MES_Z26,
                        "timeframe": "1m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(workspace_id="ws-z26", pane_id="pane-z26")

            # 2) Toggling live_mode=True on .Z26 must NOT match live_mode=False fences.
            await svc.set_active_contracts([CID_MES_Z26], live_mode=True)
            assert await svc._refresh_dirty_startup_active() is False
            assert svc._dirty_startup_active is False

            # 3) Reactivating retired .Z26 with live_mode=False immediately activates dirty startup.
            await svc.set_active_contracts([CID_MES_Z26], live_mode=False)
            assert await svc._refresh_dirty_startup_active() is True
            assert svc._dirty_startup_active is True
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(workspace_id="ws-z26", pane_id="pane-z26")

            # Switching back to clean .H27 clears _dirty_startup_active while keeping .Z26 rows.
            await svc.set_active_contracts([CID_MES_H27], live_mode=False)
            assert svc._dirty_startup_active is False
            assert _z26_sqlite_snapshot() == (post_barrier_z26_fences, initial_z26_cov)

            # Concurrent out-of-order refresh + mid-await _journal_unreadable mutation must never
            # overwrite _dirty_startup_active with stale False.
            orig_get_fences = sqlite.get_startup_pending_fences
            gate_reached = asyncio.Event()
            release_stale_call = asyncio.Event()
            stale_call_done = False

            async def _stalled_get_fences(*args: Any, **kwargs: Any) -> Any:
                nonlocal stale_call_done
                if not stale_call_done and not kwargs:
                    stale_call_done = True
                    gate_reached.set()
                    await release_stale_call.wait()
                    return []
                return await orig_get_fences(*args, **kwargs)

            monkeypatch.setattr(sqlite, "get_startup_pending_fences", _stalled_get_fences)
            try:
                stale_task = asyncio.create_task(svc._refresh_dirty_startup_active())
                await gate_reached.wait()
                with svc._journal_io_lock:
                    svc._journal_unreadable = True
                assert await svc._refresh_dirty_startup_active() is True
                release_stale_call.set()
                await stale_task
                assert svc._dirty_startup_active is True
            finally:
                monkeypatch.setattr(sqlite, "get_startup_pending_fences", orig_get_fences)
                with svc._journal_io_lock:
                    svc._journal_unreadable = False

            # 4) Unreadable journal always latches _dirty_startup_active=True globally!
            j_path.write_text("{corrupt-json", encoding="utf-8")
            svc._journal_entries.clear()
            dirty_corrupt = await svc.run_startup_integrity_barrier(now_utc=eff_now)
            assert dirty_corrupt is True
            assert svc._dirty_startup_active is True
            assert await svc._refresh_dirty_startup_active() is True
            assert svc.is_storage_unhealthy is True
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(workspace_id="ws-h27", pane_id="pane-h27")
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr005_skipped_single_gap_and_superseded_batch_abort_safely(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: (1) Single-span _record_provider_gaps_batch_locked skipped by concurrent
    15m COMPLETE returns [] and never deletes HTF Parquet bars or retires fences;
    (2) Superseded clean_htf_spans batch returns False, increments c_state.unresolved_gaps,
    skips watermark update, and emits zero RECOVERED_HISTORICAL signals for uncommitted bars.

    Defect caught: False PROVIDER_GAP deletion/fence retirement after concurrent 15m COMPLETE,
    or emitting/watermarking uncommitted bars when commit_paired_repair returns False.
    """
    t0 = _et_ts(2026, 11, 9, 18, 0, 0)
    buckets_5m = _collect_open_5m_buckets(t0, 6, root_symbol="MYM")
    # 45m bucket [b45_s, b45_e) = first 9 * 5m = 2700s; put gap in [t0, t0 + 2700) and
    # complete 1m tail in [t0 + 2700, t0 + 3600) so recent_cutoff_1m is past t0 + 2700.
    b45_s = t0
    b45_e = t0 + 2700
    eff_now_45 = t0 + 3660

    s_a = Settings(data_dir=tmp_path / "data_a", signalr_enabled=False)
    db_a = SqliteStore(tmp_path / "meta_a.db")
    db_a.initialize()
    crd_a = _StoragePublicationCoordinator()
    pq_a = ParquetStore(s_a.data_dir, sqlite_store=db_a, coordinator=crd_a)

    key_1m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "45m")

    try:
        tail_1m_bars = [
            OHLCVBar(ts, 44000.0, 44002.0, 43998.0, 44001.0, 5.0, is_closed=True)
            for ts in range(b45_e, t0 + 3600, 60)
        ]
        await pq_a.upsert_bars(key_1m, tail_1m_bars, root_symbol="MYM", now_utc=eff_now_45)
        await db_a.record_coverage(
            key_1m, b45_s, b45_e, status="PROVIDER_GAP", provider_gap=True
        )
        await db_a.record_coverage(key_1m, b45_e, t0 + 3600, status="COMPLETE")
        # Seed existing 45m bar, stale PROVIDER_GAP row, and pending fence.
        existing_45m_bar = OHLCVBar(
            b45_s, 44010.0, 44020.0, 44000.0, 44015.0, 100.0, is_closed=True
        )
        await pq_a.upsert_bars(key_45m, [existing_45m_bar], root_symbol="MYM", now_utc=eff_now_45)
        await db_a.record_coverage(
            key_45m, b45_s, b45_e, status="PROVIDER_GAP", provider_gap=True
        )
        await db_a.add_startup_pending_fences(key_45m, [(b45_s, b45_e, "omitted_tail")])

        orig_record_cov = db_a.record_coverage

        async def _racing_record_cov(
            key: StorageDatasetKey,
            start_ts: int,
            end_ts: int,
            **kwargs: Any,
        ) -> None:
            if key == key_45m and kwargs.get("status") == "PROVIDER_GAP":
                await orig_record_cov(key_15m, b45_s, b45_e, status="COMPLETE", heal_existing=True)
                await orig_record_cov(key, start_ts, end_ts, **kwargs)
                # Mutate key_15m away from COMPLETE after rollback to guard against TOCTOU.
                await orig_record_cov(
                    key_15m, b45_s, b45_e, status="CORRUPTED", quarantined_count=1
                )
                assert kwargs.get("out_mutated_spans") == []
                return
            await orig_record_cov(key, start_ts, end_ts, **kwargs)

        monkeypatch.setattr(db_a, "record_coverage", _racing_record_cov)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client_a:
            auth_a = TopstepAuthService(s_a, client_a)
            await auth_a.login("alice", "key-skip-45m")
            svc_a = LiveFeedService(
                s_a,
                auth_a,
                object(),
                pq_a,
                db_a,
                signalr_hub=cast(Any, _ConnectedStubHub([CID_MYM_H27])),
                coordinator=crd_a,
                recovery_timeframes=("1m", "45m"),
                scanner_enabled=False,
                clock=lambda: eff_now_45,
            )
            c_a = svc_a.register_contract(CID_MYM_H27, live_mode=False)
            recon_1m = type("Recon", (), {"closed_bars": [], "open_bar": None})()
            await svc_a._recover_higher_timeframes_from_1m(
                cid=CID_MYM_H27,
                c_state=c_a,
                higher_tfs=("45m",),
                backfill_start_1m=b45_s,
                recon_1m=recon_1m,
                eff_now=eff_now_45,
                had_1m_gap=False,
                expected_gen=svc_a._generation,
                expected_contract_gen=c_a.generation,
                non_blocking_1m_gap_spans=[(b45_s, b45_e)],
            )

        bars_45_after = await pq_a.read_bars(key_45m, include_provisional=False)
        assert [b.time for b in bars_45_after] == [b45_s]
        assert len(await db_a.get_startup_pending_fences(key=key_45m)) == 1
    finally:
        db_a.close()

    # Part B: Superseded clean_htf_spans commit returns False -> no watermark, no historical emit.
    s_b = Settings(data_dir=tmp_path / "data_b", signalr_enabled=False)
    db_b = SqliteStore(tmp_path / "meta_b.db")
    db_b.initialize()
    crd_b = _StoragePublicationCoordinator()
    pq_b = ParquetStore(s_b.data_dir, sqlite_store=db_b, coordinator=crd_b)
    key_5m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "5m")

    try:
        clean_b = [buckets_5m[0], buckets_5m[1], buckets_5m[3], buckets_5m[4], buckets_5m[5]]
        gap_b = [buckets_5m[2]]
        bars_1m_b: list[OHLCVBar] = []
        for idx, bs in enumerate(clean_b):
            bars_1m_b.extend(_make_1m_bars_for_5m_bucket(bs, idx))
        eff_now_b = buckets_5m[-1] + 305
        await pq_b.upsert_bars(key_1m, bars_1m_b, root_symbol="MYM", now_utc=eff_now_b)
        for bs in clean_b:
            await db_b.record_coverage(key_1m, bs, bs + 300, status="COMPLETE")
        for gs in gap_b:
            await db_b.record_coverage(
                key_1m, gs, gs + 300, status="PROVIDER_GAP", provider_gap=True
            )

        orig_commit = db_b.commit_paired_repair
        superseded_once = False

        async def _superseding_commit(
            key: StorageDatasetKey,
            start_ts: int,
            end_ts: int,
            *,
            fence_seq: int,
            **kwargs: Any,
        ) -> bool:
            nonlocal superseded_once
            if key == key_5m and not superseded_once and kwargs.get("extra_complete_spans"):
                superseded_once = True
                # Force fence supersession right before commit_paired_repair runs.
                conc_f = await db_b.begin_paired_repair(key_5m, clean_b[0], clean_b[0] + 300)
                await orig_commit(
                    key_5m, clean_b[0], clean_b[0] + 300, fence_seq=conc_f, parquet_write=None
                )
            return await orig_commit(key, start_ts, end_ts, fence_seq=fence_seq, **kwargs)

        monkeypatch.setattr(db_b, "commit_paired_repair", _superseding_commit)

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client_b:
            auth_b = TopstepAuthService(s_b, client_b)
            await auth_b.login("alice", "key-supersede-5m")
            svc_b = LiveFeedService(
                s_b,
                auth_b,
                object(),
                pq_b,
                db_b,
                signalr_hub=cast(Any, _ConnectedStubHub([CID_MYM_H27])),
                coordinator=crd_b,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: eff_now_b,
            )
            emitted: list[int] = []

            async def _capture_signal(evt: Any, source: str) -> None:
                if source == "RECOVERED_HISTORICAL" and evt.timeframe == "5m":
                    emitted.append(evt.bar.time)

            monkeypatch.setattr(svc_b, "_emit_signal", _capture_signal)
            c_b = svc_b.register_contract(CID_MYM_H27, live_mode=False)
            recon_1m_b = type("Recon", (), {"closed_bars": [], "open_bar": None})()
            res = await svc_b._recover_higher_timeframes_from_1m(
                cid=CID_MYM_H27,
                c_state=c_b,
                higher_tfs=("5m",),
                backfill_start_1m=buckets_5m[0],
                recon_1m=recon_1m_b,
                eff_now=eff_now_b,
                had_1m_gap=False,
                expected_gen=svc_b._generation,
                expected_contract_gen=c_b.generation,
                non_blocking_1m_gap_spans=[(gs, gs + 300) for gs in gap_b],
            )
            assert res is False
            assert superseded_once is True
            assert c_b.unresolved_gaps >= 1
            assert emitted == []
            assert "5m" not in c_b.watermarks
            assert await db_b.get_watermark(key_5m) is None
    finally:
        db_b.close()


def _utc_epoch(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> int:
    from datetime import UTC

    return int(datetime(year, month, day, hour, minute, tzinfo=UTC).timestamp())


def test_dr003_canonical_topstepx_contract_grammar() -> None:
    """Contract: Strict 5-segment TopstepX canonical contract parser resolves FX aliases
    (EU6->6E, BP6->6B, DA6->6A), computes first-of-next-month UTC terminal horizon, checks
    expiry boundaries, and rejects malformed/unknown/whitespace IDs.

    Defect caught: Permissive root inference misclassifying malformed IDs (e.g. BAD.MES.Z26)
    or unknown roots as retired/expired contracts.
    """
    from app.engine.instruments import (
        contract_terminal_horizon_utc,
        is_contract_definitely_expired,
        parse_canonical_topstepx_contract,
    )

    assert parse_canonical_topstepx_contract("CON.F.US.MES.Z26") == ("MES", 2026, 12)
    assert parse_canonical_topstepx_contract("CON.F.US.MES.H27") == ("MES", 2027, 3)
    assert parse_canonical_topstepx_contract("CON.F.US.EU6.H27") == ("6E", 2027, 3)
    assert parse_canonical_topstepx_contract("CON.F.US.BP6.M26") == ("6B", 2026, 6)
    assert parse_canonical_topstepx_contract("CON.F.US.DA6.Z26") == ("6A", 2026, 12)

    for bad in (
        "BAD.MES.Z26",
        "CON.F.US.MES.Z26.EXTRA",
        "CON.F.US.MES.Z2026",
        "CON.F.US.MES.A26",
        "CON.F.US.UNKNOWN.Z26",
        " CON.F.US.MES.Z26",
        "CON.F.US.MES.Z26 ",
        "",
    ):
        assert parse_canonical_topstepx_contract(bad) is None
        assert contract_terminal_horizon_utc(bad) is None
        assert is_contract_definitely_expired(bad, _utc_epoch(2030, 1, 1)) is False

    dec_terminal = _utc_epoch(2027, 1, 1, 0, 0)
    assert contract_terminal_horizon_utc("CON.F.US.MES.Z26") == dec_terminal
    assert is_contract_definitely_expired("CON.F.US.MES.Z26", dec_terminal - 1) is False
    assert is_contract_definitely_expired("CON.F.US.MES.Z26", dec_terminal) is True


@pytest.mark.asyncio
async def test_dr003_lifespan_clean_shutdown_writes_marker_with_retired_z26_and_active_h27(
    tmp_path: Path,
) -> None:
    """Contract: Real FastAPI lifespan shutdown with completed stop(write_clean_marker=False)
    and QUIESCED_CLEAN executor drain publishes and consumes ShutdownAuthorityReceipt, allows
    pre-expiry CON.F.US.MES.Z26 fences to stop vetoing clean_shutdown.marker when active
    CON.F.US.MES.H27 is committed, retains Z26 SQLite fences untouched, keeps R04 refusing Z26,
    and yields marker_valid=True (0 new Z26 rows) on reboot #2.

    Defect caught: Retired Z26 fences permanently vetoing clean_shutdown.marker across every
    orderly restart while H27 is the committed active front contract.
    """
    from app.main import create_app

    now_utc = _utc_epoch(2026, 12, 29, 12, 0)
    data_dir = tmp_path / "lifespan_clean" / "data"
    sqlite_path = data_dir / "metadata.db"
    marker_path = data_dir / "clean_shutdown.marker"
    key_z26 = StorageDatasetKey("topstepx", False, CID_MES_Z26, "1m")

    # Seed pre-expiry Z26 fence and CORRUPTED coverage prior to boot #1.
    seed_db = SqliteStore(sqlite_path)
    seed_db.initialize()
    try:
        t_s = _et_ts(2026, 12, 10, 10, 0)
        await seed_db.add_startup_pending_fences(key_z26, [(t_s, t_s + 60, "omitted_tail")])
        await seed_db.record_coverage(
            key_z26, t_s, t_s + 60, status="CORRUPTED", quarantined_count=1
        )
    finally:
        seed_db.close()

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-dr003-clean"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "contracts": [
                        {
                            "id": CID_MES_H27,
                            "symbolId": "F.US.MES",
                            "activeContract": True,
                        }
                    ]
                },
            )
        return httpx.Response(404)

    settings = Settings(
        data_dir=data_dir,
        signalr_enabled=False,
        alert_scanner_enabled=True,
    )

    # Boot #1: resolve active H27, verify clean shutdown writes marker & clears receipt.
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as upstream:
        app1 = create_app(settings=settings, http_client=upstream, clock=lambda: now_utc)
        async with app1.router.lifespan_context(app1):
            svc1: LiveFeedService = app1.state.live_feed_service
            svc1._scanner_symbols = ("MES",)
            await app1.state.topstep_auth.login("alice", "key-dr003-clean", live=False)
            await svc1.resolve_and_register_scanner_contracts(live_mode=False)
            assert CID_MES_H27 in svc1._contracts
            assert CID_MES_Z26 not in svc1._contracts
            post_boot1_z26_fences = await app1.state.sqlite_store.get_startup_pending_fences(
                key=key_z26
            )
            assert len(post_boot1_z26_fences) >= 1
        assert getattr(app1.state.live_feed_service, "_shutdown_authority_receipt", None) is None

    assert marker_path.is_file(), "Orderly lifespan shutdown must write clean_shutdown.marker"

    # Reboot #2: marker is valid (consumed, 0 new Z26 rows), Z26 fences retained, R04 fails closed.
    marker_payload = json.loads(marker_path.read_text(encoding="utf-8"))
    assert marker_payload.get("clean") is True
    assert marker_payload.get("version") == 1
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as upstream2:
        app2 = create_app(settings=settings, http_client=upstream2, clock=lambda: now_utc + 60)
        async with app2.router.lifespan_context(app2):
            assert not marker_path.exists(), "clean_shutdown.marker must be consumed on boot #2"
            sqlite2: SqliteStore = app2.state.sqlite_store
            z26_fences = await sqlite2.get_startup_pending_fences(key=key_z26)
            assert z26_fences == post_boot1_z26_fences
            assert any(f.reason == "omitted_tail" for f in z26_fences)

            # Registering active H27 scopes _dirty_startup_active=False (Z26 stays retained).
            svc2: LiveFeedService = app2.state.live_feed_service
            svc2._scanner_symbols = ("MES",)
            await app2.state.topstep_auth.login("alice", "key-dr003-clean-2", live=False)
            await svc2.resolve_and_register_scanner_contracts(live_mode=False)
            assert svc2._dirty_startup_active is False

            ctx_svc: ChartContextService = app2.state.chart_context_service
            await ctx_svc.update_context(
                workspace_id="ws-r04-z26",
                active_pane_id="pane-z26",
                panes=[
                    {
                        "pane_id": "pane-z26",
                        "root_symbol": "MES",
                        "contract_id": CID_MES_Z26,
                        "timeframe": "1m",
                        "live_mode": False,
                        "playback_mode": "live",
                    }
                ],
            )
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(workspace_id="ws-r04-z26", pane_id="pane-z26")


@pytest.mark.asyncio
async def test_dr003_lifespan_cancelled_stop_inside_suppress_and_late_completion_writes_no_marker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (IG-01 / V6-05): Inside FastAPI lifespan shutdown, cancelling/timing out
    live_feed_service.stop(write_clean_marker=False) while it is awaiting a cancelled child task
    inside its teardown (and even if stop() completes late after the deadline) while
    executor_arbiter returns QUIESCED_CLEAN MUST propagate parent CancelledError, leave
    _shutdown_authority_receipt as None, and write 0 clean_shutdown.marker files.

    Defect caught: Swallowing parent CancelledError inside
    `with suppress(CancelledError): await child` or gating clean_shutdown.marker solely on
    `drain_res.status == 'QUIESCED_CLEAN'` would write a false clean marker after an incomplete
    shutdown.
    """
    from app.main import create_app

    now_utc = _utc_epoch(2026, 12, 29, 12, 0)
    data_dir = tmp_path / "lifespan_cancel" / "data"
    sqlite_path = data_dir / "metadata.db"
    marker_path = data_dir / "clean_shutdown.marker"
    key_z26 = StorageDatasetKey("topstepx", False, CID_MES_Z26, "1m")

    seed_db = SqliteStore(sqlite_path)
    seed_db.initialize()
    try:
        t_s = _et_ts(2026, 12, 10, 10, 0)
        await seed_db.add_startup_pending_fences(key_z26, [(t_s, t_s + 60, "omitted_tail")])
    finally:
        seed_db.close()

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-dr003-cancel"})
        if request.url.path == "/api/Contract/search":
            return httpx.Response(
                200,
                json={
                    "contracts": [
                        {"id": CID_MES_H27, "symbolId": "F.US.MES", "activeContract": True}
                    ]
                },
            )
        return httpx.Response(404)

    settings = Settings(
        data_dir=data_dir,
        signalr_enabled=False,
        alert_scanner_enabled=True,
    )

    child_started = asyncio.Event()
    child_cancelled = asyncio.Event()
    stop_cancelled_propagated = False
    stop_returned_normally = False

    async def _slow_cancelled_child() -> None:
        child_started.set()
        try:
            await asyncio.sleep(10.0)
        except asyncio.CancelledError:
            child_cancelled.set()
            # Keep awaiting briefly so parent cancel hits while child is finishing cancel.
            await asyncio.sleep(0.2)
            raise

    # Case 1: Parent cancel arrives while stop() awaits a child task inside cancel cleanup.
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as upstream:
        app = create_app(settings=settings, http_client=upstream, clock=lambda: now_utc)
        async with app.router.lifespan_context(app):
            svc: LiveFeedService = app.state.live_feed_service
            svc._scanner_symbols = ("MES",)
            await app.state.topstep_auth.login("alice", "key-dr003-cancel", live=False)
            await svc.resolve_and_register_scanner_contracts(live_mode=False)

            # Attach a stubborn child task as _recovery_task and shorten lifespan deadline wait.
            stubborn_child = asyncio.create_task(_slow_cancelled_child())
            await child_started.wait()
            svc._recovery_task = stubborn_child

            orig_stop = svc.stop

            async def _wrapped_stop(*, write_clean_marker: bool = True) -> None:
                nonlocal stop_cancelled_propagated, stop_returned_normally
                try:
                    await orig_stop(write_clean_marker=write_clean_marker)
                    stop_returned_normally = True
                except asyncio.CancelledError:
                    stop_cancelled_propagated = True
                    raise

            monkeypatch.setattr(svc, "stop", _wrapped_stop)

            orig_wait = asyncio.wait

            async def _short_wait(fs: Any, *args: Any, **kwargs: Any) -> Any:
                # Expire only the initial live_stop_task wait quickly so lifespan cancels stop().
                if kwargs.get("timeout", 99) > 1.0:
                    await child_cancelled.wait()
                    return set(), set(fs)
                return await orig_wait(fs, *args, **kwargs)

            monkeypatch.setattr(asyncio, "wait", _short_wait)

        assert child_cancelled.is_set()
        assert stop_cancelled_propagated is True, (
            "Parent CancelledError must NOT be swallowed by stop()"
        )
        assert stop_returned_normally is False
        assert getattr(svc, "_shutdown_authority_receipt", None) is None
        assert not marker_path.exists()

    # Case 2: Late completion after deadline while executor returns QUIESCED_CLEAN.
    late_done = asyncio.Event()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as upstream2:
        app2 = create_app(settings=settings, http_client=upstream2, clock=lambda: now_utc)
        async with app2.router.lifespan_context(app2):
            svc2: LiveFeedService = app2.state.live_feed_service
            svc2._scanner_symbols = ("MES",)
            await app2.state.topstep_auth.login("alice", "key-dr003-late", live=False)
            await svc2.resolve_and_register_scanner_contracts(live_mode=False)

            orig_stop2 = svc2.stop

            async def _late_stop(*, write_clean_marker: bool = True) -> None:
                await asyncio.sleep(0.02)
                await orig_stop2(write_clean_marker=write_clean_marker)
                late_done.set()

            monkeypatch.setattr(svc2, "stop", _late_stop)
            orig_wait2 = asyncio.wait

            async def _timeout_wait2(fs: Any, *args: Any, **kwargs: Any) -> Any:
                if kwargs.get("timeout", 99) > 1.0:
                    await asyncio.sleep(0.05)
                    return set(), set(fs)
                return await orig_wait2(fs, *args, **kwargs)

            monkeypatch.setattr(asyncio, "wait", _timeout_wait2)

        assert late_done.is_set()
        assert getattr(svc2, "_shutdown_authority_receipt", None) is None
        assert not marker_path.exists()


@pytest.mark.asyncio
async def test_dr003_inline_stop_and_authority_invalidation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Inline stop(write_clean_marker=True) writes clean_shutdown.marker and clears
    _shutdown_authority_receipt on success; teardown exception leaves receipt None and writes
    0 markers; stale boot_id/stop_seq receipts, inactive singleton (activeContract=False),
    abandoned async resolution, failed refresh, mode change, scanner disable, and logout all
    fail closed and prevent clean_shutdown.marker from being written.

    Defect caught: Stale, inactive, or post-exception authority falsely allowing retired Z26
    fences to pass finalize_clean_shutdown_marker().
    """
    from app.services.live_feed_service import ShutdownAuthorityReceipt

    now_utc = _utc_epoch(2026, 12, 29, 12, 0)
    key_z26 = StorageDatasetKey("topstepx", False, CID_MES_Z26, "1m")

    async def _make_svc(
        sub: str,
        matched_payload: dict[str, Any],
    ) -> tuple[LiveFeedService, SqliteStore, Path, httpx.AsyncClient, TopstepAuthService]:
        s = Settings(
            data_dir=tmp_path / sub / "data",
            signalr_enabled=False,
            alert_scanner_enabled=True,
        )
        db = SqliteStore(s.data_dir / "metadata.db")
        db.initialize()
        t_s = _et_ts(2026, 12, 10, 10, 0)
        await db.add_startup_pending_fences(key_z26, [(t_s, t_s + 60, "omitted_tail")])
        pq = ParquetStore(s.data_dir, sqlite_store=db)
        client = httpx.AsyncClient(transport=_make_auth_transport())
        auth = TopstepAuthService(s, client)
        await auth.login("alice", f"key-{sub}", live=False)

        class _Rest:
            async def resolve_symbol(self, sym: str, live: bool | None = None) -> dict[str, Any]:
                return dict(matched_payload)

        svc = LiveFeedService(
            s,
            auth,
            _Rest(),
            pq,
            db,
            signalr_hub=cast(Any, _ConnectedStubHub()),
            scanner_symbols=("MES",),
            scanner_enabled=True,
            clock=lambda: now_utc,
        )
        await svc.start()
        return svc, db, s.data_dir / "clean_shutdown.marker", client, auth

    active_h27 = {"id": CID_MES_H27, "symbolId": "F.US.MES", "activeContract": True}

    # 1) Inline stop(write_clean_marker=True) succeeds and clears receipt afterward.
    svc1, db1, m1, c1, _ = await _make_svc("inline_ok", active_h27)
    try:
        await svc1.resolve_and_register_scanner_contracts(live_mode=False)
        await svc1.stop(write_clean_marker=True)
        assert m1.is_file()
        assert svc1._shutdown_authority_receipt is None
        # Second direct call after consumption fails closed.
        assert await svc1.finalize_clean_shutdown_marker() is False
    finally:
        db1.close()
        await c1.aclose()

    # 2) Teardown exception leaves receipt None and writes 0 markers.
    svc2, db2, m2, c2, _ = await _make_svc("inline_exc", active_h27)
    try:
        await svc2.resolve_and_register_scanner_contracts(live_mode=False)

        async def _boom() -> None:
            raise RuntimeError("hub stop boom")

        monkeypatch.setattr(svc2, "_stop_hub_locked", _boom)
        with pytest.raises(RuntimeError, match="hub stop boom"):
            await svc2.stop(write_clean_marker=True)
        assert svc2._shutdown_authority_receipt is None
        assert not m2.exists()
        assert await svc2.finalize_clean_shutdown_marker() is False
    finally:
        db2.close()
        await c2.aclose()

    # 3) Stale boot_id / stop_seq receipt ignored and cleared.
    svc3, db3, m3, c3, _ = await _make_svc("stale_rcpt", active_h27)
    try:
        svc3._stopping = True
        svc3._stop_seq = 5
        svc3._shutdown_authority_receipt = ShutdownAuthorityReceipt(
            boot_id="wrong-boot",
            stop_seq=5,
            stop_completed=True,
            fronts={("topstepx", False, "MES"): CID_MES_H27},
        )
        assert await svc3.finalize_clean_shutdown_marker() is False
        assert svc3._shutdown_authority_receipt is None
        svc3._shutdown_authority_receipt = ShutdownAuthorityReceipt(
            boot_id=svc3._boot_id,
            stop_seq=4,
            stop_completed=True,
            fronts={("topstepx", False, "MES"): CID_MES_H27},
        )
        assert await svc3.finalize_clean_shutdown_marker() is False
        assert svc3._shutdown_authority_receipt is None
        assert not m3.exists()
    finally:
        db3.close()
        await c3.aclose()

    # 4) Inactive singleton (activeContract=False) must NOT grant retirement authority.
    inactive_h27 = {"id": CID_MES_H27, "symbolId": "F.US.MES", "activeContract": False}
    svc4, db4, m4, c4, _ = await _make_svc("inactive", inactive_h27)
    try:
        await svc4.resolve_and_register_scanner_contracts(live_mode=False)
        assert CID_MES_H27 in svc4._contracts  # subscription fallback decoupled
        await svc4.stop(write_clean_marker=True)
        assert not m4.exists()
    finally:
        db4.close()
        await c4.aclose()

    # 5) Logout / on_auth_disconnected clears authority before stop().
    svc5, db5, m5, c5, auth5 = await _make_svc("logout", active_h27)
    try:
        await svc5.resolve_and_register_scanner_contracts(live_mode=False)
        assert svc5._authoritative_front_contracts.get(("topstepx", False, "MES")) == CID_MES_H27
        await auth5.disconnect()
        await svc5.on_auth_disconnected()
        assert svc5._authoritative_front_contracts == {}
        assert not m5.exists()
    finally:
        db5.close()
        await c5.aclose()

    # 6) Mode change clears prior mode authority; scanner disable clears authority.
    svc6, db6, m6, c6, _ = await _make_svc("mode_disable", active_h27)
    try:
        await svc6.resolve_and_register_scanner_contracts(live_mode=False)
        assert ("topstepx", False, "MES") in svc6._authoritative_front_contracts
        svc6._reset_contracts_live_mode_locked(True)
        assert ("topstepx", False, "MES") not in svc6._authoritative_front_contracts

        await svc6.resolve_and_register_scanner_contracts(live_mode=False)
        assert ("topstepx", False, "MES") in svc6._authoritative_front_contracts
        await svc6.set_scanner_enabled(False)
        assert svc6._authoritative_front_contracts == {}
        await svc6.stop(write_clean_marker=True)
        assert not m6.exists()
    finally:
        db6.close()
        await c6.aclose()

    # 7) Failed refresh pops prior authority fail-closed.
    svc7, db7, m7, c7, _ = await _make_svc("refresh_fail", active_h27)
    try:
        await svc7.resolve_and_register_scanner_contracts(live_mode=False)
        assert ("topstepx", False, "MES") in svc7._authoritative_front_contracts

        async def _fail_resolve(sym: str, live: bool | None = None) -> dict[str, Any]:
            raise RuntimeError("upstream 503")

        monkeypatch.setattr(svc7._rest, "resolve_symbol", _fail_resolve)
        await svc7.resolve_and_register_scanner_contracts(live_mode=False)
        assert ("topstepx", False, "MES") not in svc7._authoritative_front_contracts
        await svc7.stop(write_clean_marker=True)
        assert not m7.exists()
    finally:
        db7.close()
        await c7.aclose()


@pytest.mark.asyncio
async def test_dr003_post_expiry_omitted_tail_cap_and_historical_preservation(
    tmp_path: Path,
) -> None:
    """Contract (DR-003, DR-004, DR-NEW-001): On dirty startup after 2027-01-01Z:
    (1) Untracked TopstepX CON.F.US.MES.Z26 caps omitted_tail at 2027-01-01Z (0 post-terminal
        omitted_tail rows) while still fencing a first-time pre-terminal historical deficit;
    (2) Non-TopstepX provider with contract_id='CON.F.US.MES.Z26' is NOT capped;
    (3) Tracked or journaled Z26 is NOT capped.

    Defect caught: Unbounded post-expiry omitted_tail fence accrual after contract expiry, or
    overly broad capping that hides pre-terminal historical gaps or non-TopstepX streams.
    """
    startup_now = _utc_epoch(2027, 1, 5, 15, 0)
    terminal_utc = _utc_epoch(2027, 1, 1, 0, 0)
    wm_time = _et_ts(2026, 12, 20, 18, 0)  # Dec 20 18:00 ET (pre-terminal deficit in late Dec)

    s = Settings(
        data_dir=tmp_path / "post_expiry" / "data",
        signalr_enabled=False,
    )
    db = SqliteStore(s.data_dir / "metadata.db")
    db.initialize()
    pq = ParquetStore(s.data_dir, sqlite_store=db)

    key_topstep_z26 = StorageDatasetKey("topstepx", False, CID_MES_Z26, "1d")
    key_other_z26 = StorageDatasetKey("other", False, CID_MES_Z26, "1d")
    key_journaled_z26 = StorageDatasetKey("topstepx", True, CID_MES_Z26, "1d")

    try:
        await db.upsert_watermark(key_topstep_z26, wm_time)
        await db.upsert_watermark(key_other_z26, wm_time)
        await db.upsert_watermark(key_journaled_z26, wm_time)

        # Write a close_intent journal entry for key_journaled_z26 (live_mode=True).
        s.data_dir.mkdir(parents=True, exist_ok=True)
        j_ts = _et_ts(2026, 12, 21, 18, 0)
        (s.data_dir / "close_intent_journal.json").write_text(
            json.dumps(
                {
                    "version": 2,
                    "entries": {
                        "k1": {
                            "entry_seq": 1,
                            "kind": "close_intent",
                            "provider": "topstepx",
                            "live_mode": True,
                            "contract_id": CID_MES_Z26,
                            "timeframe": "1d",
                            "root_symbol": "MES",
                            "interval_start": j_ts,
                            "interval_end": j_ts + 86400,
                        }
                    },
                }
            ),
            encoding="utf-8",
        )

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(s, client)
            svc = LiveFeedService(
                s,
                auth,
                object(),
                pq,
                db,
                signalr_hub=cast(Any, _ConnectedStubHub()),
                recovery_timeframes=("1d",),
                scanner_enabled=False,
                clock=lambda: startup_now,
            )
            await svc.run_startup_integrity_barrier(now_utc=startup_now)

        fences_topstep = [
            f
            for f in await db.get_startup_pending_fences(key=key_topstep_z26)
            if f.reason == "omitted_tail"
        ]
        assert len(fences_topstep) == 1
        assert fences_topstep[0].end_ts <= terminal_utc, (
            f"Expected omitted_tail capped at {terminal_utc}, got {fences_topstep[0].end_ts}"
        )
        # DR-NEW-001: pre-terminal historical deficit is still fenced!
        assert fences_topstep[0].start_ts < terminal_utc

        fences_other = [
            f
            for f in await db.get_startup_pending_fences(key=key_other_z26)
            if f.reason == "omitted_tail"
        ]
        assert len(fences_other) == 1
        assert fences_other[0].end_ts > terminal_utc, (
            "Non-TopstepX provider must NOT be capped by TopstepX contract expiry"
        )

        fences_journaled = [
            f
            for f in await db.get_startup_pending_fences(key=key_journaled_z26)
            if f.reason == "omitted_tail"
        ]
        assert len(fences_journaled) >= 1
        assert max(f.end_ts for f in fences_journaled) > terminal_utc, (
            "Journaled TopstepX stream must NOT be capped"
        )
    finally:
        db.close()
