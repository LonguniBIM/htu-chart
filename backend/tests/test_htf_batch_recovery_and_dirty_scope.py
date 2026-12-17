"""Regression and V2 benchmark tests for DR-005 HTF batching and DR-007 dirty-startup scoping."""

from __future__ import annotations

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
    disjoint = [(s1, e1), (s3, e3)]

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_5m = StorageDatasetKey("topstepx", False, CID_MYM_H27, "5m")

    try:
        # Seed unrelated COMPLETE middle span [m_s, m_e) + bar in Parquet.
        mid_bar = OHLCVBar(m_s, 44100.0, 44110.0, 44095.0, 44105.0, 50.0, is_closed=True)
        await parquet.upsert_bars(key_5m, [mid_bar], root_symbol="MYM", now_utc=m_e)
        await sqlite.record_coverage(key_5m, m_s, m_e, status="COMPLETE")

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
            (m_s, m_e, "COMPLETE")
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

        # 3) Atomic disjoint begin_paired_repair_spans fences ONLY [s1, e1) and [s3, e3).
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
            ]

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

        # 5) Clean disjoint commit succeeds for un-superseded disjoint spans & keeps middle intact.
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

        final_cov = await sqlite.get_coverage_intervals(key_5m)
        assert [(c.start_ts, c.end_ts, c.status) for c in final_cov] == [
            (s1, e3 + 300, "COMPLETE")
        ]
        final_bars = await parquet.read_bars(key_5m)
        assert [b.time for b in final_bars] == [s1, m_s, s3 + 300]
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

        # Simulate crash right after batched Parquet upsert before commit_paired_repair finishes.
        bars_5m_clean = [
            OHLCVBar(
                b_s,
                44000.0,
                44005.0,
                43998.0,
                44003.0,
                60.0,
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
                        key_5m, bars_5m_clean, root_symbol="MYM", now_utc=buckets[-1] + 1800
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
            (mid_gap_span[0], mid_gap_span[1], "PROVIDER_GAP", True),
            (disjoint_5m[1][0], disjoint_5m[1][1], "COMPLETE", False),
        ]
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
        tx_counts = {"sqlite_tx": 0, "parquet_rewrites": 0}

        for method_name in (
            "_record_coverage_sync_body",
            "_record_provider_gaps_batch_sync",
            "_begin_paired_repair_sync",
            "_begin_paired_repair_spans_sync",
            "_commit_paired_repair_spans_sync",
            "_upsert_watermark_sync",
            "_remove_startup_pending_fence_intervals_sync",
        ):
            orig_fn = getattr(db_bat, method_name, None)
            if orig_fn is None:
                continue

            def _make_tx_spy(fn: Any) -> Any:
                def _wrapped(*args: Any, **kwargs: Any) -> Any:
                    tx_counts["sqlite_tx"] += 1
                    return fn(*args, **kwargs)

                return _wrapped

            monkeypatch.setattr(db_bat, method_name, _make_tx_spy(orig_fn))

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
            observed_sqlite_tx = tx_counts["sqlite_tx"]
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

            # Semantic equivalence oracle (coalesce adjacent PROVIDER_GAP spans for set parity).
            def _normalize_intervals(
                rows: list[tuple[int, int, str, int, bool, bool]],
            ) -> list[tuple[int, int, str, int, bool, bool]]:
                out: list[tuple[int, int, str, int, bool, bool]] = []
                for s_ts, e_ts, st, q_c, tr, pg in sorted(rows):
                    if out and out[-1][2:] == (st, q_c, tr, pg) and out[-1][1] == s_ts:
                        prev = out[-1]
                        out[-1] = (prev[0], e_ts, st, q_c, tr, pg)
                    else:
                        out.append((s_ts, e_ts, st, q_c, tr, pg))
                return out

            assert _normalize_intervals(batch_intervals) == _normalize_intervals(serial_intervals)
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

            # 1) Active .H27 (live_mode=False) must NOT have _dirty_startup_active poisoned by .Z26.
            await svc.set_active_contracts([CID_MES_H27], live_mode=False)
            dirty = await svc.run_startup_integrity_barrier(now_utc=eff_now)
            assert dirty is False
            assert svc._dirty_startup_active is False
            assert await svc._refresh_dirty_startup_active() is False
            assert await sqlite.get_startup_pending_fences(key=key_h27_sim) == []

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
            assert len(await sqlite.get_startup_pending_fences(key=key_z26_sim)) >= 1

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
