"""Regression tests for atomic batch commits in SqliteStore.commit_paired_repair."""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from app.engine.instruments import StorageDatasetKey
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore


@pytest.mark.asyncio
async def test_commit_paired_repair_extra_spans_is_single_atomic_transaction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: commit_paired_repair with extra_gap_spans/extra_complete_spans commits
    all spans in a single atomic SQLite transaction without per-span record_coverage calls.

    Defect caught: Looping over N+M spans with individual record_coverage() calls runs N+M
    separate SQLite transactions (O(N^2) rewrites and intermediate repair_in_progress
    exposure to concurrent readers).
    """
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata.db", coordinator=coord)
    try:
        key = StorageDatasetKey("topstepx", False, "CON.F.US.MYM.H27", "1m")
        t0 = 1_770_000_000
        span_count = 60  # 30 gap + 30 complete alternating 1m spans
        window_start = t0
        window_end = t0 + span_count * 60

        fence_seq = await sqlite.begin_paired_repair(key, window_start, window_end)
        assert fence_seq > 0

        gap_spans = [(t0 + i * 60, t0 + (i + 1) * 60) for i in range(0, span_count, 2)]
        complete_spans = [(t0 + i * 60, t0 + (i + 1) * 60) for i in range(1, span_count, 2)]

        record_coverage_calls = 0
        orig_record_coverage = sqlite.record_coverage

        async def _spy_record_coverage(*args: Any, **kwargs: Any) -> Any:
            nonlocal record_coverage_calls
            record_coverage_calls += 1
            return await orig_record_coverage(*args, **kwargs)

        monkeypatch.setattr(sqlite, "record_coverage", _spy_record_coverage)

        committed = await sqlite.commit_paired_repair(
            key,
            window_start,
            window_end,
            fence_seq=fence_seq,
            parquet_write=None,
            extra_gap_spans=gap_spans,
            extra_complete_spans=complete_spans,
        )
        assert committed is True
        assert record_coverage_calls == 0, (
            "Expected single atomic batch commit (0 record_coverage calls), "
            f"got {record_coverage_calls}"
        )

        rows = await sqlite.get_coverage_intervals(key)
        assert not any(r.status == "CORRUPTED" for r in rows)
        got_gaps = [(r.start_ts, r.end_ts) for r in rows if r.status == "PROVIDER_GAP"]
        got_completes = [(r.start_ts, r.end_ts) for r in rows if r.status == "COMPLETE"]
        assert got_gaps == gap_spans
        assert got_completes == complete_spans
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_commit_paired_repair_extra_spans_aborts_atomically_on_stale_fence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Stale fence_seq or mid-transaction commit_fence_guard()==False rolls back
    all batch mutations atomically, returning False with pre-existing coverage intact.

    Defect caught: Partial gap/complete span persistence when fence ownership is superseded
    or commit_fence_guard flips false mid-commit.
    """
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata_abort.db", coordinator=coord)
    try:
        key = StorageDatasetKey("topstepx", False, "CON.F.US.MYM.H27", "1m")
        t0 = 1_770_000_000
        span_count = 20
        window_start = t0
        window_end = t0 + span_count * 60

        gap_spans = [(t0 + i * 60, t0 + (i + 1) * 60) for i in range(0, span_count, 2)]
        complete_spans = [(t0 + i * 60, t0 + (i + 1) * 60) for i in range(1, span_count, 2)]

        # Case 1: Mid-transaction commit_fence_guard flip right before conn.commit()
        fence_1 = await sqlite.begin_paired_repair(key, window_start, window_end)
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            fence_log_before_1 = conn.execute(
                "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
            ).fetchall()
        guard_ok = True
        orig_trim = sqlite._trim_non_complete_rows_locked

        def _flip_guard_after_trim(*args: Any, **kwargs: Any) -> None:
            nonlocal guard_ok
            orig_trim(*args, **kwargs)
            guard_ok = False

        monkeypatch.setattr(sqlite, "_trim_non_complete_rows_locked", _flip_guard_after_trim)
        committed_1 = await sqlite.commit_paired_repair(
            key,
            window_start,
            window_end,
            fence_seq=fence_1,
            parquet_write=None,
            extra_gap_spans=gap_spans,
            extra_complete_spans=complete_spans,
            commit_fence_guard=lambda: guard_ok,
        )
        assert committed_1 is False
        rows_after_guard_abort = await sqlite.get_coverage_intervals(key)
        got_guard_rows = [
            (r.start_ts, r.end_ts, r.status, r.repair_reason)
            for r in rows_after_guard_abort
        ]
        assert got_guard_rows == [
            (window_start, window_end, "CORRUPTED", "repair_in_progress")
        ]
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            fence_log_after_1 = conn.execute(
                "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
            ).fetchall()
        assert [tuple(r) for r in fence_log_after_1] == [tuple(r) for r in fence_log_before_1]
        monkeypatch.setattr(sqlite, "_trim_non_complete_rows_locked", orig_trim)

        # Case 2: Superseded by higher overlapping fence_seq -> returns False, newer intact
        fence_newer = await sqlite.begin_paired_repair(key, window_start, window_end)
        assert fence_newer > fence_1
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            fence_log_before_2 = conn.execute(
                "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
            ).fetchall()
        committed_stale = await sqlite.commit_paired_repair(
            key,
            window_start,
            window_end,
            fence_seq=fence_1,
            parquet_write=None,
            extra_gap_spans=gap_spans,
            extra_complete_spans=complete_spans,
        )
        assert committed_stale is False
        rows_after_stale = await sqlite.get_coverage_intervals(key)
        assert [(r.start_ts, r.end_ts, r.status, r.repair_reason) for r in rows_after_stale] == [
            (window_start, window_end, "CORRUPTED", "repair_in_progress")
        ]
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            fence_log_after_2 = conn.execute(
                "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
            ).fetchall()
        assert [tuple(r) for r in fence_log_after_2] == [tuple(r) for r in fence_log_before_2]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_commit_paired_repair_extra_spans_aborts_on_out_of_window_higher_fence(
    tmp_path: Path,
) -> None:
    """Contract: Extra gap/complete spans extending outside [start_ts, end_ts) must still
    respect fence ownership and abort atomically if any span overlaps a higher fence_seq.

    Defect caught: Guarding only [start_ts, end_ts) allowed a stale fence_seq on [0, 60)
    with extra_gap_spans=[(60, 120)] to overwrite COMPLETE [60, 120) owned by fence_seq=2.
    """
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata_oob_fence.db", coordinator=coord)
    try:
        key = StorageDatasetKey("topstepx", False, "CON.F.US.MYM.H27", "1m")
        t0 = 1_770_000_000
        fence_1 = await sqlite.begin_paired_repair(key, t0, t0 + 60)
        fence_2 = await sqlite.begin_paired_repair(key, t0 + 60, t0 + 120)
        assert fence_2 > fence_1
        assert (
            await sqlite.commit_paired_repair(
                key,
                t0 + 60,
                t0 + 120,
                fence_seq=fence_2,
                parquet_write=None,
                extra_complete_spans=[(t0 + 60, t0 + 120)],
            )
            is True
        )

        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            fence_log_before = [
                tuple(r)
                for r in conn.execute(
                    "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
                ).fetchall()
            ]
        cov_before = [
            (r.start_ts, r.end_ts, r.status, r.repair_reason)
            for r in await sqlite.get_coverage_intervals(key)
        ]

        committed = await sqlite.commit_paired_repair(
            key,
            t0,
            t0 + 60,
            fence_seq=fence_1,
            parquet_write=None,
            extra_gap_spans=[(t0 + 60, t0 + 120)],
        )
        assert committed is False

        cov_after = [
            (r.start_ts, r.end_ts, r.status, r.repair_reason)
            for r in await sqlite.get_coverage_intervals(key)
        ]
        assert cov_after == cov_before
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            fence_log_after = [
                tuple(r)
                for r in conn.execute(
                    "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
                ).fetchall()
            ]
        assert fence_log_after == fence_log_before
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_commit_paired_repair_extra_spans_rolls_back_and_returns_false_on_sqlite_error(
    tmp_path: Path,
) -> None:
    """Contract: Any sqlite3.Error inside _commit_paired_repair_spans_sync rolls back both
    coverage_intervals and coverage_fence_log and returns False instead of raising.

    Defect caught: Uncaught sqlite3.Error escaping commit_paired_repair instead of
    rolling back and returning False cleanly.
    """
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata_sqlite_err.db", coordinator=coord)
    try:
        key = StorageDatasetKey("topstepx", False, "CON.F.US.MYM.H27", "1m")
        t0 = 1_770_000_000
        window_start = t0
        window_end = t0 + 240
        fence_seq = await sqlite.begin_paired_repair(key, window_start, window_end)

        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            conn.execute(
                """
                CREATE TRIGGER abort_fence_log_insert
                BEFORE INSERT ON coverage_fence_log
                BEGIN
                    SELECT RAISE(ABORT, 'injected fence log abort');
                END;
                """
            )
            conn.commit()
            fence_log_before = [
                tuple(r)
                for r in conn.execute(
                    "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
                ).fetchall()
            ]
        cov_before = [
            (r.start_ts, r.end_ts, r.status, r.repair_reason)
            for r in await sqlite.get_coverage_intervals(key)
        ]

        committed = await sqlite.commit_paired_repair(
            key,
            window_start,
            window_end,
            fence_seq=fence_seq,
            parquet_write=None,
            extra_gap_spans=[(t0, t0 + 120)],
            extra_complete_spans=[(t0 + 120, t0 + 240)],
        )
        assert committed is False

        cov_after = [
            (r.start_ts, r.end_ts, r.status, r.repair_reason)
            for r in await sqlite.get_coverage_intervals(key)
        ]
        assert cov_after == cov_before
        with sqlite._lock:
            conn = sqlite._ensure_conn_locked()
            fence_log_after = [
                tuple(r)
                for r in conn.execute(
                    "SELECT start_ts, end_ts, fence_seq, status FROM coverage_fence_log ORDER BY id"
                ).fetchall()
            ]
        assert fence_log_after == fence_log_before
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_commit_paired_repair_600_spans_fast_and_reader_atomic(
    tmp_path: Path,
) -> None:
    """Contract: Committing 600 alternating gap/complete spans completes under 1s and
    concurrent SQLite readers never observe partial repair_in_progress states.

    Defect caught: O(N^2) multi-transaction loop exposing intermediate CORRUPTED rows.
    """
    db_path = tmp_path / "metadata_600.db"
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(db_path, coordinator=coord)
    try:
        key = StorageDatasetKey("topstepx", False, "CON.F.US.MYM.H27", "1m")
        t0 = 1_770_000_000
        span_count = 600
        window_start = t0
        window_end = t0 + span_count * 60

        fence_seq = await sqlite.begin_paired_repair(key, window_start, window_end)
        gap_spans = [(t0 + i * 60, t0 + (i + 1) * 60) for i in range(0, span_count, 2)]
        complete_spans = [(t0 + i * 60, t0 + (i + 1) * 60) for i in range(1, span_count, 2)]

        stop_reader = threading.Event()
        reader_sampled = threading.Event()
        reader_samples = 0
        observed_partial_states: list[tuple[int, int, int]] = []

        def _reader_loop() -> None:
            nonlocal reader_samples
            rconn = sqlite3.connect(str(db_path), timeout=5.0)
            try:
                while not stop_reader.is_set():
                    rows = rconn.execute(
                        """
                        SELECT status
                        FROM coverage_intervals
                        WHERE provider = ? AND live_mode = ? AND contract_id = ? AND timeframe = ?
                        """,
                        ("topstepx", 0, "CON.F.US.MYM.H27", "1m"),
                    ).fetchall()
                    reader_samples += 1
                    reader_sampled.set()
                    corrupted = sum(1 for (s,) in rows if s == "CORRUPTED")
                    pgap = sum(1 for (s,) in rows if s == "PROVIDER_GAP")
                    comp = sum(1 for (s,) in rows if s == "COMPLETE")
                    # Valid snapshots: pure pre-commit (1, 0, 0) or pure post-commit (0, 300, 300)
                    if (corrupted, pgap, comp) not in {(1, 0, 0), (0, 300, 300)}:
                        observed_partial_states.append((corrupted, pgap, comp))
            finally:
                rconn.close()

        reader = threading.Thread(target=_reader_loop, daemon=True)
        reader.start()
        try:
            assert reader_sampled.wait(timeout=1.0)
            t_start = time.monotonic()
            committed = await sqlite.commit_paired_repair(
                key,
                window_start,
                window_end,
                fence_seq=fence_seq,
                parquet_write=None,
                extra_gap_spans=gap_spans,
                extra_complete_spans=complete_spans,
            )
            elapsed = time.monotonic() - t_start
        finally:
            stop_reader.set()
            reader.join(timeout=2.0)

        assert reader_samples >= 1
        assert committed is True
        assert elapsed < 1.0, f"Batch commit of 600 spans took {elapsed:.3f}s (expected < 1.0s)"
        assert observed_partial_states == [], (
            f"Concurrent reader observed non-atomic intermediate states: {observed_partial_states}"
        )
        rows = await sqlite.get_coverage_intervals(key)
        assert len([r for r in rows if r.status == "PROVIDER_GAP"]) == 300
        assert len([r for r in rows if r.status == "COMPLETE"]) == 300
        assert not any(r.status == "CORRUPTED" for r in rows)
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_commit_paired_repair_extra_complete_coalesces_with_adjacent_higher_fence(
    tmp_path: Path,
) -> None:
    """Contract: Committing extra_complete_spans adjacent to an existing COMPLETE interval
    owned by a higher fence_seq succeeds and coalesces both spans into one COMPLETE row.

    Defect caught: Post-mutation fence re-check saw coalesced COMPLETE [60, 180) carrying
    max(1, 2)=2 > fence_seq=1 and erroneously rolled back a valid adjacent repair.
    """
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata_adjacent_coalesce.db", coordinator=coord)
    try:
        key = StorageDatasetKey("topstepx", False, "CON.F.US.MYM.H27", "1m")
        t0 = 1_770_000_000
        fence_1 = await sqlite.begin_paired_repair(key, t0 + 60, t0 + 120)
        fence_2 = await sqlite.begin_paired_repair(key, t0 + 120, t0 + 180)
        assert fence_2 > fence_1

        assert (
            await sqlite.commit_paired_repair(
                key,
                t0 + 120,
                t0 + 180,
                fence_seq=fence_2,
                parquet_write=None,
                extra_complete_spans=[(t0 + 120, t0 + 180)],
            )
            is True
        )

        committed_1 = await sqlite.commit_paired_repair(
            key,
            t0 + 60,
            t0 + 120,
            fence_seq=fence_1,
            parquet_write=None,
            extra_complete_spans=[(t0 + 60, t0 + 120)],
        )
        assert committed_1 is True

        rows = await sqlite.get_coverage_intervals(key)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
            (t0 + 60, t0 + 180, "COMPLETE")
        ]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_commit_paired_repair_post_parquet_hook_superseding_fence_aborts(
    tmp_path: Path,
) -> None:
    """Contract: A higher-fence commit occurring during post_parquet_hook (after preflight
    and before BEGIN IMMEDIATE) must abort _commit_paired_repair_spans_sync cleanly.

    Defect caught: Passing check_fence=False on the pre-mutation guard inside BEGIN IMMEDIATE
    allowed a repair superseded during post_parquet_hook to overwrite newer-fence coverage.
    """
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "metadata_post_parquet_race.db", coordinator=coord)
    try:
        key = StorageDatasetKey("topstepx", False, "CON.F.US.MYM.H27", "1m")
        t0 = 1_770_000_000
        fence_1 = await sqlite.begin_paired_repair(key, t0, t0 + 120)

        def _supersede_during_hook() -> None:
            fence_2 = sqlite._begin_paired_repair_sync(key, t0 + 60, t0 + 120)
            assert fence_2 is not None and fence_2 > fence_1
            sqlite._record_coverage_sync(
                key,
                t0 + 60,
                t0 + 120,
                status="COMPLETE",
                heal_existing=True,
                fence_seq=fence_2,
                repair_reason="paired_repair_complete",
                repair_fence_seq=fence_2,
            )

        committed = await sqlite.commit_paired_repair(
            key,
            t0,
            t0 + 120,
            fence_seq=fence_1,
            parquet_write=None,
            post_parquet_hook=_supersede_during_hook,
            extra_gap_spans=[(t0, t0 + 120)],
        )
        assert committed is False

        rows = await sqlite.get_coverage_intervals(key)
        assert [(r.start_ts, r.end_ts, r.status) for r in rows] == [
            (t0, t0 + 60, "CORRUPTED"),
            (t0 + 60, t0 + 120, "COMPLETE"),
        ]
    finally:
        sqlite.close()

