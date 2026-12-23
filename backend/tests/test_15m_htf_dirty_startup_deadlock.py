"""Regression tests for TP-20261223-01: 15m-derived HTF dirty-startup deadlock (Candidate R7)."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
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
from app.engine.session_calendar import bucket_bounds
from app.services.live_feed_service import ContractFeedRuntime, LiveFeedService
from app.storage.parquet_store import ParquetStore, UpsertResult
from app.storage.publication import PairedRepairAbortedError, _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService

_NY_TZ = ZoneInfo("America/New_York")
CID_6A = "CON.F.US.DA6.H27"
_RECOVERY_TFS = ("1m", "5m", "15m", "45m", "1h", "135m", "4h", "405m")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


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


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-r7-test"})
    )


class _CountingRestStub:
    """REST stub that records every call and returns 1m bars except omitted minutes."""

    def __init__(self, *, omit_minutes: set[int] | None = None) -> None:
        self.calls: list[tuple[str, str, int, int]] = []
        self.omit_minutes = set(omit_minutes or ())

    def redaction_scope(self) -> Any:
        return contextlib.nullcontext()

    async def retrieve_bars_paginated(self, **kw: Any) -> Any:
        cid = str(kw.get("contract_id", ""))
        tf = str(kw.get("timeframe", ""))
        s_ts = int(kw.get("start_ts", 0))
        e_ts = int(kw.get("end_ts", 0))
        self.calls.append((cid, tf, s_ts, e_ts))
        if tf != "1m":
            return type("R", (), {"raw_bars": [], "truncated": False, "provider_gap": False})()
        bars = [
            {
                "t": datetime.fromtimestamp(ts, tz=_NY_TZ).isoformat(),
                "o": 0.6500,
                "h": 0.6510,
                "l": 0.6495,
                "c": 0.6504,
                "v": 2.0,
            }
            for ts in range(s_ts - (s_ts % 60), e_ts, 60)
            if ts not in self.omit_minutes
        ]
        return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()


def _make_15m_bars(start_ts: int, end_ts: int) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    idx = 0
    ts = start_ts
    while ts < end_ts:
        o = 0.6500 + idx * 0.0001
        bars.append(
            OHLCVBar(
                time=ts,
                open=o,
                high=o + 0.0010,
                low=o - 0.0005,
                close=o + 0.0004,
                volume=10.0 + idx,
                is_closed=True,
            )
        )
        ts += 900
        idx += 1
    return bars


def _expected_ohlcv(bars: list[OHLCVBar]) -> tuple[float, float, float, float, float]:
    return (
        bars[0].open,
        max(b.high for b in bars),
        min(b.low for b in bars),
        bars[-1].close,
        sum(b.volume for b in bars),
    )


async def _make_service(
    tmp_path: Path,
    client: httpx.AsyncClient,
    *,
    contracts: list[str],
    now_utc: int,
    recovery_tfs: tuple[str, ...] = _RECOVERY_TFS,
    scanner_enabled: bool = False,
    rest: _CountingRestStub | None = None,
    on_bar_signal: Any = None,
    coord: _StoragePublicationCoordinator | None = None,
    sqlite: SqliteStore | None = None,
    parquet: ParquetStore | None = None,
) -> tuple[LiveFeedService, SqliteStore, ParquetStore, _StoragePublicationCoordinator]:
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    eff_coord = coord or _StoragePublicationCoordinator()
    eff_sqlite = sqlite or SqliteStore(tmp_path / "meta.db", coordinator=eff_coord)
    if sqlite is None:
        eff_sqlite.initialize()
    eff_parquet = parquet or ParquetStore(
        settings.data_dir, sqlite_store=eff_sqlite, coordinator=eff_coord
    )
    auth = TopstepAuthService(settings, client)
    await auth.login("alice", "key-r7-suite")
    hub = _ConnectedStubHub(contracts)
    svc = LiveFeedService(
        settings,
        auth,
        rest or _CountingRestStub(),
        eff_parquet,
        eff_sqlite,
        aggregator=BarAggregator(timeframes=recovery_tfs),
        signalr_hub=cast(Any, hub),
        coordinator=eff_coord,
        recovery_timeframes=recovery_tfs,
        scanner_symbols=("6A",),
        scanner_enabled=scanner_enabled,
        on_bar_signal=on_bar_signal,
        clock=lambda: now_utc,
    )
    await svc.set_active_contracts(contracts, live_mode=False)
    return svc, eff_sqlite, eff_parquet, eff_coord


@pytest.mark.asyncio
@pytest.mark.parametrize("scanner_enabled", [True, False])
@pytest.mark.parametrize("mode", ["scoped", "global"])
async def test_6a_deadlock_repro_scanner_on_and_off(
    tmp_path: Path,
    scanner_enabled: bool,
    mode: str,
) -> None:
    """Contract: 6A dirty startup with ancient 1m PROVIDER_GAP, COMPLETE 15m, and durable
    135m/405m close_intent journal + startup_pending_fences resolves cache-only (zero HTF/15m
    REST, zero live alerts), persists exact resampled 135m/405m OHLCV + COMPLETE coverage,
    retires journal before fences, advances watermarks, and releases 6A to LIVE.

    Defect caught: Dirty-startup deadlock left 6A permanently DEGRADED because
    _bootstrap_scanner_15m_history skipped fence retirement whenever journal entries existed
    and no scanner-independent 15m-derived HTF barrier recovery existed.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_gap_s = t_1800 + 10 * 60
    t_gap_e = t_1800 + 13 * 60
    t_135_e = t_1800 + 135 * 60
    t_405_e = t_1800 + 405 * 60
    t_now = t_405_e + 10

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    key_1m = StorageDatasetKey("topstepx", False, CID_6A, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135m = StorageDatasetKey("topstepx", False, CID_6A, "135m")
    key_405m = StorageDatasetKey("topstepx", False, CID_6A, "405m")

    try:
        bars_1m = [
            OHLCVBar(ts, 0.6500, 0.6510, 0.6495, 0.6504, 2.0, is_closed=True)
            for ts in range(t_1800, t_405_e, 60)
            if not (t_gap_s <= ts < t_gap_e)
        ]
        await parquet.upsert_bars(key_1m, bars_1m, root_symbol="6A", now_utc=t_now)
        await sqlite.record_coverage(key_1m, t_1800, t_gap_s, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, t_gap_s, t_gap_e, status="PROVIDER_GAP", provider_gap=True, truncated=False
        )
        await sqlite.record_coverage(key_1m, t_gap_e, t_405_e, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_405_e - 60)

        bars_15m = _make_15m_bars(t_1800, t_405_e)
        assert len(bars_15m) == 27
        await parquet.upsert_bars(key_15m, bars_15m, root_symbol="6A", now_utc=t_now)
        await sqlite.record_coverage(key_15m, t_1800, t_405_e, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, t_405_e - 900)

        for clean_tf in ("5m", "45m", "1h", "4h"):
            k_clean = StorageDatasetKey("topstepx", False, CID_6A, clean_tf)
            await sqlite.record_coverage(k_clean, t_1800, t_405_e, status="COMPLETE")

        await sqlite.add_startup_pending_fences(
            key_135m,
            [(t_1800, t_135_e, "journal_close_intent"), (t_1800, t_135_e, "partial_parquet")],
        )
        await sqlite.add_startup_pending_fences(
            key_405m,
            [(t_1800, t_405_e, "journal_close_intent"), (t_1800, t_405_e, "partial_parquet")],
        )

        rest = _CountingRestStub(omit_minutes={t_gap_s, t_gap_s + 60, t_gap_s + 120})
        emitted_alerts: list[tuple[Any, str | None]] = []

        async def _on_signal(evt: Any, tag: str | None) -> None:
            emitted_alerts.append((evt, tag))

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, _, _, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_6A],
                now_utc=t_now,
                scanner_enabled=scanner_enabled,
                rest=rest,
                on_bar_signal=_on_signal,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            c_gen = svc._contracts[CID_6A].generation
            await svc._journal_merge_batch_entries(
                [
                    (key_135m, t_1800, t_135_e, "6A", svc._generation, c_gen),
                    (key_405m, t_1800, t_405_e, "6A", svc._generation, c_gen),
                ],
                kind="close_intent",
            )
            await svc.run_startup_integrity_barrier(now_utc=t_now)

            if mode == "scoped":
                await svc.trigger_contract_recovery(CID_6A, now_utc=t_now)
            else:
                await svc._run_recovery(now_utc=t_now)

            htf_tfs = ("15m", "45m", "1h", "135m", "4h", "405m")
            htf_rest_calls = [c for c in rest.calls if c[1] in htf_tfs]
            assert htf_rest_calls == [], f"Expected 0 HTF/15m REST calls, got {htf_rest_calls}"
            assert not any(tag in (None, "LIVE") for _, tag in emitted_alerts)

            assert svc._journal_entries_for_stream(key_135m) == []
            assert svc._journal_entries_for_stream(key_405m) == []
            assert await sqlite.get_startup_pending_fences(key=key_135m) == []
            assert await sqlite.get_startup_pending_fences(key=key_405m) == []

            # Verify resampled OHLCV matches exact 15m Parquet source bars on disk.
            live_15m = await parquet.read_bars(key_15m, start_ts=t_1800, end_ts=t_405_e - 1)
            exp_135 = _expected_ohlcv([b for b in live_15m if t_1800 <= b.time < t_135_e])
            exp_405 = _expected_ohlcv(live_15m)
            got_135 = await parquet.read_bars(key_135m, start_ts=t_1800, end_ts=t_135_e - 1)
            got_405 = await parquet.read_bars(key_405m, start_ts=t_1800, end_ts=t_405_e - 1)
            assert len(got_135) == 1
            assert len(got_405) == 1
            assert (
                got_135[0].open,
                got_135[0].high,
                got_135[0].low,
                got_135[0].close,
                got_135[0].volume,
            ) == pytest.approx(exp_135)
            assert (
                got_405[0].open,
                got_405[0].high,
                got_405[0].low,
                got_405[0].close,
                got_405[0].volume,
            ) == pytest.approx(exp_405)

            assert await sqlite.is_interval_complete(key_135m, t_1800, t_135_e) is True
            assert await sqlite.is_interval_complete(key_405m, t_1800, t_405_e) is True
            wm_135 = await sqlite.get_watermark(key_135m)
            wm_405 = await sqlite.get_watermark(key_405m)
            assert wm_135 is not None and wm_135.last_closed_bar_time >= (
                bucket_bounds(t_1800, "135m", root_symbol="6A")[0]
            )
            assert wm_405 is not None and wm_405.last_closed_bar_time == (
                bucket_bounds(t_1800, "405m", root_symbol="6A")[0]
            )
            assert svc._contracts[CID_6A].state == "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_r7_g1_w11_and_e7_03_exact_removal_span_binding(tmp_path: Path) -> None:
    """Contract (R7-G1 / W11 & E7-03): Step 2 fence subtraction must bind receipt
    authorization directly to the exact normalized valid_spans subtracted inside SQLite;
    pre-existing SQLite COMPLETE metadata on an uncertified bucket can never substitute for
    a TargetRepairReceipt, and mismatched guard vs SQLite spans must abort.

    Defect caught: Partial receipt coverage or spoofed guard spans could clear an
    uncertified subrange from startup_pending_fences when SQLite already showed COMPLETE.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    b1 = (t_1800, t_1800 + 8100)
    b2 = (t_1800 + 8100, t_1800 + 16200)
    t_now = b2[1] + 60
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            bars_15m = _make_15m_bars(b1[0], b2[1])
            await parquet.upsert_bars(key_15m, bars_15m, root_symbol="6A", now_utc=t_now)
            await sqlite.record_coverage(key_15m, b1[0], b2[1], status="COMPLETE")
            # W11 trap: pre-existing SQLite COMPLETE on b2 with NO Parquet bar on b2!
            await sqlite.record_coverage(key_135, b2[0], b2[1], status="COMPLETE")
            await sqlite.add_startup_pending_fences(key_135, [(b1[0], b2[1], "partial_parquet")])
            fid = (await sqlite.get_startup_pending_fences(key=key_135))[0].id

            c_state = svc._contracts[CID_6A]
            tb1 = OHLCVBar(b1[0], 0.65, 0.66, 0.64, 0.655, 100.0, is_closed=True)
            rc_b1 = await svc._run_certified_derived_15m_unit(
                c_state=c_state,
                key_15m=key_15m,
                key_tf=key_135,
                unit_buckets=[b1],
                target_bars=[tb1],
                applicable_journal_seqs=(),
                applicable_fence_ids=(fid,),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rc_b1 is not None

            # Aggregate snapshot matches rc_b1 over [b1, b2] (exact W11 trap!).
            agg_snap = await sqlite.capture_coverage_snapshot(key_135, b1[0], b2[1])
            assert agg_snap == rc_b1.coverage_snapshot

            # 1) W11: Subtracting [b1, b2] with receipt covering ONLY [b1] MUST reject.
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.remove_startup_pending_fence_intervals(
                    key_135,
                    [b1, b2],
                    allowed_fence_ids={fid},
                    forbid_corrupted_overlap=True,
                    require_target_complete_spans=[b1, b2],
                    require_target_coverage_snapshot=(
                        b1[0],
                        b2[1],
                        rc_b1.coverage_snapshot[0],
                        rc_b1.coverage_snapshot[1],
                    ),
                    commit_guard_cm=svc._make_finite_fence_commit_guard_cm(
                        key=key_135, receipts=[rc_b1], allowed_fence_ids={fid}
                    ),
                )
            assert [
                (f.start_ts, f.end_ts)
                for f in await sqlite.get_startup_pending_fences(key=key_135)
            ] == [(b1[0], b2[1])]

            # 2) E7-03: Mismatched guard expected_subtracted_spans vs SQLite valid_spans rejects.
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.remove_startup_pending_fence_intervals(
                    key_135,
                    [b1, b2],
                    allowed_fence_ids={fid},
                    forbid_corrupted_overlap=True,
                    commit_guard_cm=svc._make_finite_fence_commit_guard_cm(
                        key=key_135,
                        receipts=[rc_b1],
                        allowed_fence_ids={fid},
                        expected_subtracted_spans=[b1],
                    ),
                )
            assert [
                (f.start_ts, f.end_ts)
                for f in await sqlite.get_startup_pending_fences(key=key_135)
            ] == [(b1[0], b2[1])]

            # 3) Exact [b1] subtraction succeeds and leaves exact [b2] remainder.
            await sqlite.remove_startup_pending_fence_intervals(
                key_135,
                [b1],
                allowed_fence_ids={fid},
                forbid_corrupted_overlap=True,
                require_target_complete_spans=[b1],
                require_target_coverage_snapshot=(
                    b1[0],
                    b1[1],
                    rc_b1.coverage_snapshot[0],
                    rc_b1.coverage_snapshot[1],
                ),
                commit_guard_cm=svc._make_finite_fence_commit_guard_cm(
                    key=key_135, receipts=[rc_b1], allowed_fence_ids={fid}
                ),
            )
            rem = await sqlite.get_startup_pending_fences(key=key_135)
            assert [(f.start_ts, f.end_ts) for f in rem] == [b2]
            assert b2[0] not in [b.time for b in await parquet.read_bars(key_135)]

            # 4) Certify b2 with fresh receipt bound to remainder fid -> retires cleanly.
            fid_rem = rem[0].id
            tb2 = OHLCVBar(b2[0], 0.655, 0.665, 0.65, 0.66, 120.0, is_closed=True)
            rc_b2 = await svc._run_certified_derived_15m_unit(
                c_state=c_state,
                key_15m=key_15m,
                key_tf=key_135,
                unit_buckets=[b2],
                target_bars=[tb2],
                applicable_journal_seqs=(),
                applicable_fence_ids=(fid_rem,),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rc_b2 is not None
            await sqlite.remove_startup_pending_fence_intervals(
                key_135,
                [b2],
                allowed_fence_ids={fid_rem},
                forbid_corrupted_overlap=True,
                require_target_complete_spans=[b2],
                require_target_coverage_snapshot=(
                    b2[0],
                    b2[1],
                    rc_b2.coverage_snapshot[0],
                    rc_b2.coverage_snapshot[1],
                ),
                commit_guard_cm=svc._make_finite_fence_commit_guard_cm(
                    key=key_135, receipts=[rc_b2], allowed_fence_ids={fid_rem}
                ),
            )
            assert await sqlite.get_startup_pending_fences(key=key_135) == []
            got_times = [b.time for b in await parquet.read_bars(key_135)]
            assert b1[0] in got_times and b2[0] in got_times
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_r7_g2_e7_04_worklist_hard_defer_and_attempt_lifetime(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (R7-G2 / E7-04): Before any Parquet or SQLite repair write, classify all
    direct journal intents by full dataset key and CME bucket boundaries; hard-defer >8-bucket
    and horizon-crossing intents AND exclude every overlapping SQLite subrange from the
    fence-only worklist. Eligible 8-bucket intents complete in 1 pass, retries re-prove the
    full unit, and fence-only/independent intents converge in 8 + 2 bounded passes.

    Defect caught: Mirrored SQLite fences overlapping a hard-deferred oversized direct journal
    intent could be mistakenly repaired as fence-only work.
    """
    # Use a continuous Monday-Tuesday Globex stretch avoiding weekend closures:
    t_start = _et_ts(2026, 11, 9, 18, 0, 0)
    # Collect 10 open CME 135m buckets cleanly (skipping 17:00-18:00 daily break).
    buckets: list[tuple[int, int]] = []
    cur = t_start
    while len(buckets) < 10:
        b_s, b_e = bucket_bounds(cur, "135m", root_symbol="6A")
        if b_e > b_s and (b_e - b_s) == 8100:
            buckets.append((b_s, b_e))
        cur = b_e
        # Skip daily maintenance break if landing on 17:00 ET
        dt_ny = datetime.fromtimestamp(cur, tz=_NY_TZ)
        if dt_ny.hour == 17:
            cur += 3600
    assert len(buckets) == 10
    closed_end = buckets[-1][1]
    t_now = closed_end + 60
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            all_15m: list[OHLCVBar] = []
            for bs, be in buckets:
                all_15m.extend(_make_15m_bars(bs, be))
                await sqlite.record_coverage(key_15m, bs, be, status="COMPLETE")
            await parquet.upsert_bars(key_15m, all_15m, root_symbol="6A", now_utc=t_now)

            c_state = svc._contracts[CID_6A]
            read_calls = 0
            write_calls = 0
            orig_read = parquet.read_bars
            orig_upsert = parquet.upsert_bars

            async def _spy_read(k: Any, *a: Any, **kw: Any) -> Any:
                nonlocal read_calls
                read_calls += 1
                return await orig_read(k, *a, **kw)

            async def _spy_upsert(k: Any, *a: Any, **kw: Any) -> Any:
                nonlocal write_calls
                write_calls += 1
                return await orig_upsert(k, *a, **kw)

            monkeypatch.setattr(parquet, "read_bars", _spy_read)
            monkeypatch.setattr(parquet, "upsert_bars", _spy_upsert)

            # 1) E7-04: 10-bucket direct close_intent + mirrored SQLite partial_parquet fence!
            await svc._journal_merge_batch_entries(
                [(key_135, buckets[0][0], buckets[-1][1], "6A", svc._generation, 0)],
                kind="close_intent",
            )
            await sqlite.add_startup_pending_fences(
                key_135,
                [(buckets[0][0], buckets[-1][1], "partial_parquet")],
            )
            res_big = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_big.deferred_intents == 1
            assert res_big.has_remaining_barriers is True
            assert res_big.healed_buckets == 0
            assert read_calls == 0
            assert write_calls == 0
            assert len(svc._journal_entries_for_stream(key_135)) == 1
            assert len(await sqlite.get_startup_pending_fences(key=key_135)) == 1

            # 2) Horizon-crossing direct intent: hard-deferred with 0 reads & 0 writes.
            await svc._journal_retire_entries(list(svc._journal_entries.keys()))
            await sqlite.clear_startup_pending_fences(key=key_135)
            await svc._journal_merge_batch_entries(
                [(key_135, buckets[-1][0], buckets[-1][1] + 8100, "6A", svc._generation, 0)],
                kind="close_intent",
            )
            await sqlite.add_startup_pending_fences(
                key_135, [(buckets[-1][0], buckets[-1][1] + 8100, "partial_parquet")]
            )
            res_hc = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_hc.deferred_intents == 1
            assert write_calls == 0

            # 3) Eligible 8-bucket direct intent completes in 1 pass; retry re-proves full unit.
            await svc._journal_retire_entries(list(svc._journal_entries.keys()))
            await sqlite.clear_startup_pending_fences(key=key_135)
            await svc._journal_merge_batch_entries(
                [(key_135, buckets[0][0], buckets[7][1], "6A", svc._generation, 0)],
                kind="close_intent",
            )
            # Fail once at retire step -> next pass must re-prove full 8-bucket unit from scratch!
            orig_retire = svc._retire_finite_journal_with_receipts_sync
            fail_once = True

            def _fail_first_retire(**kw: Any) -> bool:
                nonlocal fail_once
                if fail_once:
                    fail_once = False
                    return False
                return orig_retire(**kw)

            monkeypatch.setattr(
                svc, "_retire_finite_journal_with_receipts_sync", _fail_first_retire
            )
            res_fail = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_fail.has_remaining_barriers is True
            assert len(svc._journal_entries_for_stream(key_135)) == 1
            writes_before_retry = write_calls
            c_state.derived_15m_barrier_cooldowns.clear()
            res_ok8 = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_ok8.healed_buckets == 8
            assert res_ok8.has_remaining_barriers is False
            assert write_calls > writes_before_retry
            assert svc._journal_entries_for_stream(key_135) == []

            # 4) 10-bucket fence-only marker converges in 2 ascending passes (8 + 2).
            c_state.derived_15m_barrier_cursor = 0
            await sqlite.add_startup_pending_fences(
                key_135, [(buckets[0][0], buckets[-1][1], "partial_parquet")]
            )
            res_f1 = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_f1.healed_buckets == 8
            rem_f1 = await sqlite.get_startup_pending_fences(key=key_135)
            assert [(f.start_ts, f.end_ts) for f in rem_f1] == [(buckets[8][0], buckets[9][1])]
            res_f2 = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_f2.healed_buckets == 2
            assert await sqlite.get_startup_pending_fences(key=key_135) == []

            # 5) 10 independent 1-bucket direct close_intents converge in 2 passes (8 + 2).
            await svc._journal_merge_batch_entries(
                [(key_135, bs, be, "6A", svc._generation, 0) for bs, be in buckets],
                kind="close_intent",
            )
            res_j1 = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_j1.healed_buckets == 8
            assert len(svc._journal_entries_for_stream(key_135)) == 2
            res_j2 = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_j2.healed_buckets == 2
            assert svc._journal_entries_for_stream(key_135) == []
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_w10_composed_commit_order_and_intent_binding(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (W10A/W10B/W10C): Composed target repair acquires coord._lock once covering
    both source 15m and target HTF; aborts on source drift, source journal intent, or target
    drift; rejects reverse/partial bundles, same-ID seq replacements, mid-retirement mutations,
    and competing direct journal intents.

    Defect caught: Nested coordinator locks or unbound receipts allowed cross-store drift or
    stale-sequence journal retirement.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    b1 = (t_1800, t_1800 + 8100)
    b2 = (t_1800 + 8100, t_1800 + 16200)
    t_now = b2[1] + 60
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, coord = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            await parquet.upsert_bars(
                key_15m, _make_15m_bars(b1[0], b2[1]), root_symbol="6A", now_utc=t_now
            )
            await sqlite.record_coverage(key_15m, b1[0], b2[1], status="COMPLETE")
            c_state = svc._contracts[CID_6A]
            tb1 = OHLCVBar(b1[0], 0.65, 0.66, 0.64, 0.655, 100.0, is_closed=True)
            tb2 = OHLCVBar(b2[0], 0.655, 0.665, 0.65, 0.66, 110.0, is_closed=True)

            # W10A: Single non-nested coord._lock acquisition verified via hold_scoped_stamp_lock.
            lock_acquired_once: list[bool] = []
            orig_hold = coord.hold_scoped_stamp_lock

            @contextlib.contextmanager
            def _spy_hold(*args: Any, **kwargs: Any) -> Any:
                with orig_hold(*args, **kwargs) as ok:
                    can_reacquire = coord._lock.acquire(blocking=False)
                    if can_reacquire:
                        coord._lock.release()
                    lock_acquired_once.append(not can_reacquire)
                    yield ok

            monkeypatch.setattr(coord, "hold_scoped_stamp_lock", _spy_hold)
            rc_clean = await svc._run_certified_derived_15m_unit(
                c_state=c_state,
                key_15m=key_15m,
                key_tf=key_135,
                unit_buckets=[b1],
                target_bars=[tb1],
                applicable_journal_seqs=(),
                applicable_fence_ids=(),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rc_clean is not None
            assert lock_acquired_once == [True]
            monkeypatch.setattr(coord, "hold_scoped_stamp_lock", orig_hold)

            # W10A: Source 15m drift during commit aborts with no receipt.
            orig_commit_paired = sqlite.commit_paired_repair

            async def _drift_15m_hook(k: Any, s: Any, e: Any, **kw: Any) -> bool:
                def _hook() -> None:
                    coord.begin_write(key_15m, min_ts=b1[0])
                    coord.end_write(key_15m, committed=True, min_ts=b1[0])

                kw["post_parquet_hook"] = _hook
                return await orig_commit_paired(k, s, e, **kw)

            monkeypatch.setattr(sqlite, "commit_paired_repair", _drift_15m_hook)
            assert (
                await svc._run_certified_derived_15m_unit(
                    c_state=c_state,
                    key_15m=key_15m,
                    key_tf=key_135,
                    unit_buckets=[b2],
                    target_bars=[tb2],
                    applicable_journal_seqs=(),
                    applicable_fence_ids=(),
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
                is None
            )

            # W10A: New durable 15m journal intent during commit aborts with no receipt.
            async def _inject_15m_journal(k: Any, s: Any, e: Any, **kw: Any) -> bool:
                def _hook() -> None:
                    svc._journal_merge_batch_entries_sync(
                        [(key_15m, b2[0], b2[1], "6A", svc._generation, 0)], kind="close_intent"
                    )

                kw["post_parquet_hook"] = _hook
                return await orig_commit_paired(k, s, e, **kw)

            monkeypatch.setattr(sqlite, "commit_paired_repair", _inject_15m_journal)
            assert (
                await svc._run_certified_derived_15m_unit(
                    c_state=c_state,
                    key_15m=key_15m,
                    key_tf=key_135,
                    unit_buckets=[b2],
                    target_bars=[tb2],
                    applicable_journal_seqs=(),
                    applicable_fence_ids=(),
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
                is None
            )
            await svc._journal_retire_entries(list(svc._journal_entries.keys()))
            monkeypatch.setattr(sqlite, "commit_paired_repair", orig_commit_paired)

            # W10B: True reverse-order receipt invalidation (mint b2 FIRST, then b1 SECOND)
            # with valid applicable_journal_seqs matching the live journal entry so rejection
            # genuinely proves hold_scoped_stamp_lock caught rc_b2's drifted target stamp.
            from app.services.live_feed_service import _receipt_union_covers_spans

            assert _receipt_union_covers_spans(key_135, [rc_clean], [b1, b2]) is False
            await svc._journal_merge_batch_entries(
                [(key_135, b1[0], b2[1], "6A", svc._generation, 0)], kind="close_intent"
            )
            eid = next(iter(svc._journal_entries.keys()))
            seq1 = int(svc._journal_entries[eid]["entry_seq"])
            rc_rev_b2 = await svc._run_certified_derived_15m_unit(
                c_state=c_state,
                key_15m=key_15m,
                key_tf=key_135,
                unit_buckets=[b2],
                target_bars=[tb2],
                applicable_journal_seqs=((eid, seq1),),
                applicable_fence_ids=(),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rc_rev_b2 is not None
            # Certifying b1 AFTER b2 bumps target version before b2's cutoff, staling rc_rev_b2!
            rc_rev_b1 = await svc._run_certified_derived_15m_unit(
                c_state=c_state,
                key_15m=key_15m,
                key_tf=key_135,
                unit_buckets=[b1],
                target_bars=[tb1],
                applicable_journal_seqs=((eid, seq1),),
                applicable_fence_ids=(),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rc_rev_b1 is not None
            assert _receipt_union_covers_spans(key_135, [rc_rev_b1, rc_rev_b2], [b1, b2]) is True
            hold_results: list[bool] = []
            orig_hold_rev = coord.hold_scoped_stamp_lock

            @contextlib.contextmanager
            def _spy_hold_rev(*args: Any, **kwargs: Any) -> Any:
                with orig_hold_rev(*args, **kwargs) as ok:
                    hold_results.append(ok)
                    yield ok

            monkeypatch.setattr(coord, "hold_scoped_stamp_lock", _spy_hold_rev)
            assert (
                svc._retire_finite_journal_with_receipts_sync(
                    key=key_135,
                    entry_ids_to_seqs={eid: seq1},
                    required_spans=[b1, b2],
                    receipts=[rc_rev_b1, rc_rev_b2],
                )
                is False
            )
            assert hold_results == [False]
            monkeypatch.setattr(coord, "hold_scoped_stamp_lock", orig_hold_rev)

            # W10C: Same-ID journal replacement (seq1 -> seq2) rejected with seq1 receipt.
            await sqlite.add_startup_pending_fences(key_135, [(b1[0], b1[1], "partial_parquet")])
            fid = (await sqlite.get_startup_pending_fences(key=key_135))[0].id
            rc_seq1 = await svc._run_certified_derived_15m_unit(
                c_state=c_state,
                key_15m=key_15m,
                key_tf=key_135,
                unit_buckets=[b1],
                target_bars=[tb1],
                applicable_journal_seqs=((eid, seq1),),
                applicable_fence_ids=(fid,),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rc_seq1 is not None
            await svc._journal_retire_entries([eid])
            await svc._journal_merge_batch_entries(
                [(key_135, b1[0], b2[1], "6A", svc._generation, 0)], kind="close_intent"
            )
            seq2 = int(svc._journal_entries[eid]["entry_seq"])
            assert seq2 > seq1
            assert (
                svc._retire_finite_journal_with_receipts_sync(
                    key=key_135,
                    entry_ids_to_seqs={eid: seq2},
                    required_spans=[b1],
                    receipts=[rc_seq1],
                )
                is False
            )

            # W10C: Mid-retirement target Parquet mutation blocks Step 2 fence removal.
            await parquet.upsert_bars(key_135, [tb1], root_symbol="6A", now_utc=t_now)
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.remove_startup_pending_fence_intervals(
                    key_135,
                    [b1],
                    allowed_fence_ids={fid},
                    forbid_corrupted_overlap=True,
                    commit_guard_cm=svc._make_finite_fence_commit_guard_cm(
                        key=key_135, receipts=[rc_seq1], allowed_fence_ids={fid}
                    ),
                )
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_dr003_competing_begin_strict_lane_reclaim_and_upsert_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (DR-003): Ordinary clean-batch and native single-span begins must fail closed
    against active and abandoned strict-lane markers; restart reclaim transitions strict-lane
    rows to abandoned_derived_15m_barrier_repair while ordinary rows become
    abandoned_repair_reclaimed; aborted UpsertResult and cancellations never leak refcounts.

    Defect caught: Competing ordinary repairs could overwrite strict-lane markers or leave
    active-repair refcounts leaked after cancellation.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_135_e = t_1800 + 8100
    t_1h_e = t_1800 + 3600
    t_ord_s, t_ord_e = t_135_e, t_135_e + 8100
    t_now = t_ord_e + 60
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")
    key_1h = StorageDatasetKey("topstepx", False, CID_6A, "1h")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            await sqlite.record_coverage(key_15m, t_1800, t_ord_e, status="COMPLETE")
            await parquet.upsert_bars(
                key_15m, _make_15m_bars(t_1800, t_ord_e), root_symbol="6A", now_utc=t_now
            )
            await sqlite.begin_paired_repair_spans(
                key_135,
                [(t_1800, t_135_e)],
                repair_reason="derived_15m_barrier_repair",
                forbid_hard_defects=True,
            )
            await sqlite.begin_paired_repair_spans(
                key_1h,
                [(t_1800, t_1h_e)],
                repair_reason="derived_15m_barrier_repair",
                forbid_hard_defects=True,
            )
            await sqlite.begin_paired_repair_spans(
                key_135, [(t_ord_s, t_ord_e)], repair_reason="repair_in_progress"
            )

            # Competing ordinary batch and native single-span begins (guarded & unguarded) reject.
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.begin_paired_repair_spans(key_135, [(t_1800, t_135_e)])
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.begin_paired_repair(key_1h, t_1800, t_1h_e)
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.begin_paired_repair(
                    key_1h, t_1800, t_1h_e, require_existing_corrupted=True
                )

            c_state = svc._contracts[CID_6A]
            reclaimed = await svc._reclaim_abandoned_repairs_for_contract(
                c_state, expected_gen=svc._generation, expected_contract_gen=c_state.generation
            )
            assert reclaimed == 3
            cov_135 = {
                iv.start_ts: iv.repair_reason
                for iv in await sqlite.get_coverage_intervals(key_135)
                if iv.status == "CORRUPTED"
            }
            cov_1h = {
                iv.start_ts: iv.repair_reason
                for iv in await sqlite.get_coverage_intervals(key_1h)
                if iv.status == "CORRUPTED"
            }
            assert cov_135[t_1800] == "abandoned_derived_15m_barrier_repair"
            assert cov_135[t_ord_s] == "abandoned_repair_reclaimed"
            assert cov_1h[t_1800] == "abandoned_derived_15m_barrier_repair"

            # Post-reclaim: ordinary batch STILL blocked; generic abandoned runner skips strict.
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.begin_paired_repair_spans(key_135, [(t_1800, t_135_e)])
            await svc._run_bounded_abandoned_repairs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            cov_135_post = {
                iv.start_ts: iv.repair_reason
                for iv in await sqlite.get_coverage_intervals(key_135)
                if iv.status == "CORRUPTED"
            }
            assert cov_135_post[t_1800] == "abandoned_derived_15m_barrier_repair"

            # Guard-aborted UpsertResult (written_rows=0) returns None & leaks zero refcounts.
            async def _zero_upsert(k: Any, *a: Any, **kw: Any) -> UpsertResult:
                return UpsertResult(k, 0, 1, [], None, None, None)

            monkeypatch.setattr(parquet, "upsert_bars", _zero_upsert)
            tb1 = OHLCVBar(t_1800, 0.65, 0.66, 0.64, 0.655, 100.0, is_closed=True)
            assert (
                await svc._run_certified_derived_15m_unit(
                    c_state=c_state,
                    key_15m=key_15m,
                    key_tf=key_135,
                    unit_buckets=[(t_1800, t_135_e)],
                    target_bars=[tb1],
                    applicable_journal_seqs=(),
                    applicable_fence_ids=(),
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
                is None
            )
            with sqlite._active_repair_lock:
                assert not sqlite._active_repair_keys
                assert not sqlite._active_repair_fences

            # Cancellation after begin releases active-repair refcount cleanly.
            started_evt = asyncio.Event()

            async def _slow_commit(*a: Any, **kw: Any) -> bool:
                started_evt.set()
                await asyncio.sleep(0.1)
                return False

            monkeypatch.setattr(sqlite, "commit_paired_repair", _slow_commit)
            task = asyncio.create_task(
                svc._run_certified_derived_15m_unit(
                    c_state=c_state,
                    key_15m=key_15m,
                    key_tf=key_135,
                    unit_buckets=[(t_1800, t_135_e)],
                    target_bars=[tb1],
                    applicable_journal_seqs=(),
                    applicable_fence_ids=(),
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
            )
            await asyncio.wait_for(started_evt.wait(), timeout=2.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            with sqlite._active_repair_lock:
                assert not sqlite._active_repair_keys
                assert not sqlite._active_repair_fences
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_dr004_w9_continuous_journal_guard_and_legacy_clear_floor(tmp_path: Path) -> None:
    """Contract (DR-004 / W9): Continuous _journal_io_lock commit_guard_cm serializes SQLite
    unknown_floor retirement vs real _journal_merge_batch_entries_sync in both orderings;
    same-bounds quarantine and older horizon holes reject removal; legacy
    _recover_higher_timeframes_from_1m never retires unrewritten direct close_intent spans.

    Defect caught: Releasing _journal_io_lock before conn.commit() or retiring direct
    journal close_intent entries via stale COMPLETE coverage breached fail-closed fencing.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1h_e = t_1800 + 3600
    t_now = t_1h_e + 1200
    key_1h = StorageDatasetKey("topstepx", False, CID_6A, "1h")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, _, _ = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            # 1) Real-thread serialization: guard enters _journal_io_lock BEFORE journal writer.
            await sqlite.add_startup_pending_fences(key_1h, [(0, t_1h_e, "unknown_floor")])
            uf_row = (await sqlite.get_startup_pending_fences(key=key_1h))[0]
            uf_bounds = {uf_row.id: (uf_row.start_ts, uf_row.end_ts, uf_row.reason)}
            await sqlite.record_coverage(key_1h, t_1800, t_1h_e, status="COMPLETE")

            guard_entered = threading.Event()
            writer_started = threading.Event()
            writer_finished = threading.Event()
            writer_finished_before_release: list[bool] = []

            @contextlib.contextmanager
            def _holding_cm(_ms: int | None, _vs: tuple[tuple[int, int], ...]) -> Any:
                with svc._journal_io_lock:
                    guard_entered.set()
                    writer_started.wait(timeout=2.0)
                    time.sleep(0.05)
                    writer_finished_before_release.append(writer_finished.is_set())
                    yield True

            def _writer_thread() -> None:
                writer_started.set()
                svc._journal_merge_batch_entries_sync(
                    [(key_1h, 0, 1, "6A", svc._generation, 0)], kind="unknown_floor"
                )
                writer_finished.set()

            def _remover_thread() -> int:
                return sqlite._remove_startup_pending_fence_intervals_sync(
                    key_1h,
                    (),
                    clear_unknown_floor=True,
                    allowed_unknown_floor_ids={uf_row.id},
                    allowed_unknown_floor_bounds=uf_bounds,
                    require_unknown_floor_horizon_proof=(t_1800, t_1h_e, t_1800 - 900, ()),
                    forbid_corrupted_overlap=True,
                    commit_guard_cm=_holding_cm,
                )

            t_rem = threading.Thread(target=_remover_thread)
            t_rem.start()
            assert guard_entered.wait(timeout=2.0)
            t_wr = threading.Thread(target=_writer_thread)
            t_wr.start()
            t_rem.join(timeout=3.0)
            t_wr.join(timeout=3.0)
            assert writer_finished_before_release == [False]

            # 1b) Reverse ordering: real journal writer acquires _journal_io_lock FIRST,
            #     merges unknown_floor, and remover's commit_guard_cm waits and aborts cleanly.
            await svc._journal_retire_entries(list(svc._journal_entries.keys()))
            await sqlite.add_startup_pending_fences(key_1h, [(0, t_1h_e, "unknown_floor")])
            uf_rev = (await sqlite.get_startup_pending_fences(key=key_1h))[0]
            uf_rev_bounds = {uf_rev.id: (uf_rev.start_ts, uf_rev.end_ts, uf_rev.reason)}
            writer_in_lock = threading.Event()
            remover_started = threading.Event()
            remover_saw_entry: list[bool] = []
            remover_aborted: list[bool] = []

            @contextlib.contextmanager
            def _checking_cm(_ms: int | None, _vs: tuple[tuple[int, int], ...]) -> Any:
                remover_started.set()
                with svc._journal_io_lock:
                    has_uf = any(
                        str(e.get("kind") or "close_intent") == "unknown_floor"
                        and str(e.get("contract_id", "")).upper() == key_1h.contract_id
                        and str(e.get("timeframe", "")) == key_1h.timeframe
                        for e in svc._journal_entries.values()
                    )
                    remover_saw_entry.append(has_uf)
                    yield not has_uf

            def _writer_first() -> None:
                with svc._journal_io_lock:
                    writer_in_lock.set()
                    remover_started.wait(timeout=2.0)
                    time.sleep(0.05)
                    svc._journal_merge_batch_entries_sync(
                        [(key_1h, 0, 1, "6A", svc._generation, 0)], kind="unknown_floor"
                    )

            def _remover_second() -> None:
                try:
                    sqlite._remove_startup_pending_fence_intervals_sync(
                        key_1h,
                        (),
                        clear_unknown_floor=True,
                        allowed_unknown_floor_ids={uf_rev.id},
                        allowed_unknown_floor_bounds=uf_rev_bounds,
                        require_unknown_floor_horizon_proof=(t_1800, t_1h_e, t_1800 - 900, ()),
                        forbid_corrupted_overlap=True,
                        commit_guard_cm=_checking_cm,
                    )
                    remover_aborted.append(False)
                except PairedRepairAbortedError:
                    remover_aborted.append(True)

            t_wr2 = threading.Thread(target=_writer_first)
            t_wr2.start()
            assert writer_in_lock.wait(timeout=2.0)
            t_rem2 = threading.Thread(target=_remover_second)
            t_rem2.start()
            t_wr2.join(timeout=3.0)
            t_rem2.join(timeout=3.0)
            assert remover_saw_entry == [True]
            assert remover_aborted == [True]
            assert any(
                f.id == uf_rev.id for f in await sqlite.get_startup_pending_fences(key=key_1h)
            )
            await svc._journal_retire_entries(list(svc._journal_entries.keys()))
            await sqlite.clear_startup_pending_fences(key=key_1h)

            # 2) Same-bounds quarantine and older horizon hole reject unknown_floor removal.
            await sqlite.add_startup_pending_fences(key_1h, [(0, t_1h_e, "unknown_floor")])
            uf2 = (await sqlite.get_startup_pending_fences(key=key_1h))[0]
            uf2_bounds = {uf2.id: (uf2.start_ts, uf2.end_ts, uf2.reason)}
            await sqlite.record_coverage(key_1h, t_1800, t_1h_e, status="CORRUPTED")
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.remove_startup_pending_fence_intervals(
                    key_1h,
                    (),
                    clear_unknown_floor=True,
                    allowed_unknown_floor_ids={uf2.id},
                    allowed_unknown_floor_bounds=uf2_bounds,
                    require_unknown_floor_horizon_proof=(t_1800, t_1h_e, t_1800 - 900, ()),
                    forbid_corrupted_overlap=True,
                )
            # Older hole before t_1800 rejects even after healing [t_1800, t_1h_e).
            await sqlite.record_coverage(
                key_1h, t_1800, t_1h_e, status="COMPLETE", heal_existing=True
            )
            with pytest.raises(PairedRepairAbortedError):
                await sqlite.remove_startup_pending_fence_intervals(
                    key_1h,
                    (),
                    clear_unknown_floor=True,
                    allowed_unknown_floor_ids={uf2.id},
                    allowed_unknown_floor_bounds=uf2_bounds,
                    require_unknown_floor_horizon_proof=(t_1800 - 3600, t_1h_e, t_1800 - 900, ()),
                    forbid_corrupted_overlap=True,
                )
            # 3) Legacy _recover_higher_timeframes_from_1m must NOT retire an unrewritten
            #    direct close_intent over stale COMPLETE coverage (DR-004 / P1-003).
            key_1m = StorageDatasetKey("topstepx", False, CID_6A, "1m")
            key_45 = StorageDatasetKey("topstepx", False, CID_6A, "45m")
            t_45_e = t_1800 + 2700
            await sqlite.record_coverage(key_1m, t_1800, t_1h_e, status="COMPLETE")
            await sqlite.record_coverage(key_45, t_1800, t_45_e, status="COMPLETE")
            await sqlite.add_startup_pending_fences(
                key_45, [(t_1800, t_45_e, "journal_close_intent")]
            )
            await svc._journal_merge_batch_entries(
                [(key_45, t_1800, t_45_e, "6A", svc._generation, 0)], kind="close_intent"
            )
            # Mark 1m gap inside [t_1800, t_45_e) so _recover_higher_timeframes_from_1m does
            # NOT rewrite [t_1800, t_45_e), leaving stale COMPLETE under direct close_intent.
            await sqlite.record_coverage(
                key_1m, t_1800 + 60, t_1800 + 180, status="PROVIDER_GAP", provider_gap=True
            )
            c_state = svc._contracts[CID_6A]
            await svc._recover_higher_timeframes_from_1m(
                cid=CID_6A,
                c_state=c_state,
                higher_tfs=("45m",),
                backfill_start_1m=t_1800,
                recon_1m=type("R1m", (), {"open_bar": None, "closed_bars": ()})(),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
                had_1m_gap=False,
            )
            assert len(svc._journal_entries_for_stream(key_45)) == 1
            assert any(
                f.reason == "journal_close_intent"
                for f in await sqlite.get_startup_pending_fences(key=key_45)
            )
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_g4_review_fixes_coexisting_floor_missing_prefix_and_cme_break(
    tmp_path: Path,
) -> None:
    """Contract (G4 fixes P1-001/P2-001/P2-002/P2-003/P1-002/P1-004):
    - Finite fence + coexisting unknown_floor journal entry must NOT deadlock (P1-001/P2-001).
    - Step G must reject unknown_floor when earlier buckets before min(comp_starts) are missing
      relative to authoritative 15m/1m floors (P2-002).
    - Multi-day finite fence crossing the 17:00-18:00 ET CME daily break must retire cleanly
      with zero permanent closed-break remainder (P1-002).
    - _recover_higher_timeframes_from_1m plain else branch must catch PairedRepairAbortedError
      when an intraday HTF holds a strict-lane marker (P1-004).
    - _bootstrap_scanner_15m_history must keep unknown_floor when derived horizon is uncovered
      by verified 15m spans (P2-003).
    """
    # P1-001/P2-001 + P1-002: Tue 14:15..16:30 + 16:30..17:00 ET, daily break 17:00..18:00 ET,
    # then 18:00..20:15 ET (canonical 135m CME Globex boundaries).
    b_pre = (_et_ts(2026, 11, 10, 14, 15), _et_ts(2026, 11, 10, 17, 0))
    b_brk = (_et_ts(2026, 11, 10, 17, 0), _et_ts(2026, 11, 10, 18, 0))
    b_post = (_et_ts(2026, 11, 10, 18, 0), _et_ts(2026, 11, 10, 20, 15))
    t_now = b_post[1] + 120
    key_1m = StorageDatasetKey("topstepx", False, CID_6A, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            bars_pre = _make_15m_bars(b_pre[0], b_pre[1])
            bars_post = _make_15m_bars(b_post[0], b_post[1])
            await parquet.upsert_bars(
                key_15m, [*bars_pre, *bars_post], root_symbol="6A", now_utc=t_now
            )
            await sqlite.record_coverage(key_15m, b_pre[0], b_pre[1], status="COMPLETE")
            await sqlite.record_coverage(key_15m, b_post[0], b_post[1], status="COMPLETE")
            await sqlite.record_coverage(key_1m, b_pre[0], b_post[1], status="COMPLETE")

            # Seed multi-day finite fence crossing 17:00-18:00 ET break + coexisting unknown_floor
            await sqlite.add_startup_pending_fences(
                key_135,
                [(b_pre[0], b_post[1], "partial_parquet"), (0, b_post[1], "unknown_floor")],
            )
            await svc._journal_merge_batch_entries(
                [(key_135, 0, 1, "6A", svc._generation, 0)], kind="unknown_floor"
            )

            c_state = svc._contracts[CID_6A]
            res = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            # Both finite multi-day fence (including 17:00-18:00 break) AND unknown_floor cleared!
            assert res.has_remaining_barriers is False
            assert await sqlite.get_startup_pending_fences(key=key_135) == []
            assert svc._journal_entries_for_stream(key_135) == []
            got_135 = [b.time for b in await parquet.read_bars(key_135)]
            assert b_pre[0] in got_135 and b_post[0] in got_135
            assert b_brk[0] not in got_135

            # P2-002: Missing prefix before min(comp_starts) retains unknown_floor!
            key_1h = StorageDatasetKey("topstepx", False, CID_6A, "1h")
            # 1h only has COMPLETE on [b_post_s, b_post_e) while 15m/1m start at b_pre_s!
            await sqlite.record_coverage(key_1h, b_post[0], b_post[1], status="COMPLETE")
            await sqlite.add_startup_pending_fences(key_1h, [(0, b_post[1], "unknown_floor")])
            res_p2 = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_p2.has_remaining_barriers is True
            assert [
                f.reason for f in await sqlite.get_startup_pending_fences(key=key_1h)
            ] == ["unknown_floor"]

            # P1-004: _recover_higher_timeframes_from_1m plain else branch catches
            # PairedRepairAbortedError when an intraday HTF holds a strict-lane marker.
            key_45 = StorageDatasetKey("topstepx", False, CID_6A, "45m")
            await sqlite.begin_paired_repair_spans(
                key_45,
                [(b_post[0], b_post[0] + 2700)],
                repair_reason="derived_15m_barrier_repair",
                forbid_hard_defects=True,
            )
            # No 1m gaps -> takes plain else branch, must NOT raise PairedRepairAbortedError!
            await svc._recover_higher_timeframes_from_1m(
                cid=CID_6A,
                c_state=c_state,
                higher_tfs=("45m",),
                backfill_start_1m=b_post[0],
                recon_1m=type("R1m", (), {"open_bar": None, "closed_bars": ()})(),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
                had_1m_gap=False,
            )
            assert any(
                iv.repair_reason == "derived_15m_barrier_repair"
                for iv in await sqlite.get_coverage_intervals(key_45)
            )
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_p2_003_bootstrap_unknown_floor_requires_horizon_proof(tmp_path: Path) -> None:
    """Contract (P2-003): _bootstrap_scanner_15m_history must pass exact closed horizon proof
    to _retire_unknown_floor_proof_based so an uncovered derived HTF retains unknown_floor.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_end = t_1800 + 2 * 8100
    t_now = t_end + 120
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path,
            client,
            contracts=[CID_6A],
            now_utc=t_now,
            scanner_enabled=True,
        )
        try:
            # Seed complete 15m coverage over [t_1800, t_end), but omit first 15m bar in Parquet
            # so verified_spans covers ONLY the 2nd 135m bucket -> horizon proof MUST fail closed!
            bars_15m = _make_15m_bars(t_1800 + 8100, t_end)
            await parquet.upsert_bars(key_15m, bars_15m, root_symbol="6A", now_utc=t_now)
            await sqlite.record_coverage(key_15m, t_1800, t_end, status="COMPLETE")
            await sqlite.add_startup_pending_fences(key_135, [(0, t_end, "unknown_floor")])

            c_state = svc._contracts[CID_6A]
            uf_row = (await sqlite.get_startup_pending_fences(key=key_135))[0]
            uf_snap = _UnknownFloorSnapshot_from_row(uf_row)
            # Only 2nd bucket verified -> SQLite rejects clearing unknown_floor on [t_1800, t_end).
            cleared = await svc._retire_unknown_floor_proof_based(
                key_135,
                snapshot=uf_snap,
                c_state=c_state,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
                require_unknown_floor_horizon_proof=(
                    t_1800,
                    t_end,
                    t_end - 900,
                    [(t_1800 + 8100, t_end)],
                ),
                forbid_finite_journal_entries=True,
            )
            assert cleared is False
            assert [
                f.reason for f in await sqlite.get_startup_pending_fences(key=key_135)
            ] == ["unknown_floor"]
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_deferred_edge_cases_pure_break_disjoint_defect_and_journal_only_uf(
    tmp_path: Path,
) -> None:
    """Contract:
    - P1-001: _split_span_to_cme_buckets on pure [17:00, 18:00) ET daily break returns
      open_b=[] and closed_b=[(17:00, 18:00)] so closed_break_only_fences retires it.
    - P1-002: _retire_finite_journal_with_receipts_sync is NOT starved by a disjoint older
      CORRUPTED/TRUNCATED coverage row outside norm_req.
    - P2-UF-001: Journal-only unknown_floor sentinel (empty sqlite_fence_ids) MUST fail closed
      and remain in journal when horizon proof is incomplete or CORRUPTED exists.
    """
    from app.services.live_feed_service import (
        _split_span_to_cme_buckets,
        _UnknownFloorSnapshot,
    )

    b_brk = (_et_ts(2026, 11, 10, 17, 0), _et_ts(2026, 11, 10, 18, 0))
    open_b, closed_b = _split_span_to_cme_buckets(
        b_brk[0], b_brk[1], "135m", root_symbol="6A"
    )
    assert open_b == []
    assert closed_b == [b_brk]

    b_old = (_et_ts(2026, 11, 10, 18, 0), _et_ts(2026, 11, 10, 20, 15))
    b_new = (_et_ts(2026, 11, 10, 20, 15), _et_ts(2026, 11, 10, 22, 30))
    t_now = b_new[1] + 120
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            # P1-001 end-to-end: pure daily-break fence retires cleanly to [].
            await sqlite.add_startup_pending_fences(
                key_135, [(b_brk[0], b_brk[1], "partial_parquet")]
            )
            c_state = svc._contracts[CID_6A]
            res_cb = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_cb.has_remaining_barriers is False
            assert await sqlite.get_startup_pending_fences(key=key_135) == []

            # P1-002: Disjoint CORRUPTED row on b_old does NOT block retiring certified b_new.
            await parquet.upsert_bars(
                key_15m, _make_15m_bars(b_new[0], b_new[1]), root_symbol="6A", now_utc=t_now
            )
            await sqlite.record_coverage(key_15m, b_new[0], b_new[1], status="COMPLETE")
            await sqlite.record_coverage(key_135, b_old[0], b_old[1], status="CORRUPTED")
            await svc._journal_merge_batch_entries(
                [(key_135, b_new[0], b_new[1], "6A", svc._generation, 0)], kind="close_intent"
            )
            eid = next(iter(svc._journal_entries.keys()))
            seq = int(svc._journal_entries[eid]["entry_seq"])
            tb_new = OHLCVBar(b_new[0], 0.65, 0.66, 0.64, 0.655, 100.0, is_closed=True)
            rc_new = await svc._run_certified_derived_15m_unit(
                c_state=c_state,
                key_15m=key_15m,
                key_tf=key_135,
                unit_buckets=[b_new],
                target_bars=[tb_new],
                applicable_journal_seqs=((eid, seq),),
                applicable_fence_ids=(),
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rc_new is not None
            assert (
                svc._retire_finite_journal_with_receipts_sync(
                    key=key_135,
                    entry_ids_to_seqs={eid: seq},
                    required_spans=[b_new],
                    receipts=[rc_new],
                )
                is True
            )
            assert svc._journal_entries_for_stream(key_135) == []

            # P2-UF-001: Journal-only unknown_floor (empty sqlite_fence_ids) MUST stay in
            # journal when CORRUPTED exists or horizon proof is incomplete.
            await svc._journal_merge_batch_entries(
                [(key_135, 0, 1, "6A", svc._generation, 0)], kind="unknown_floor"
            )
            uf_jseqs = svc._snapshot_unknown_floor_journal_seqs_for_stream(key_135)
            uf_snap = _UnknownFloorSnapshot(journal_seqs=uf_jseqs, sqlite_fence_ids=frozenset())
            cleared = await svc._retire_unknown_floor_proof_based(
                key_135,
                snapshot=uf_snap,
                c_state=c_state,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
                require_unknown_floor_horizon_proof=(b_old[0], b_new[1], b_new[1] - 900, ()),
                forbid_finite_journal_entries=True,
            )
            assert cleared is False
            assert len(svc._journal_entries_for_stream(key_135)) == 1
        finally:
            sqlite.close()


@pytest.mark.asyncio
async def test_p1_overlap_deadlock_connected_component_direct_intents(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (P1-OVERLAP-DEADLOCK-001): Two overlapping direct close_intent journal entries
    with distinct global_gen IDs on the same HTF stream must retire together as one connected
    component (and an overlapping component whose union exceeds 8 open buckets must hard-defer
    with 0 Parquet writes and preserve all entries and mirrored SQLite fences).
    """
    t_start = _et_ts(2026, 11, 9, 18, 0, 0)
    buckets: list[tuple[int, int]] = []
    cur = t_start
    while len(buckets) < 10:
        b_s, b_e = bucket_bounds(cur, "135m", root_symbol="6A")
        if b_e > b_s and (b_e - b_s) == 8100:
            buckets.append((b_s, b_e))
        cur = b_e
        if datetime.fromtimestamp(cur, tz=_NY_TZ).hour == 17:
            cur += 3600
    t_now = buckets[-1][1] + 120
    key_1m = StorageDatasetKey("topstepx", False, CID_6A, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
    key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path, client, contracts=[CID_6A], now_utc=t_now
        )
        try:
            all_15m: list[OHLCVBar] = []
            for bs, be in buckets:
                all_15m.extend(_make_15m_bars(bs, be))
                await sqlite.record_coverage(key_15m, bs, be, status="COMPLETE")
                await sqlite.record_coverage(key_1m, bs, be, status="COMPLETE")
            await parquet.upsert_bars(key_15m, all_15m, root_symbol="6A", now_utc=t_now)

            # 1) Overlapping eligible component: [b1, b2] (gen 1) + [b2, b3] (gen 2) = 3 buckets.
            await svc._journal_merge_batch_entries(
                [
                    (key_135, buckets[0][0], buckets[1][1], "6A", 1, 1),
                    (key_135, buckets[1][0], buckets[2][1], "6A", 2, 1),
                ],
                kind="close_intent",
            )
            assert len(svc._journal_entries_for_stream(key_135)) == 2
            await sqlite.add_startup_pending_fences(
                key_135, [(buckets[0][0], buckets[2][1], "partial_parquet")]
            )
            c_state = svc._contracts[CID_6A]
            res_ok = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_ok.has_remaining_barriers is False
            assert res_ok.healed_buckets == 3
            assert svc._journal_entries_for_stream(key_135) == []
            assert await sqlite.get_startup_pending_fences(key=key_135) == []

            # 2) Overlapping oversized component: [b0..b5] (gen 3) + [b4..b9] (gen 4) = 10 > 8.
            write_calls = 0
            orig_upsert = parquet.upsert_bars

            async def _spy_upsert(*a: Any, **kw: Any) -> Any:
                nonlocal write_calls
                write_calls += 1
                return await orig_upsert(*a, **kw)

            monkeypatch.setattr(parquet, "upsert_bars", _spy_upsert)
            await svc._journal_merge_batch_entries(
                [
                    (key_135, buckets[0][0], buckets[5][1], "6A", 3, 1),
                    (key_135, buckets[4][0], buckets[9][1], "6A", 4, 1),
                ],
                kind="close_intent",
            )
            await sqlite.add_startup_pending_fences(
                key_135, [(buckets[0][0], buckets[9][1], "partial_parquet")]
            )
            res_big = await svc._heal_fenced_15m_aligned_htfs_for_contract(
                c_state, eff_now=t_now, expected_gen=svc._generation
            )
            assert res_big.deferred_intents == 2
            assert res_big.has_remaining_barriers is True
            assert write_calls == 0
            assert len(svc._journal_entries_for_stream(key_135)) == 2
            assert len(await sqlite.get_startup_pending_fences(key=key_135)) == 1
        finally:
            sqlite.close()


def _UnknownFloorSnapshot_from_row(uf_row: Any) -> Any:
    from app.services.live_feed_service import _UnknownFloorSnapshot

    return _UnknownFloorSnapshot(
        journal_seqs={},
        sqlite_fence_ids=frozenset({int(uf_row.id)}),
        sqlite_fence_bounds={
            int(uf_row.id): (int(uf_row.start_ts), int(uf_row.end_ts), str(uf_row.reason))
        },
    )


@pytest.mark.asyncio
async def test_dr005_cme_components_fairness_and_7contract_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract (DR-005 / DR-006): Exact CME 15m component set equality rejects missing or
    off-grid bars; horizon-crossing fence-only barriers clip to closed CME prefix; cooldown
    prevents starving viable newer buckets; 7-contract recovery incurs 0 Parquet reads/writes
    on 6 healthy contracts, <=1 15m Parquet read on 6A, 0 REST calls, and excludes 1d.

    Defect caught: Missing/off-grid 15m bars or permanently blocked old buckets could corrupt
    or starve HTFs, and healthy contracts could suffer unnecessary disk I/O.
    """
    from app.services.live_feed_service import _INTRADAY_15M_DERIVED_HTFS

    assert "1d" not in _INTRADAY_15M_DERIVED_HTFS
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    b1 = (t_1800, t_1800 + 8100)
    b2 = (t_1800 + 8100, t_1800 + 16200)
    t_now = b2[1] + 60
    healthy_cids = [f"CON.F.US.MES.Z{26 + i}" for i in range(6)]
    all_cids = [*healthy_cids, CID_6A]

    async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
        rest = _CountingRestStub()
        svc, sqlite, parquet, _ = await _make_service(
            tmp_path, client, contracts=all_cids, now_utc=t_now, rest=rest
        )
        try:
            key_15m = StorageDatasetKey("topstepx", False, CID_6A, "15m")
            key_135 = StorageDatasetKey("topstepx", False, CID_6A, "135m")
            # b1 missing one 15m component (permanently blocked); b2 complete & valid.
            b1_bars = _make_15m_bars(b1[0], b1[1])[:-1]
            b2_bars = _make_15m_bars(b2[0], b2[1])
            await parquet.upsert_bars(
                key_15m, [*b1_bars, *b2_bars], root_symbol="6A", now_utc=t_now
            )
            await sqlite.record_coverage(key_15m, b1[0], b2[1], status="COMPLETE")

            # Missing component rejected; off-grid 15m bar rejected.
            by_time_b1 = {b.time: [b] for b in b1_bars}
            assert (
                svc._build_derived_15m_target_bar(
                    tf="135m",
                    b_s=b1[0],
                    b_e=b1[1],
                    bars_by_time=by_time_b1,
                    complete_15m_spans=[b1],
                    defective_15m_spans=[],
                    closed_horizon_end=b2[1],
                    root_symbol="6A",
                    eff_now=t_now,
                )
                is None
            )
            by_time_off = {b.time: [b] for b in b2_bars}
            by_time_off[b2[0] + 60] = [
                OHLCVBar(b2[0] + 60, 0.65, 0.66, 0.64, 0.65, 1.0, is_closed=True)
            ]
            assert (
                svc._build_derived_15m_target_bar(
                    tf="135m",
                    b_s=b2[0],
                    b_e=b2[1],
                    bars_by_time=by_time_off,
                    complete_15m_spans=[b2],
                    defective_15m_spans=[],
                    closed_horizon_end=b2[1],
                    root_symbol="6A",
                    eff_now=t_now,
                )
                is None
            )

            # Fence-only barrier crossing closed horizon: clips to closed prefix, heals b2,
            # places permanently blocked b1 on cooldown, and leaves open suffix fenced.
            await sqlite.add_startup_pending_fences(
                key_135, [(b1[0], b2[1] + 8100, "partial_parquet")]
            )
            read_counts: dict[str, int] = {}
            write_counts: dict[str, int] = {}
            orig_read = parquet.read_bars
            orig_upsert = parquet.upsert_bars

            async def _spy_read(k: StorageDatasetKey, *a: Any, **kw: Any) -> Any:
                read_counts[k.contract_id] = read_counts.get(k.contract_id, 0) + 1
                return await orig_read(k, *a, **kw)

            async def _spy_upsert(k: StorageDatasetKey, *a: Any, **kw: Any) -> Any:
                write_counts[k.contract_id] = write_counts.get(k.contract_id, 0) + 1
                return await orig_upsert(k, *a, **kw)

            monkeypatch.setattr(parquet, "read_bars", _spy_read)
            monkeypatch.setattr(parquet, "upsert_bars", _spy_upsert)

            for cid in all_cids:
                cs: ContractFeedRuntime = svc._contracts[cid]
                await svc._heal_fenced_15m_aligned_htfs_for_contract(
                    cs, eff_now=t_now, expected_gen=svc._generation
                )

            # 0 reads/writes on all 6 healthy contracts; <=1 15m read on 6A; 0 REST calls.
            for h_cid in healthy_cids:
                assert read_counts.get(h_cid, 0) == 0
                assert write_counts.get(h_cid, 0) == 0
            assert read_counts.get(CID_6A, 0) <= 1
            assert rest.calls == []
            # b2 healed, b1 placed on cooldown, open suffix [b2_end, b2_end+8100) still fenced.
            rem_fences = [
                (f.start_ts, f.end_ts)
                for f in await sqlite.get_startup_pending_fences(key=key_135)
            ]
            assert b1 in rem_fences
            assert (b2[1], b2[1] + 8100) in rem_fences
            assert ("135m", b1[0], b1[1]) in svc._contracts[CID_6A].derived_15m_barrier_cooldowns
            assert b2[0] in [b.time for b in await parquet.read_bars(key_135)]
        finally:
            sqlite.close()
