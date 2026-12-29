"""Regression tests for DR-003 1d alignment/quarantine and DR-004 versioned heal/reclaim/epoch."""

from __future__ import annotations

import asyncio
import inspect
import json
from datetime import UTC, datetime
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
    bucket_open_utc,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
    timeframe_seconds,
)
from app.services.command_service import CommandService
from app.services.history_service import HistoryBackfillService
from app.services.live_feed_service import LiveFeedService
from app.storage.parquet_store import ParquetStore
from app.storage.publication import PairedRepairAbortedError, _StoragePublicationCoordinator
from app.storage.sqlite_store import QualityIssueInput, SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import PaginatedBarsResult

_NY_TZ = ZoneInfo("America/New_York")
CID_MES = "CON.F.US.MES.H27"
CID_MNQ = "CON.F.US.MNQ.H27"
CID_MYM = "CON.F.US.MYM.H27"
CID_MGC = "CON.F.US.MGC.G27"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


def _utc_ts(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, 0, tzinfo=UTC).timestamp())


def _wire_bar(ts: Any, o: float, h: float, low: float, c: float, v: float) -> dict[str, Any]:
    return {"t": ts, "o": o, "h": h, "l": low, "c": c, "v": v}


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


class _FakeRestClient:
    def __init__(self, raw_bars_fn: Any) -> None:
        self._raw_bars_fn = raw_bars_fn

    def active_redaction_secrets(self) -> tuple[str, ...]:
        return ()

    def redaction_scope(self) -> Any:
        class _Scope:
            def __enter__(self) -> _Scope:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def secrets(self) -> tuple[str, ...]:
                return ()

        return _Scope()

    async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
        bars = self._raw_bars_fn(**kw)
        return PaginatedBarsResult(
            raw_bars=bars,
            pages_fetched=1,
            truncated=False,
            provider_gap=False,
            earliest_bar_time=None,
            latest_bar_time=None,
        )


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-dr003-004"})
    )


@pytest.mark.asyncio
async def test_dr003_mode_and_root_bound_1d_normalization_and_calendar(
    tmp_path: Path,
) -> None:
    """Contract: UTC-midnight 1d normalization applies ONLY to topstepx sim MES/MNQ/MYM
    across EST/EDT/DST/Sunday-Monday/Thanksgiving early-close; live_mode=True, MGC,
    non-midnight timestamps, and closed holidays/weekends quarantine as unaligned_bar_timestamp.

    Defect caught: Rejecting valid TopstepX sim UTC-midnight 1d bars on MES/MNQ/MYM, or
    wrongly converting live/MGC/closed-holiday timestamps.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite)

    try:
        eff_now = _utc_ts(2026, 12, 30, 0, 0)
        est_mid = _utc_ts(2026, 12, 15, 0, 0)
        edt_mid = _utc_ts(2026, 6, 16, 0, 0)
        dst_mon_mid = _utc_ts(2026, 3, 9, 0, 0)
        tg_mid = _utc_ts(2026, 11, 26, 0, 0)
        tg_after_mid = _utc_ts(2026, 11, 27, 0, 0)
        xmas_mid = _utc_ts(2026, 12, 25, 0, 0)
        sat_mid = _utc_ts(2026, 12, 12, 0, 0)
        non_mid = _utc_ts(2026, 12, 16, 12, 0)

        sim_bars = [
            _wire_bar(edt_mid, 5500.0, 5510.0, 5495.0, 5505.0, 100.0),
            _wire_bar(dst_mon_mid, 5600.0, 5610.0, 5595.0, 5605.0, 110.0),
            _wire_bar(tg_mid, 5900.0, 5910.0, 5895.0, 5905.0, 120.0),
            _wire_bar(tg_after_mid, 5920.0, 5930.0, 5915.0, 5925.0, 125.0),
            _wire_bar(est_mid, 6000.0, 6010.0, 5995.0, 6005.0, 130.0),
        ]
        rest_sim = _FakeRestClient(lambda **kw: list(sim_bars))
        hist = HistoryBackfillService(settings, cast(Any, rest_sim), parquet, sqlite)

        win_start = _utc_ts(2026, 3, 1, 0, 0)
        expected_hardcoded_1d = [
            _utc_ts(2026, 3, 8, 22, 0),    # DST Mon 2026-03-09 -> 2026-03-08 18:00 EDT
            _utc_ts(2026, 6, 15, 22, 0),   # EDT Tue 2026-06-16 -> 2026-06-15 18:00 EDT
            _utc_ts(2026, 11, 25, 23, 0),  # Thanksgiving 2026-11-26 -> 2026-11-25 18:00 EST
            _utc_ts(2026, 11, 26, 23, 0),  # Day-After 2026-11-27 -> 2026-11-26 18:00 EST
            _utc_ts(2026, 12, 14, 23, 0),  # EST Tue 2026-12-15 -> 2026-12-14 18:00 EST
        ]
        for cid, root in ((CID_MES, "MES"), (CID_MNQ, "MNQ"), (CID_MYM, "MYM")):
            res = await hist.sync_and_read_bars(
                contract_id=cid,
                live=False,
                timeframe="1d",
                start_ts=win_start,
                end_ts=eff_now,
                root_symbol=root,
                now_utc=eff_now,
            )
            assert res.quarantined_count == 0
            assert [b.time for b in res.bars] == expected_hardcoded_1d
            assert all(b.is_closed is True for b in res.bars)
            raw_by_open = {bucket_open_utc(int(r["t"]), "1d"): r for r in sim_bars}
            for bar_out in res.bars:
                raw_in = raw_by_open[bar_out.time]
                assert (
                    bar_out.open,
                    bar_out.high,
                    bar_out.low,
                    bar_out.close,
                    bar_out.volume,
                ) == (
                    float(raw_in["o"]),
                    float(raw_in["h"]),
                    float(raw_in["l"]),
                    float(raw_in["c"]),
                    float(raw_in["v"]),
                )
            # Thanksgiving Day-After (2026-11-27) early close = 13:15 EST = 18:15 UTC:
            assert bucket_bounds(expected_hardcoded_1d[3], "1d", root_symbol=root) == (
                _utc_ts(2026, 11, 26, 23, 0),
                _utc_ts(2026, 11, 27, 18, 15),
            )

        # Forming 1d branch: valid 00:00 UTC normalizes at 23:10 UTC, while future non-midnight
        # inside [open_1d_start, open_1d_end) MUST quarantine as future_bar_timestamp.
        form_now = _utc_ts(2026, 12, 14, 23, 10)
        form_open_s = _utc_ts(2026, 12, 14, 23, 0)
        form_open_e = _utc_ts(2026, 12, 15, 22, 0)
        valid_f, valid_q = hist._validate_and_quarantine(
            PaginatedBarsResult(
                raw_bars=[
                    _wire_bar(_utc_ts(2026, 12, 15, 0, 0), 6000.0, 6005.0, 5999.0, 6002.0, 5.0)
                ],
                pages_fetched=1,
                truncated=False,
                provider_gap=False,
                earliest_bar_time=None,
                latest_bar_time=None,
            ),
            source_tf="1d",
            eff_now=form_now,
            eff_root="MES",
            interval_start=form_open_s,
            interval_end=form_open_e,
            live_mode=False,
        )
        assert valid_q == []
        assert len(valid_f) == 1 and valid_f[0].time == _utc_ts(2026, 12, 14, 23, 0)
        assert valid_f[0].is_closed is False

        bad_f, bad_q = hist._validate_and_quarantine(
            PaginatedBarsResult(
                raw_bars=[
                    _wire_bar(_utc_ts(2026, 12, 15, 0, 20), 6000.0, 6005.0, 5999.0, 6002.0, 5.0)
                ],
                pages_fetched=1,
                truncated=False,
                provider_gap=False,
                earliest_bar_time=None,
                latest_bar_time=None,
            ),
            source_tf="1d",
            eff_now=form_now,
            eff_root="MES",
            interval_start=form_open_s,
            interval_end=form_open_e,
            live_mode=False,
        )
        assert bad_f == []
        assert len(bad_q) == 1 and bad_q[0].issue_code == "timestamp_out_of_bounds"

        # Forming 1d UTC-midnight MUST be rejected on live_mode=True and MGC (sim) in BOTH
        # HistoryBackfillService._validate_and_quarantine and LiveFeedService._validate_rest_bars!
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client_f1d:
            auth_f1d = TopstepAuthService(settings, client_f1d)
            await auth_f1d.login("alice", "key-dr003-forming-scope")
            svc_f1d = LiveFeedService(
                settings,
                auth_f1d,
                object(),
                parquet,
                sqlite,
                recovery_timeframes=("1d",),
                scanner_enabled=False,
                clock=lambda: form_now,
            )
            mid_forming_bar = _wire_bar(
                _utc_ts(2026, 12, 15, 0, 0), 6000.0, 6005.0, 5999.0, 6002.0, 5.0
            )
            for excl_cid, excl_root, excl_live in (
                (CID_MES, "MES", True),
                (CID_MGC, "MGC", False),
            ):
                hv, hq = hist._validate_and_quarantine(
                    PaginatedBarsResult(
                        raw_bars=[mid_forming_bar],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    ),
                    source_tf="1d",
                    eff_now=form_now,
                    eff_root=excl_root,
                    interval_start=form_open_s,
                    interval_end=form_open_e,
                    live_mode=excl_live,
                )
                assert hv == [] and len(hq) == 1
                lv, lq = svc_f1d._validate_rest_bars(
                    [mid_forming_bar],
                    key=StorageDatasetKey("topstepx", excl_live, excl_cid, "1d"),
                    tf="1d",
                    eff_now=form_now,
                    eff_root=excl_root,
                    interval_start=form_open_s,
                    interval_end=form_open_e,
                )
                assert lv == [] and len(lq) == 1
            # Already-aligned 1d bar falling on closed holiday (2026-12-24 23:00Z = Xmas) must
            # quarantine as unaligned_bar_timestamp rather than validating as COMPLETE (#11 #6):
            hol_aligned = _utc_ts(2026, 12, 24, 23, 0)
            hv_hol, hq_hol = svc_f1d._validate_rest_bars(
                [_wire_bar(hol_aligned, 6000.0, 6010.0, 5995.0, 6005.0, 10.0)],
                key=StorageDatasetKey("topstepx", False, CID_MES, "1d"),
                tf="1d",
                eff_now=eff_now,
                eff_root="MES",
                interval_start=hol_aligned - 86400,
                interval_end=eff_now,
            )
            assert hv_hol == [] and len(hq_hol) == 1
            assert hq_hol[0].issue_code == "unaligned_bar_timestamp"

        # Closed holiday, Saturday, and non-midnight must quarantine on sim MES.
        bad_bars = [
            _wire_bar(xmas_mid, 6000.0, 6010.0, 5995.0, 6005.0, 10.0),
            _wire_bar(sat_mid, 6000.0, 6010.0, 5995.0, 6005.0, 10.0),
            _wire_bar(non_mid, 6000.0, 6010.0, 5995.0, 6005.0, 10.0),
        ]
        rest_bad = _FakeRestClient(lambda **kw: list(bad_bars))
        hist_bad = HistoryBackfillService(settings, cast(Any, rest_bad), parquet, sqlite)
        bad_res = await hist_bad.sync_and_read_bars(
            contract_id="CON.F.US.MES.M27",
            live=False,
            timeframe="1d",
            start_ts=_utc_ts(2026, 12, 1, 0, 0),
            end_ts=eff_now,
            root_symbol="MES",
            now_utc=eff_now,
        )
        assert bad_res.bars == []
        assert bad_res.quarantined_count == 3

        # live_mode=True (MES) and MGC (sim & live) MUST NOT convert UTC-midnight bars.
        rest_excl = _FakeRestClient(
            lambda **kw: [_wire_bar(est_mid, 6000.0, 6010.0, 5995.0, 6005.0, 10.0)]
        )
        hist_excl = HistoryBackfillService(settings, cast(Any, rest_excl), parquet, sqlite)
        for cid, root, live_flag in (
            (CID_MES, "MES", True),
            (CID_MGC, "MGC", False),
            (CID_MGC, "MGC", True),
        ):
            excl_res = await hist_excl.sync_and_read_bars(
                contract_id=cid,
                live=live_flag,
                timeframe="1d",
                start_ts=_utc_ts(2026, 12, 1, 0, 0),
                end_ts=eff_now,
                root_symbol=root,
                now_utc=eff_now,
            )
            assert excl_res.bars == []
            assert excl_res.quarantined_count == 1
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr003_persistent_1d_conflict_quarantine_across_3_bars(
    tmp_path: Path,
) -> None:
    """Contract: Identical duplicate 1d bars across page overlaps deduplicate safely;
    conflicting OHLCV payloads mapping to the same norm_open evict the prior bar,
    quarantine both, and permanently block a 3rd bar for that norm_open.

    Defect caught: Admitting conflicting duplicate 1d bars or allowing a 3rd bar to
    re-admit a conflicted norm_open.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite)

    try:
        eff_now = _utc_ts(2026, 12, 20, 0, 0)
        est_mid = _utc_ts(2026, 12, 15, 0, 0)
        est_open = bucket_open_utc(est_mid, "1d")
        est_mid_2 = _utc_ts(2026, 12, 16, 0, 0)
        est_open_2 = bucket_open_utc(est_mid_2, "1d")

        # Identical overlap deduplicates cleanly
        rest_dedup = _FakeRestClient(
            lambda **kw: [
                _wire_bar(est_open_2, 6100.0, 6110.0, 6095.0, 6105.0, 50.0),
                _wire_bar(est_mid_2, 6100.0, 6110.0, 6095.0, 6105.0, 50.0),
            ]
        )
        hist_dedup = HistoryBackfillService(settings, cast(Any, rest_dedup), parquet, sqlite)
        d_res = await hist_dedup.sync_and_read_bars(
            contract_id=CID_MES,
            live=False,
            timeframe="1d",
            start_ts=_utc_ts(2026, 12, 1, 0, 0),
            end_ts=eff_now,
            root_symbol="MES",
            now_utc=eff_now,
        )
        assert d_res.quarantined_count == 0
        assert len(d_res.bars) == 1 and d_res.bars[0].time == est_open_2

        # 3-bar conflict for est_open: bar1 (accepted) -> bar2 (diff close) -> bar3 (dup of bar1)
        rest_conflict = _FakeRestClient(
            lambda **kw: [
                _wire_bar(est_open, 6000.0, 6010.0, 5995.0, 6005.0, 100.0),
                _wire_bar(est_mid, 6000.0, 6010.0, 5995.0, 6008.0, 100.0),
                _wire_bar(est_open, 6000.0, 6010.0, 5995.0, 6005.0, 100.0),
            ]
        )
        hist_conflict = HistoryBackfillService(
            settings, cast(Any, rest_conflict), parquet, sqlite
        )
        c_res = await hist_conflict.sync_and_read_bars(
            contract_id="CON.F.US.MES.M27",
            live=False,
            timeframe="1d",
            start_ts=_utc_ts(2026, 12, 1, 0, 0),
            end_ts=eff_now,
            root_symbol="MES",
            now_utc=eff_now,
        )
        assert c_res.bars == []
        assert c_res.quarantined_count == 3
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr004_versioned_open_bucket_self_heal_and_inter_step_crash(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Open-bucket retirement verifies immutable snapshot S (entry_seq,
    CORRUPTED id/fence_seq, startup_fence_ids) and executes journal -> CORRUPTED ->
    startup_pending_fences strictly in order; same-ID entry_seq bump or newer CORRUPTED
    interval aborts; inter-step crashes preserve 422 barriers.

    Defect caught: Unversioned deletion clearing a newly bumped same-ID journal intent or
    deleting an unverified future CORRUPTED interval.
    """
    day_open = _et_ts(2026, 12, 14, 18, 0, 0)
    day_close = _et_ts(2026, 12, 15, 17, 0, 0)
    t_rec = _et_ts(2026, 12, 15, 9, 0, 0)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")

    try:
        # 1) Exact target interval + id/fence_seq gating on clear_unclosed_corrupted_coverage:
        iv1_end = day_open + 1800
        iv2_start = day_open + 3600
        t_rec_open = day_open + 600
        await sqlite.record_coverage(key_1d, day_open, iv1_end, status="CORRUPTED", fence_seq=5)
        await sqlite.record_coverage(key_1d, iv2_start, day_close, status="CORRUPTED", fence_seq=6)
        sig = inspect.signature(sqlite.clear_unclosed_corrupted_coverage)
        assert "target_start_ts" in sig.parameters
        cov_rows = await sqlite.get_coverage_intervals(key_1d)
        iv1_row = next(r for r in cov_rows if r.start_ts == day_open)
        assert getattr(iv1_row, "id", 0) > 0
        assert getattr(iv1_row, "fence_seq", 0) == 5

        await sqlite.record_coverage(key_1d, day_open, iv1_end, status="CORRUPTED", fence_seq=9)
        with pytest.raises(PairedRepairAbortedError):
            await sqlite.clear_unclosed_corrupted_coverage(
                key_1d,
                closed_end_ts=day_open,
                now_utc=t_rec_open,
                target_start_ts=day_open,
                target_end_ts=iv1_end,
                expected_max_id=iv1_row.id,
                expected_max_fence_seq=5,
            )

        cov_rows2 = await sqlite.get_coverage_intervals(key_1d)
        iv1_new = next(r for r in cov_rows2 if r.start_ts == day_open)
        retired = await sqlite.clear_unclosed_corrupted_coverage(
            key_1d,
            closed_end_ts=day_open,
            now_utc=t_rec_open,
            target_start_ts=day_open,
            target_end_ts=iv1_end,
            expected_max_id=iv1_new.id,
            expected_max_fence_seq=iv1_new.fence_seq,
        )
        assert retired == [(day_open, iv1_end)]
        rem_cov = await sqlite.get_coverage_intervals(key_1d)
        assert [(r.start_ts, r.end_ts) for r in rem_cov if r.status == "CORRUPTED"] == [
            (iv2_start, day_close)
        ]

        # 2) Same-ID entry_seq bump during recovery aborts Steps 1-3 -> 422 barrier stays intact.
        await sqlite.record_coverage(key_1m, day_open, day_open + 60, status="COMPLETE")
        await parquet.upsert_bars(
            key_1m,
            [OHLCVBar(day_open, 6000.0, 6002.0, 5999.0, 6001.0, 5.0, is_closed=True)],
            root_symbol="MES",
            now_utc=day_open + 60,
        )
        await sqlite.upsert_watermark(key_1m, day_open)
        open_1m_s = t_rec - (t_rec % 60)
        open_1m_e = open_1m_s + 60
        await sqlite.record_coverage(
            key_1m, open_1m_s, open_1m_e, status="CORRUPTED", fence_seq=10
        )
        await sqlite.add_startup_pending_fences(
            key_1m, [(open_1m_s, open_1m_e, "journal_close_intent")]
        )
        j_path = Path(settings.data_dir) / "close_intent_journal.json"
        j_path.parent.mkdir(parents=True, exist_ok=True)
        eid_same = LiveFeedService._journal_entry_id(key_1m, open_1m_s, open_1m_e)
        j_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "entries": {
                        eid_same: {
                            "provider": "topstepx",
                            "contract_id": CID_MES,
                            "live_mode": False,
                            "timeframe": "1m",
                            "interval_start": open_1m_s,
                            "interval_end": open_1m_e,
                            "root_symbol": "MES",
                            "created_at_utc": open_1m_s,
                        }
                    },
                }
            ),
            encoding="utf-8",
        )

        class _Clean1mRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                tf = str(kw["timeframe"])
                step = timeframe_seconds(tf)
                cursor = first_bucket_open_at_or_after(s_ts, tf)
                bars = []
                while cursor + step <= e_ts:
                    b_s, b_e = bucket_bounds(cursor, tf, root_symbol="MES")
                    if b_e <= e_ts and has_open_session_in_range(b_s, b_e, root_symbol="MES"):
                        bars.append(_wire_bar(b_s, 6000.0, 6002.0, 5999.0, 6001.0, 5.0))
                    cursor = b_e if b_e > cursor else cursor + step
                return type(
                    "R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False}
                )()

        hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr004-selfheal")
            svc = LiveFeedService(
                settings,
                auth,
                _Clean1mRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_rec,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.run_startup_integrity_barrier(now_utc=t_rec)

            # Bump entry_seq on SAME eid during recovery before open-bucket retirement runs.
            bumped = [False]
            orig_get_fences = sqlite.get_startup_pending_fences

            async def _bump_mid_recovery(*args: Any, **kwargs: Any) -> Any:
                res = await orig_get_fences(*args, **kwargs)
                if not bumped[0] and kwargs.get("key") == key_1m:
                    bumped[0] = True
                    with svc._journal_io_lock:
                        if eid_same in svc._journal_entries:
                            svc._journal_entries[eid_same]["entry_seq"] = 99
                return res

            monkeypatch.setattr(sqlite, "get_startup_pending_fences", _bump_mid_recovery)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_rec)

            assert any(
                r.status == "CORRUPTED" and r.start_ts == open_1m_s
                for r in await sqlite.get_coverage_intervals(key_1m)
            )
            assert any(
                f.start_ts == open_1m_s
                for f in await sqlite.get_startup_pending_fences(key=key_1m)
            )
            ctx_kwargs: dict[str, Any] = {
                "parquet_store": parquet,
                "sqlite_store": sqlite,
                "command_service": CommandService(sqlite),
                "coordinator": coord,
                "journal_fence_state_provider": svc.get_journal_fence_state,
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

            # 3) Inter-step crash boundary (Step 1 retires journal, Step 2 fails) -> 422 persists.
            monkeypatch.setattr(sqlite, "get_startup_pending_fences", orig_get_fences)
            orig_clear_unclosed = sqlite.clear_unclosed_corrupted_coverage

            async def _crash_step2(*args: Any, **kwargs: Any) -> Any:
                raise RuntimeError("crash between Step 1 and Step 2")

            monkeypatch.setattr(sqlite, "clear_unclosed_corrupted_coverage", _crash_step2)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_rec)
            assert svc._contracts[CID_MES].state == "DEGRADED"
            # Journal was deleted in Step 1, yet SQLite CORRUPTED & startup_pending_fence remain:
            assert not svc._journal_entries_for_stream(key_1m)
            j_after_step1 = Path(settings.data_dir) / "close_intent_journal.json"
            if j_after_step1.exists():
                j_data_step1 = json.loads(j_after_step1.read_text(encoding="utf-8"))
                assert not [
                    e
                    for e in j_data_step1.get("entries", {}).values()
                    if e.get("contract_id") == CID_MES and e.get("timeframe") == "1m"
                ]
            assert any(
                r.status == "CORRUPTED" and r.start_ts == open_1m_s
                for r in await sqlite.get_coverage_intervals(key_1m)
            )
            assert any(
                f.start_ts == open_1m_s
                for f in await sqlite.get_startup_pending_fences(key=key_1m)
            )
            with pytest.raises(DataQualityError):
                await ctx_svc.list_indicators(pane_id="pane-1")

            # 4) Full clean LiveFeedService open-bucket self-heal with TWO future-ending
            # CORRUPTED rows: [open_1m_s, open_1m_e) and [future_1m_s, future_1m_e) (> t_rec).
            # ONLY the current open bucket clears; future-starting row MUST stay untouched!
            monkeypatch.setattr(sqlite, "clear_unclosed_corrupted_coverage", orig_clear_unclosed)
            future_1m_s = open_1m_e + 60
            future_1m_e = future_1m_s + 60
            await sqlite.record_coverage(
                key_1m, future_1m_s, future_1m_e, status="CORRUPTED", fence_seq=11
            )
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_rec)
            cov_after_open_heal = await sqlite.get_coverage_intervals(key_1m)
            corrupted_spans_after = [
                (r.start_ts, r.end_ts)
                for r in cov_after_open_heal
                if r.status == "CORRUPTED"
            ]
            assert (open_1m_s, open_1m_e) not in corrupted_spans_after
            assert (future_1m_s, future_1m_e) in corrupted_spans_after
            assert not any(
                f.start_ts == open_1m_s
                for f in await sqlite.get_startup_pending_fences(key=key_1m)
            )
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr004_active_repair_lock_and_bounded_abandoned_reclaim(
    tmp_path: Path,
) -> None:
    """Contract: Active repair holding _active_repair_lock is never reclaimed; abandoned
    repair_in_progress rows reclaim via exact SQLite predicate leaving status='CORRUPTED'
    intact; bounded scheduler processes <= MAX_ABANDONED_REPAIRS_PER_PASS=2 spans per
    pass without starving repairable spans and routes old 1d CORRUPTED spans to bounded
    1d REST backfill.

    Defect caught: Reclaiming active repairs, leaving orphan repair_in_progress rows
    invisible/stuck forever, or failing to heal historical 1d CORRUPTED spans older than
    1m's covered_start_utc.
    """
    t_now = _et_ts(2026, 12, 16, 10, 0, 0)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")

    try:
        d_recent_end, _ = bucket_bounds(t_now, "1d", root_symbol="MES")
        # Seed a recent 1d abandoned_repair_reclaimed span INSIDE 1m COMPLETE coverage
        # (heals from 1m bars via _repair_abandoned_span_from_source, NOT 1d REST)
        # alongside old 1d spans outside 1m coverage (which fall back to bounded 1d REST).
        d_prev_s = _et_ts(2026, 12, 14, 18, 0, 0)
        _, d_prev_e = bucket_bounds(d_prev_s, "1d", root_symbol="MES")
        m1_bars = [
            OHLCVBar(ts, 6000.0, 6002.0, 5999.0, 6001.0, 5.0, is_closed=True)
            for ts in range(d_prev_s, t_now - 60, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        await parquet.upsert_bars(key_1m, m1_bars, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_1m, d_prev_s, t_now - 60, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_now - 120)

        old_days = [
            _et_ts(2026, 12, 1, 18, 0, 0),
            _et_ts(2026, 12, 2, 18, 0, 0),
            _et_ts(2026, 12, 3, 18, 0, 0),
            _et_ts(2026, 12, 6, 18, 0, 0),
        ]
        unrepairable_set = {old_days[0], old_days[1]}
        for d_s in old_days:
            _, d_e = bucket_bounds(d_s, "1d", root_symbol="MES")
            await sqlite.begin_paired_repair(key_1d, d_s, d_e)
        await sqlite.upsert_watermark(key_1d, d_recent_end - 86400)

        rest_1d_calls: list[tuple[int, int]] = []

        class _Selective1dRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> Any:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                if tf == "1d":
                    rest_1d_calls.append((s_ts, e_ts))
                if tf == "1d" and any(u in range(s_ts, e_ts) for u in unrepairable_set):
                    raise RuntimeError("upstream historical 1d outage")
                step = timeframe_seconds(tf)
                cursor = first_bucket_open_at_or_after(s_ts, tf)
                bars = []
                while cursor < e_ts:
                    b_s, b_e = bucket_bounds(cursor, tf, root_symbol="MES")
                    if b_e <= e_ts and has_open_session_in_range(b_s, b_e, root_symbol="MES"):
                        bars.append(_wire_bar(b_s, 6000.0, 6005.0, 5995.0, 6002.0, 100.0))
                    cursor = b_e if b_e > cursor else cursor + step
                return type(
                    "R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False}
                )()

        hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr004-reclaim")
            svc = LiveFeedService(
                settings,
                auth,
                _Selective1dRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)

            # Pass 1: reclaims abandoned repair_in_progress rows (leaving CORRUPTED intact),
            # processes max 2 spans (unrepairable pair), puts them in cooldown.
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            cov_p1 = await sqlite.get_coverage_intervals(key_1d)
            for u_s in unrepairable_set:
                row = next(r for r in cov_p1 if r.start_ts == u_s)
                assert row.status == "CORRUPTED"
                assert row.repair_reason == "abandoned_repair_reclaimed"
            assert any(
                r.start_ts in {old_days[2], old_days[3]} and r.status == "CORRUPTED"
                for r in cov_p1
            )

            # Pass 2: skips cooldown spans and heals the 2 repairable historical 1d spans!
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            cov_p2 = await sqlite.get_coverage_intervals(key_1d)
            for rep_s in (old_days[2], old_days[3]):
                assert any(
                    r.status == "COMPLETE" and r.start_ts <= rep_s < r.end_ts for r in cov_p2
                )
            assert svc._contracts[CID_MES].state == "DEGRADED"

            # Active repair protection via real claim_active_repair + begin_paired_repair + release:
            active_s = _et_ts(2026, 12, 7, 18, 0, 0)
            _, active_e = bucket_bounds(active_s, "1d", root_symbol="MES")
            sqlite.claim_active_repair(key_1d)
            active_fence = await sqlite.begin_paired_repair(key_1d, active_s, active_e)
            sqlite.register_active_repair_fence(active_fence)
            assert await sqlite.abort_abandoned_paired_repair(key_1d, active_fence) is False
            sqlite.release_active_repair(key_1d, active_fence)
            assert await sqlite.abort_abandoned_paired_repair(key_1d, active_fence) is True

            # Recent 1d abandoned span inside 1m COMPLETE coverage rebuilds cleanly from 1m bars
            # via _repair_abandoned_span_from_source (not 1d REST):
            rest_1d_calls.clear()
            await sqlite.record_coverage(
                key_1d,
                d_prev_s,
                d_prev_e,
                status="CORRUPTED",
                repair_reason="abandoned_repair_reclaimed",
            )
            await svc._run_bounded_abandoned_repairs_for_contract(
                c_state=svc._contracts[CID_MES],
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=svc._contracts[CID_MES].generation,
            )
            cov_after_1m_rebuild = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= d_prev_s and r.end_ts >= d_prev_e
                for r in cov_after_1m_rebuild
            )
            assert not any(
                s <= d_prev_s and e >= d_prev_e for s, e in rest_1d_calls
            )

            # Empty REST response on abandoned CORRUPTED span keeps status=CORRUPTED (NOT
            # PROVIDER_GAP), and partial 1m source-resample marks ONLY recovered Day 1 COMPLETE
            # while leaving missing Day 2 CORRUPTED!
            empty_s = _et_ts(2026, 12, 8, 18, 0, 0)
            _, empty_e = bucket_bounds(empty_s, "1d", root_symbol="MES")
            await sqlite.record_coverage(
                key_1d,
                empty_s,
                empty_e,
                status="CORRUPTED",
                repair_reason="abandoned_repair_reclaimed",
            )
            orig_rest_ref = svc._rest
            svc._rest = _FakeRestClient(lambda **kw: [])
            try:
                ok_empty = await svc._repair_abandoned_span_via_rest(
                    c_state=svc._contracts[CID_MES],
                    key=key_1d,
                    tf="1d",
                    span_s=empty_s,
                    span_e=empty_e,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=svc._contracts[CID_MES].generation,
                )
                assert ok_empty is False
                cov_empty = await sqlite.get_coverage_intervals(key_1d)
                empty_row = next(r for r in cov_empty if r.start_ts == empty_s)
                assert empty_row.status == "CORRUPTED"
                assert empty_row.repair_reason == "abandoned_repair_reclaimed"
            finally:
                svc._rest = orig_rest_ref

            # Partial 2-day abandoned source resample: delete Day 1 1m Parquet bars (via
            # begin_paired_repair -> delete_bars_in_ranges -> commit_paired_repair so 1m coverage
            # stays COMPLETE while Day 1 1m bars are missing) and leave Day 2 1m bars intact ->
            # Day 2 commits COMPLETE and Day 1 stays CORRUPTED!
            d_miss_s = _et_ts(2026, 12, 13, 18, 0, 0)
            _, d_miss_e = bucket_bounds(d_miss_s, "1d", root_symbol="MES")
            f_1m = await sqlite.begin_paired_repair(key_1m, d_miss_s, d_miss_e)
            await parquet.delete_bars_in_ranges(key_1m, [(d_miss_s, d_miss_e)], root_symbol="MES")
            assert await sqlite.commit_paired_repair(
                key_1m,
                d_miss_s,
                d_miss_e,
                fence_seq=f_1m,
                parquet_write=None,
            ) is True
            await sqlite.record_coverage(
                key_1d,
                d_miss_s,
                d_prev_e,
                status="CORRUPTED",
                repair_reason="abandoned_repair_reclaimed",
            )
            ok_partial_src = await svc._repair_abandoned_span_from_source(
                c_state=svc._contracts[CID_MES],
                key=key_1d,
                tf="1d",
                src_tf="1m",
                span_s=d_miss_s,
                span_e=d_prev_e,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=svc._contracts[CID_MES].generation,
            )
            assert ok_partial_src is False
            cov_partial_src = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= d_prev_s and r.end_ts >= d_prev_e
                for r in cov_partial_src
            )
            assert any(
                r.status == "CORRUPTED" and r.start_ts <= d_miss_s < d_miss_e <= r.end_ts
                for r in cov_partial_src
            )
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_dr004_epoch_bound_single_flight_and_4_exit_publication_fence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Single-flight keys for BOTH forming and dedicated MTF bind admission_epoch,
    carry producer_epoch to every waiter, and enforce _verify_publication_fence at ALL 4
    exits (forming, MTF, preview, apply), raising DataQualityError (422) on epoch drift.

    Defect caught: Late waiter at epoch 7 joining epoch-5 single-flight task across an
    intent creation+retirement transition, or stale-epoch computation returning 200.
    """
    t_base = _et_ts(2026, 12, 14, 18, 0, 0)
    t_now = t_base + 120
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")

    try:
        bars = [
            OHLCVBar(t_base, 6000.0, 6005.0, 5995.0, 6002.0, 10.0, is_closed=True),
            OHLCVBar(t_base + 60, 6002.0, 6006.0, 6000.0, 6004.0, 10.0, is_closed=True),
        ]
        await parquet.upsert_bars(key_1m, bars, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_1m, t_base, t_base + 120, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_base + 60)

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-dr004-epoch")
            svc = LiveFeedService(
                settings,
                auth,
                object(),
                parquet,
                sqlite,
                coordinator=coord,
                recovery_timeframes=("1m",),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            ctx_kwargs: dict[str, Any] = {
                "parquet_store": parquet,
                "sqlite_store": sqlite,
                "command_service": CommandService(sqlite),
                "coordinator": coord,
                "storage_unhealthy_provider": lambda: svc.is_storage_unhealthy,
                "journal_fence_state_provider": svc.get_journal_fence_state,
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
            rule_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-epoch-probe",
                "name": "Trend Magic Epoch Probe",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "mtf_timeframes": ["1m"],
                    "show_mtf_table": True,
                },
            }
            val_res = await ctx_svc.validate_indicator(tier="rule_spec", rule_spec=rule_spec)
            prev_res = await ctx_svc.run_indicator_preview(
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
                preview_token=prev_res["preview_token"],
            )

            async def _flip_journal_epoch() -> None:
                jids = await svc._journal_merge_entries(
                    key_1m, [(t_base + 120, t_base + 180)], root_symbol="MES"
                )
                await svc._journal_retire_entries(jids)

            # 1) Forming single-flight isolation across epoch transition:
            eval_calls_forming = 0
            gate_forming = asyncio.Event()
            started_forming = asyncio.Event()
            orig_eval_records = ctx_svc._evaluate_indicator_records

            async def _gated_eval_records(*args: Any, **kwargs: Any) -> Any:
                nonlocal eval_calls_forming
                eval_calls_forming += 1
                if eval_calls_forming == 1:
                    started_forming.set()
                    await gate_forming.wait()
                return await orig_eval_records(*args, **kwargs)

            monkeypatch.setattr(ctx_svc, "_evaluate_indicator_records", _gated_eval_records)
            task_a = asyncio.create_task(
                ctx_svc.list_indicators(pane_id="pane-1", trigger="forming")
            )
            await asyncio.wait_for(started_forming.wait(), timeout=2.0)
            await _flip_journal_epoch()
            task_b = asyncio.create_task(
                ctx_svc.list_indicators(pane_id="pane-1", trigger="forming")
            )
            res_b = await asyncio.wait_for(task_b, timeout=2.0)
            assert res_b["pane_id"] == "pane-1"
            assert eval_calls_forming == 2
            gate_forming.set()
            with pytest.raises(DataQualityError):
                await task_a

            # 2) Dedicated MTF single-flight isolation across epoch transition:
            eval_calls_mtf = 0
            gate_mtf = asyncio.Event()
            started_mtf = asyncio.Event()
            orig_eval_mtf = ctx_svc._evaluate_mtf_tables_only

            async def _gated_eval_mtf(*args: Any, **kwargs: Any) -> Any:
                nonlocal eval_calls_mtf
                eval_calls_mtf += 1
                if eval_calls_mtf == 1:
                    started_mtf.set()
                    await gate_mtf.wait()
                return await orig_eval_mtf(*args, **kwargs)

            monkeypatch.setattr(ctx_svc, "_evaluate_mtf_tables_only", _gated_eval_mtf)
            mtf_a = asyncio.create_task(ctx_svc.get_mtf_table(pane_id="pane-1"))
            await asyncio.wait_for(started_mtf.wait(), timeout=2.0)
            await _flip_journal_epoch()
            mtf_b = asyncio.create_task(ctx_svc.get_mtf_table(pane_id="pane-1"))
            res_mtf_b = await asyncio.wait_for(mtf_b, timeout=2.0)
            assert res_mtf_b["pane_id"] == "pane-1"
            assert eval_calls_mtf == 2
            gate_mtf.set()
            with pytest.raises(DataQualityError):
                await mtf_a

            # 3) Preview & Apply exits enforce _verify_publication_fence on epoch drift:
            gate_eval = asyncio.Event()
            started_eval = asyncio.Event()
            orig_eval_rule = ctx_svc._evaluate_rule_spec_for_pane

            async def _gated_rule_eval(*args: Any, **kwargs: Any) -> Any:
                started_eval.set()
                await gate_eval.wait()
                return await orig_eval_rule(*args, **kwargs)

            monkeypatch.setattr(ctx_svc, "_evaluate_rule_spec_for_pane", _gated_rule_eval)
            prev_task = asyncio.create_task(
                ctx_svc.run_indicator_preview(
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=rule_spec,
                    spec_digest=val_res["spec_digest"],
                )
            )
            await asyncio.wait_for(started_eval.wait(), timeout=2.0)
            await _flip_journal_epoch()
            gate_eval.set()
            with pytest.raises(DataQualityError):
                await prev_task

            gate_eval.clear()
            started_eval.clear()
            apply_task = asyncio.create_task(
                ctx_svc.apply_indicator(
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=rule_spec,
                    spec_digest=val_res["spec_digest"],
                    preview_token=prev_res["preview_token"],
                )
            )
            await asyncio.wait_for(started_eval.wait(), timeout=2.0)
            await _flip_journal_epoch()
            gate_eval.set()
            with pytest.raises(DataQualityError):
                await apply_task

            # 4) apply_indicator post-persist rollback when epoch drifts after DB upsert:
            monkeypatch.setattr(ctx_svc, "_evaluate_rule_spec_for_pane", orig_eval_rule)
            rb_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-epoch-rollback",
                "name": "Trend Magic Rollback Probe",
                "mode": "live_indicator",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "mtf_timeframes": ["1m"],
                    "show_mtf_table": True,
                },
            }
            val_rb = await ctx_svc.validate_indicator(tier="rule_spec", rule_spec=rb_spec)
            prev_rb = await ctx_svc.run_indicator_preview(
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=rb_spec,
                spec_digest=val_rb["spec_digest"],
            )
            orig_upsert_ind = sqlite.upsert_agent_indicator

            async def _flip_after_persist(*args: Any, **kwargs: Any) -> Any:
                res = await orig_upsert_ind(*args, **kwargs)
                await _flip_journal_epoch()
                return res

            monkeypatch.setattr(sqlite, "upsert_agent_indicator", _flip_after_persist)
            ws_before_rb = ctx_svc._workspaces["default"]
            rev_before_rb = ws_before_rb.context_revision
            mem_inds_before = set(ws_before_rb.active_indicators.get("pane-1", {}).keys())
            with pytest.raises(DataQualityError):
                await ctx_svc.apply_indicator(
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=rb_spec,
                    spec_digest=val_rb["spec_digest"],
                    preview_token=prev_rb["preview_token"],
                )
            assert ws_before_rb.context_revision == rev_before_rb
            assert set(ws_before_rb.active_indicators.get("pane-1", {}).keys()) == mem_inds_before
            persisted_inds = await sqlite.list_agent_indicators("default")
            assert all(ind.get("indicator_id") != "tm-epoch-rollback" for ind in persisted_inds)

            # 5) one_off_draw empty drawing_candidates verifies publication fence (#17 #4):
            draw_spec = {
                "spec_version": "1.0",
                "indicator_id": "tm-draw-empty-fence",
                "name": "One-off Draw Empty Candidates Fence",
                "mode": "one_off_draw",
                "confirmation_timing": "on_bar_close",
                "repaint_allowed": False,
                "detection_rule": {
                    "kind": "trend_magic",
                    "mtf_timeframes": ["1m"],
                    "show_mtf_table": False,
                },
            }
            val_draw = await ctx_svc.validate_indicator(tier="rule_spec", rule_spec=draw_spec)
            prev_draw = await ctx_svc.run_indicator_preview(
                pane_id="pane-1",
                tier="rule_spec",
                rule_spec=draw_spec,
                spec_digest=val_draw["spec_digest"],
            )

            async def _empty_draw_eval(**_kw: Any) -> tuple[dict[str, Any], dict[str, Any]]:
                await _flip_journal_epoch()
                return ({"drawing_candidates": []}, {})

            monkeypatch.setattr(ctx_svc, "_evaluate_rule_spec_for_pane", _empty_draw_eval)
            with pytest.raises(DataQualityError):
                await ctx_svc.apply_indicator(
                    pane_id="pane-1",
                    tier="rule_spec",
                    rule_spec=draw_spec,
                    spec_digest=val_draw["spec_digest"],
                    preview_token=prev_draw["preview_token"],
                    expected_revision=ws_before_rb.context_revision,
                )
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_packet2b_historical_1d_quarantine_repaired_and_ineligible_preserved(
    tmp_path: Path,
) -> None:
    """Contract: Bounded abandoned repair selects historical 1d CORRUPTED
    (repair_reason='quarantine') rows on topstepx sim MES/MNQ/MYM older than 1m
    coverage (respecting MAX_ABANDONED_REPAIRS_PER_PASS=2, rotating cursor, and
    history_max_lookback_days), normalizes UTC-midnight bars to Globex 18:00 ET
    COMPLETE, and converges to LIVE; MGC, live_mode=True, and empty REST remain
    fail-closed CORRUPTED (DEGRADED).

    Defect caught: Skipping 1d repair_reason='quarantine' rows in
    _run_bounded_abandoned_repairs_for_contract leaving sim contracts stuck DEGRADED,
    or admitting ineligible MGC/live_mode=True/empty REST responses.
    """
    t_now = _et_ts(2026, 12, 17, 10, 0, 0)
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    try:
        d_1m_s = _et_ts(2026, 12, 15, 18, 0, 0)
        _, d_1m_e = bucket_bounds(d_1m_s, "1d", root_symbol="MES")
        key_1m_mes = StorageDatasetKey("topstepx", False, CID_MES, "1m")
        key_1d_mes = StorageDatasetKey("topstepx", False, CID_MES, "1d")

        m1_bars = [
            OHLCVBar(ts, 6000.0, 6002.0, 5999.0, 6001.0, 5.0, is_closed=True)
            for ts in range(d_1m_s, t_now - 60, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        await parquet.upsert_bars(key_1m_mes, m1_bars, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_1m_mes, d_1m_s, t_now - 60, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m_mes, t_now - 120)
        await parquet.upsert_bars(
            key_1d_mes,
            [OHLCVBar(d_1m_s, 6000.0, 6005.0, 5995.0, 6002.0, 100.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_1d_mes, d_1m_s, d_1m_e, status="COMPLETE")
        await sqlite.upsert_watermark(key_1d_mes, d_1m_s)

        hist_days = [
            (_et_ts(2026, 12, 1, 18, 0, 0), _utc_ts(2026, 12, 2, 0, 0), 5910.0),
            (_et_ts(2026, 12, 2, 18, 0, 0), _utc_ts(2026, 12, 3, 0, 0), 5920.0),
            (_et_ts(2026, 12, 3, 18, 0, 0), _utc_ts(2026, 12, 4, 0, 0), 5930.0),
        ]
        mid_by_open = {d_s: (mid_ts, px) for d_s, mid_ts, px in hist_days}
        for d_s, _mid_ts, _px in hist_days:
            _, d_e = bucket_bounds(d_s, "1d", root_symbol="MES")
            await sqlite.commit_quarantine_rule_a(
                key_1d_mes,
                d_s,
                d_e,
                quarantined_count=1,
                repair_reason="quarantine",
            )

        empty_mode = False

        class _Historical1dRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                if empty_mode:
                    return PaginatedBarsResult(
                        raw_bars=[],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                root = str(kw.get("root_symbol") or "MES")
                bars: list[dict[str, Any]] = []
                if tf == "1d":
                    cursor = first_bucket_open_at_or_after(s_ts, "1d")
                    while cursor < e_ts:
                        b_s, b_e = bucket_bounds(cursor, "1d", root_symbol=root)
                        if b_e <= e_ts and has_open_session_in_range(b_s, b_e, root_symbol=root):
                            if b_s in mid_by_open:
                                mid_ts, px = mid_by_open[b_s]
                            else:
                                # Trade-date UTC midnight for session [b_s, b_e)
                                mid_ts = (b_e // 86400) * 86400
                                px = 6000.0
                            bars.append(_wire_bar(mid_ts, px, px + 5.0, px - 5.0, px + 2.0, 120.0))
                        cursor = b_e if b_e > cursor else cursor + 86400
                else:
                    cursor = first_bucket_open_at_or_after(s_ts, tf)
                    step = timeframe_seconds(tf)
                    while cursor < e_ts:
                        b_s, b_e = bucket_bounds(cursor, tf, root_symbol=root)
                        if b_e <= e_ts and has_open_session_in_range(b_s, b_e, root_symbol=root):
                            bars.append(_wire_bar(b_s, 6000.0, 6002.0, 5999.0, 6001.0, 5.0))
                        cursor = b_e if b_e > cursor else cursor + step
                return PaginatedBarsResult(
                    raw_bars=bars,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-packet2b-1d-quarantine")
            svc = LiveFeedService(
                settings,
                auth,
                _Historical1dRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)

            # Pass 1: bounded MAX_ABANDONED_REPAIRS_PER_PASS=2 heals 2 of 3 quarantine rows.
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            cov_p1 = await sqlite.get_coverage_intervals(key_1d_mes)
            corrupted_p1 = [r for r in cov_p1 if r.status == "CORRUPTED"]
            assert len(corrupted_p1) == 1
            assert svc._contracts[CID_MES].state == "DEGRADED"

            # Pass 2: heals the 3rd quarantine row via rotating cursor -> LIVE!
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            cov_p2 = await sqlite.get_coverage_intervals(key_1d_mes)
            assert not any(r.status == "CORRUPTED" for r in cov_p2)
            for d_s, _mid_ts, px in hist_days:
                _, d_e = bucket_bounds(d_s, "1d", root_symbol="MES")
                assert any(
                    r.status == "COMPLETE"
                    and r.quarantined_count == 0
                    and r.start_ts <= d_s
                    and r.end_ts >= d_e
                    for r in cov_p2
                )
                persisted = await parquet.read_bars(
                    key_1d_mes, start_ts=d_s, end_ts=d_e, include_provisional=False
                )
                assert len(persisted) == 1
                assert persisted[0].time == d_s
                assert persisted[0].close == px + 2.0
            assert svc._contracts[CID_MES].state == "LIVE"

            # Eligible sim MES with empty REST ([]) stays fail-closed CORRUPTED (DEGRADED).
            empty_s = _et_ts(2026, 11, 30, 18, 0, 0)
            _, empty_e = bucket_bounds(empty_s, "1d", root_symbol="MES")
            await sqlite.commit_quarantine_rule_a(
                key_1d_mes, empty_s, empty_e, quarantined_count=1, repair_reason="quarantine"
            )
            empty_mode = True
            try:
                await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)
            finally:
                empty_mode = False
            cov_empty = await sqlite.get_coverage_intervals(key_1d_mes)
            assert any(
                r.status == "CORRUPTED" and r.start_ts <= empty_s < empty_e <= r.end_ts
                for r in cov_empty
            )
            assert svc._contracts[CID_MES].state == "DEGRADED"

            # Lookback clamp: a quarantine row older than history_max_lookback_days (180d)
            # is clamped out of repair candidates (span_e <= min_allowed_ts) and not queried.
            ancient_s = _et_ts(2026, 6, 1, 18, 0, 0)
            _, ancient_e = bucket_bounds(ancient_s, "1d", root_symbol="MES")
            await sqlite.commit_quarantine_rule_a(
                key_1d_mes, ancient_s, ancient_e, quarantined_count=1, repair_reason="quarantine"
            )
            cov_before_clamp = await sqlite.get_coverage_intervals(key_1d_mes)
            assert any(
                r.status == "CORRUPTED" and r.start_ts == ancient_s for r in cov_before_clamp
            )
            # Clear empty_s so only ancient_s remains, verify _run_bounded_abandoned_repairs
            # leaves ancient_s CORRUPTED without attempting REST on it.
            await sqlite.record_coverage(key_1d_mes, empty_s, empty_e, status="COMPLETE")
            still_corrupted = await svc._run_bounded_abandoned_repairs_for_contract(
                svc._contracts[CID_MES],
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=svc._contracts[CID_MES].generation,
            )
            assert still_corrupted is True
            cov_after_clamp = await sqlite.get_coverage_intervals(key_1d_mes)
            assert any(
                r.status == "CORRUPTED"
                and r.repair_reason == "quarantine"
                and r.start_ts == ancient_s
                for r in cov_after_clamp
            )

            # Verify MNQ (EDT session) and MYM (Thanksgiving early-close) sim 1d quarantine
            # rows also heal to COMPLETE via DR-003 normalization.
            for elig_cid, elig_root, elig_s, elig_mid in (
                (CID_MNQ, "MNQ", _et_ts(2026, 10, 19, 18, 0, 0), _utc_ts(2026, 10, 20, 0, 0)),
                (CID_MYM, "MYM", _et_ts(2026, 11, 26, 18, 0, 0), _utc_ts(2026, 11, 27, 0, 0)),
            ):
                key_1m_el = StorageDatasetKey("topstepx", False, elig_cid, "1m")
                key_1d_el = StorageDatasetKey("topstepx", False, elig_cid, "1d")
                await parquet.upsert_bars(key_1m_el, m1_bars, root_symbol=elig_root, now_utc=t_now)
                await sqlite.record_coverage(key_1m_el, d_1m_s, t_now - 60, status="COMPLETE")
                await sqlite.upsert_watermark(key_1m_el, t_now - 120)
                await parquet.upsert_bars(
                    key_1d_el,
                    [OHLCVBar(d_1m_s, 6000.0, 6005.0, 5995.0, 6002.0, 100.0, is_closed=True)],
                    root_symbol=elig_root,
                    now_utc=t_now,
                )
                await sqlite.record_coverage(key_1d_el, d_1m_s, d_1m_e, status="COMPLETE")
                await sqlite.upsert_watermark(key_1d_el, d_1m_s)
                _, elig_e = bucket_bounds(elig_s, "1d", root_symbol=elig_root)
                mid_by_open[elig_s] = (elig_mid, 6050.0)
                await sqlite.commit_quarantine_rule_a(
                    key_1d_el, elig_s, elig_e, quarantined_count=1, repair_reason="quarantine"
                )
                await hub.update_contracts([elig_cid], live_mode=False)
                await svc.set_active_contracts([elig_cid], live_mode=False)
                await svc.trigger_contract_recovery(elig_cid, now_utc=t_now)
                cov_el = await sqlite.get_coverage_intervals(key_1d_el)
                assert not any(r.status == "CORRUPTED" for r in cov_el)
                assert any(
                    r.status == "COMPLETE" and r.start_ts <= elig_s and r.end_ts >= elig_e
                    for r in cov_el
                )
                assert svc._contracts[elig_cid].state == "LIVE"

            # Ineligible MGC (sim) and MES (live_mode=True) with UTC-midnight 1d bars MUST
            # remain fail-closed CORRUPTED (quarantined_count > 0, DEGRADED)!
            for excl_cid, excl_root, excl_live in (
                (CID_MGC, "MGC", False),
                (CID_MES, "MES", True),
            ):
                key_1m_ex = StorageDatasetKey("topstepx", excl_live, excl_cid, "1m")
                key_1d_ex = StorageDatasetKey("topstepx", excl_live, excl_cid, "1d")
                await parquet.upsert_bars(
                    key_1m_ex, m1_bars, root_symbol=excl_root, now_utc=t_now
                )
                await sqlite.record_coverage(key_1m_ex, d_1m_s, t_now - 60, status="COMPLETE")
                await sqlite.upsert_watermark(key_1m_ex, t_now - 120)
                await parquet.upsert_bars(
                    key_1d_ex,
                    [OHLCVBar(d_1m_s, 6000.0, 6005.0, 5995.0, 6002.0, 100.0, is_closed=True)],
                    root_symbol=excl_root,
                    now_utc=t_now,
                )
                await sqlite.record_coverage(key_1d_ex, d_1m_s, d_1m_e, status="COMPLETE")
                await sqlite.upsert_watermark(key_1d_ex, d_1m_s)
                ex_s = _et_ts(2026, 12, 1, 18, 0, 0)
                _, ex_e = bucket_bounds(ex_s, "1d", root_symbol=excl_root)
                await sqlite.commit_quarantine_rule_a(
                    key_1d_ex,
                    ex_s,
                    ex_e,
                    quarantined_count=1,
                    repair_reason="quarantine",
                )
                await hub.update_contracts([excl_cid], live_mode=excl_live)
                await svc.set_active_contracts([excl_cid], live_mode=excl_live)
                await svc.trigger_contract_recovery(excl_cid, now_utc=t_now)
                cov_ex = await sqlite.get_coverage_intervals(key_1d_ex)
                ex_row = next(r for r in cov_ex if r.start_ts <= ex_s < ex_e <= r.end_ts)
                assert ex_row.status == "CORRUPTED"
                assert ex_row.repair_reason == "quarantine"
                assert ex_row.quarantined_count > 0
                assert svc._contracts[excl_cid].state == "DEGRADED"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_packet2b_abandoned_1m_zero_trade_historical_gap_vs_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When _repair_abandoned_span_via_rest repairs a 1m span older than 15m
    (m_e <= eff_now - 900) with non-empty, non-truncated, non-provider_gap,
    zero-quarantine REST bars, clean bars commit COMPLETE, the historical zero-trade
    minute commits PROVIDER_GAP via extra_gap_spans, and the contract converges to LIVE.
    Empty REST, truncated, provider_gap, quarantined_count>0, recent missing minutes
    (m_e > eff_now - 900), and stale-generation aborts stay fail-closed.

    Defect caught: Leaving historical zero-trade 1m minutes stuck CORRUPTED (DEGRADED),
    or downgrading empty/truncated/provider_gap/quarantined/recent gaps to PROVIDER_GAP.
    """
    t_now = _et_ts(2026, 12, 16, 10, 0, 0)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")

    try:
        span_s = _et_ts(2026, 12, 8, 9, 0, 0)
        span_e = span_s + 300  # 8d ago (>7d restore window, <=180d lookback, m_e <= eff_now - 900)
        zero_trade_min = span_s + 120  # 09:02 ET missing

        tail_bars = [
            OHLCVBar(ts, 6000.0, 6002.0, 5999.0, 6001.0, 5.0, is_closed=True)
            for ts in range(t_now - 600, t_now - 60, 60)
        ]
        await parquet.upsert_bars(key_1m, tail_bars, root_symbol="MES", now_utc=t_now)
        await sqlite.record_coverage(key_1m, span_e, t_now - 60, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_now - 120)

        d_open, _ = bucket_bounds(t_now, "1d", root_symbol="MES")
        prev_d_s = _et_ts(2026, 12, 15, 18, 0, 0)
        await parquet.upsert_bars(
            key_1d,
            [OHLCVBar(prev_d_s, 6000.0, 6005.0, 5995.0, 6002.0, 100.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_1d, prev_d_s, d_open, status="COMPLETE")
        await sqlite.upsert_watermark(key_1d, prev_d_s)

        # Seed reclaimed abandoned CORRUPTED span [09:00, 09:05) plus a stale/corrupt
        # local Parquet bar at zero_trade_min that must be purged when promoted to PROVIDER_GAP.
        await parquet.upsert_bars(
            key_1m,
            [OHLCVBar(zero_trade_min, 9999.0, 9999.0, 9999.0, 9999.0, 999.0, is_closed=True)],
            root_symbol="MES",
            now_utc=t_now,
        )
        f_ab = await sqlite.begin_paired_repair(key_1m, span_s, span_e)
        assert await sqlite.abort_abandoned_paired_repair(key_1m, f_ab) is True

        scenario: dict[str, Any] = {
            "missing": {zero_trade_min},
            "empty": False,
            "truncated": False,
            "provider_gap": False,
            "bad_bar_ts": None,
            "on_call": None,
        }

        class _Scenario1mRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                if scenario["on_call"] is not None:
                    scenario["on_call"]()
                if scenario["empty"]:
                    return PaginatedBarsResult(
                        raw_bars=[],
                        pages_fetched=1,
                        truncated=bool(scenario["truncated"]),
                        provider_gap=bool(scenario["provider_gap"]),
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                tf = str(kw["timeframe"])
                bars: list[dict[str, Any]] = []
                if tf == "1m":
                    for ts in range(s_ts, e_ts, 60):
                        if ts in scenario["missing"]:
                            continue
                        bars.append(_wire_bar(ts, 6010.0, 6012.0, 6009.0, 6011.0, 12.0))
                    if scenario["bad_bar_ts"] is not None:
                        bars.append(
                            _wire_bar(
                                int(scenario["bad_bar_ts"]),
                                6010.0,
                                6005.0,
                                6009.0,
                                6011.0,
                                1.0,
                            )
                        )
                return PaginatedBarsResult(
                    raw_bars=bars,
                    pages_fetched=1,
                    truncated=bool(scenario["truncated"]),
                    provider_gap=bool(scenario["provider_gap"]),
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-packet2b-1m-gap")
            svc = LiveFeedService(
                settings,
                auth,
                _Scenario1mRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            await svc.trigger_contract_recovery(CID_MES, now_utc=t_now)

            cov_live = await sqlite.get_coverage_intervals(key_1m)
            assert not any(r.status == "CORRUPTED" for r in cov_live)
            gap_rows = [
                r
                for r in cov_live
                if r.status == "PROVIDER_GAP"
                and r.start_ts == zero_trade_min
                and r.end_ts == zero_trade_min + 60
            ]
            assert len(gap_rows) == 1
            assert any(
                r.status == "COMPLETE" and r.start_ts <= span_s and r.end_ts >= zero_trade_min
                for r in cov_live
            )
            assert any(
                r.status == "COMPLETE"
                and r.start_ts <= zero_trade_min + 60
                and r.end_ts >= span_e
                for r in cov_live
            )
            healed_bars = await parquet.read_bars(
                key_1m, start_ts=span_s, end_ts=span_e - 1, include_provisional=False
            )
            assert [b.time for b in healed_bars] == [
                span_s,
                span_s + 60,
                span_s + 180,
                span_s + 240,
            ]
            assert svc._contracts[CID_MES].state == "LIVE"

            c_state = svc._contracts[CID_MES]
            # 1) Mixed historical + recent (m_e > eff_now - 900): historical commits PROVIDER_GAP,
            # recent stays CORRUPTED, returns False.
            mix_s = _et_ts(2026, 12, 16, 9, 40, 0)
            mix_e = mix_s + 600  # 09:40..09:50 ET
            hist_miss = mix_s + 60  # 09:41 -> m_e=09:42 <= 09:45
            recent_miss = mix_s + 420  # 09:47 -> m_e=09:48 > 09:45
            f_mix = await sqlite.begin_paired_repair(key_1m, mix_s, mix_e)
            assert await sqlite.abort_abandoned_paired_repair(key_1m, f_mix) is True
            scenario.update(
                missing={hist_miss, recent_miss},
                empty=False,
                truncated=False,
                provider_gap=False,
                bad_bar_ts=None,
                on_call=None,
            )
            ok_mix = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1m,
                tf="1m",
                span_s=mix_s,
                span_e=mix_e,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert ok_mix is False
            cov_mix = await sqlite.get_coverage_intervals(key_1m)
            assert any(
                r.status == "PROVIDER_GAP"
                and r.start_ts == hist_miss
                and r.end_ts == hist_miss + 60
                for r in cov_mix
            )
            assert any(
                r.status == "CORRUPTED"
                and r.start_ts == recent_miss
                and r.end_ts == recent_miss + 60
                for r in cov_mix
            )

            # 2) Empty REST ([]), truncated=True, provider_gap=True, quarantined_count > 0
            # MUST ALL stay fail-closed (never PROVIDER_GAP) and return False!
            for idx, cfg in enumerate(
                [
                    {
                        "empty": True,
                        "missing": set(),
                        "truncated": False,
                        "provider_gap": False,
                        "bad_bar_ts": None,
                    },
                    {
                        "empty": False,
                        "missing": {_et_ts(2026, 12, 16, 9, 17, 0)},
                        "truncated": True,
                        "provider_gap": False,
                        "bad_bar_ts": None,
                    },
                    {
                        "empty": False,
                        "missing": {_et_ts(2026, 12, 16, 9, 22, 0)},
                        "truncated": False,
                        "provider_gap": True,
                        "bad_bar_ts": None,
                    },
                    {
                        "empty": False,
                        "missing": {_et_ts(2026, 12, 16, 9, 27, 0)},
                        "truncated": False,
                        "provider_gap": False,
                        "bad_bar_ts": _et_ts(2026, 12, 16, 9, 27, 0),
                    },
                ]
            ):
                s_case = _et_ts(2026, 12, 16, 9, 10 + (idx * 5), 0)
                e_case = s_case + 300
                f_case = await sqlite.begin_paired_repair(key_1m, s_case, e_case)
                assert await sqlite.abort_abandoned_paired_repair(key_1m, f_case) is True
                scenario.update(**cfg, on_call=None)
                ok_case = await svc._repair_abandoned_span_via_rest(
                    c_state=c_state,
                    key=key_1m,
                    tf="1m",
                    span_s=s_case,
                    span_e=e_case,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
                assert ok_case is False
                cov_case = await sqlite.get_coverage_intervals(key_1m)
                expected_status = "TRUNCATED" if cfg["truncated"] else "CORRUPTED"
                assert any(
                    r.status == expected_status and r.start_ts < e_case and r.end_ts > s_case
                    for r in cov_case
                )
                assert not any(
                    r.status == "PROVIDER_GAP" and r.start_ts < e_case and r.end_ts > s_case
                    for r in cov_case
                )

            # 3) Non-1m/1d timeframe (e.g. 5m) with historical missing bucket stays CORRUPTED.
            key_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
            s_5m = _et_ts(2026, 12, 16, 9, 0, 0)
            e_5m = s_5m + 600
            f_5m = await sqlite.begin_paired_repair(key_5m, s_5m, e_5m)
            assert await sqlite.abort_abandoned_paired_repair(key_5m, f_5m) is True
            orig_retrieve = svc._rest.retrieve_bars_paginated

            async def _rest_5m(**kw: Any) -> PaginatedBarsResult:
                if kw.get("timeframe") == "5m":
                    return PaginatedBarsResult(
                        raw_bars=[_wire_bar(s_5m, 6010.0, 6012.0, 6009.0, 6011.0, 25.0)],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return await orig_retrieve(**kw)

            monkeypatch.setattr(svc._rest, "retrieve_bars_paginated", _rest_5m)
            try:
                ok_5m = await svc._repair_abandoned_span_via_rest(
                    c_state=c_state,
                    key=key_5m,
                    tf="5m",
                    span_s=s_5m,
                    span_e=e_5m,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
            finally:
                monkeypatch.setattr(svc._rest, "retrieve_bars_paginated", orig_retrieve)
            assert ok_5m is False
            cov_5m = await sqlite.get_coverage_intervals(key_5m)
            assert any(
                r.status == "CORRUPTED" and r.start_ts == s_5m + 300 and r.end_ts == e_5m
                for r in cov_5m
            )
            assert not any(r.status == "PROVIDER_GAP" for r in cov_5m)

            # 4) Stale generation / fence abort during REST leaves _active_repair_keys clean.
            stale_s = _et_ts(2026, 12, 16, 9, 30, 0)
            stale_e = stale_s + 300
            f_stale = await sqlite.begin_paired_repair(key_1m, stale_s, stale_e)
            assert await sqlite.abort_abandoned_paired_repair(key_1m, f_stale) is True

            def _bump_contract_gen() -> None:
                c_state.generation += 1

            scenario.update(
                missing={stale_s + 60},
                empty=False,
                truncated=False,
                provider_gap=False,
                bad_bar_ts=None,
                on_call=_bump_contract_gen,
            )
            with pytest.raises(Exception) as exc_info:
                await svc._repair_abandoned_span_via_rest(
                    c_state=c_state,
                    key=key_1m,
                    tf="1m",
                    span_s=stale_s,
                    span_e=stale_e,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
            assert "_StaleGenerationAbort" in type(exc_info.value).__name__
            assert sqlite._active_repair_keys.get(key_1m, 0) == 0
    finally:
        sqlite.close()


@pytest.mark.asyncio
async \
def test_packet2c_historical_single_day_1d_empty_span_heals_via_neighbor_probe_and_purges_parquet(
    tmp_path: Path,
) -> None:
    """Contract: When an empty historical 1d span (1..7 closed sessions, all
    b_end <= eff_now - 900, non-truncated, non-provider_gap, zero issues) is repaired via
    _repair_abandoned_span_via_rest, a bounded +-7d read-only neighbor-liveness probe that
    validates cleanly with >= 1 closed 1d bar outside [span_s, span_e) and 0 inside
    purges stale local Parquet bars inside [span_s, span_e), commits PROVIDER_GAP,
    clears healed gap buckets, and converges MYM.H27 to LIVE.

    Defect caught: Leaving single-day historical 1d empty-REST spans (e.g. MYM.H27 Dec 6-10)
    stuck CORRUPTED/DEGRADED or failing to purge stale local Parquet bars before
    transitioning coverage to PROVIDER_GAP.
    """
    t_now = _et_ts(2026, 12, 16, 10, 0, 0)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_1m = StorageDatasetKey("topstepx", False, CID_MYM, "1m")
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    try:
        # Seed recent healthy 1m and 1d tail coverage so MYM can reach LIVE once gaps heal.
        prev_d_s = _et_ts(2026, 12, 14, 18, 0, 0)
        d_open, _ = bucket_bounds(t_now, "1d", root_symbol="MYM")
        tail_1m = [
            OHLCVBar(ts, 44000.0, 44010.0, 43990.0, 44005.0, 5.0, is_closed=True)
            for ts in range(prev_d_s, t_now - 60, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MYM")
        ]
        await parquet.upsert_bars(key_1m, tail_1m, root_symbol="MYM", now_utc=t_now)
        await sqlite.record_coverage(key_1m, prev_d_s, t_now - 60, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, t_now - 120)

        await parquet.upsert_bars(
            key_1d,
            [OHLCVBar(prev_d_s, 44000.0, 44050.0, 43950.0, 44020.0, 100.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=t_now,
        )
        await sqlite.record_coverage(key_1d, prev_d_s, d_open, status="COMPLETE")
        await sqlite.upsert_watermark(key_1d, prev_d_s)

        # Two historical single-day 1d CORRUPTED (repair_reason='quarantine') spans on MYM.H27:
        # gap1 (Dec 6-7) tested directly via _repair_abandoned_span_via_rest;
        # gap2 (Dec 7-8) healed via full trigger_contract_recovery -> LIVE.
        gap1_s = _et_ts(2026, 12, 6, 18, 0, 0)
        _, gap1_e = bucket_bounds(gap1_s, "1d", root_symbol="MYM")
        gap2_s = _et_ts(2026, 12, 7, 18, 0, 0)
        _, gap2_e = bucket_bounds(gap2_s, "1d", root_symbol="MYM")
        for g_s, g_e in ((gap1_s, gap1_e), (gap2_s, gap2_e)):
            await parquet.upsert_bars(
                key_1d,
                [OHLCVBar(g_s, 99999.0, 99999.0, 99999.0, 99999.0, 999.0, is_closed=True)],
                root_symbol="MYM",
                now_utc=t_now,
            )
            await sqlite.commit_quarantine_rule_a(
                key_1d, g_s, g_e, quarantined_count=1, repair_reason="quarantine"
            )

        rest_1d_calls: list[tuple[int, int]] = []
        missing_1d_opens = {gap1_s, gap2_s}

        class _MymNeighborProbeRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                step = timeframe_seconds(tf)
                cursor = first_bucket_open_at_or_after(s_ts, tf)
                if tf != "1d":
                    ltf_bars: list[dict[str, Any]] = []
                    while cursor < e_ts:
                        b_s, b_e = bucket_bounds(cursor, tf, root_symbol="MYM")
                        if (
                            b_s >= prev_d_s
                            and b_e <= e_ts
                            and has_open_session_in_range(b_s, b_e, root_symbol="MYM")
                        ):
                            ltf_bars.append(
                                _wire_bar(b_s, 44000.0, 44010.0, 43990.0, 44005.0, 5.0)
                            )
                        cursor = b_e if b_e > cursor else cursor + step
                    return PaginatedBarsResult(
                        raw_bars=ltf_bars,
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                rest_1d_calls.append((s_ts, e_ts))
                bars_1d: list[dict[str, Any]] = []
                while cursor < e_ts:
                    b_s, b_e = bucket_bounds(cursor, "1d", root_symbol="MYM")
                    if (
                        b_e <= e_ts
                        and has_open_session_in_range(b_s, b_e, root_symbol="MYM")
                        and b_s not in missing_1d_opens
                    ):
                        # Emit TopstepX sim UTC-midnight timestamp for the trading date.
                        t_mid = _utc_ts(
                            datetime.fromtimestamp(b_e, tz=UTC).year,
                            datetime.fromtimestamp(b_e, tz=UTC).month,
                            datetime.fromtimestamp(b_e, tz=UTC).day,
                            0,
                            0,
                        )
                        bars_1d.append(_wire_bar(t_mid, 44100.0, 44150.0, 44050.0, 44120.0, 120.0))
                    cursor = b_e if b_e > cursor else cursor + step
                return PaginatedBarsResult(
                    raw_bars=bars_1d,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=not bars_1d,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub = _StubHub([CID_MYM], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-packet2c-mym-probe")
            svc = LiveFeedService(
                settings,
                auth,
                _MymNeighborProbeRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MYM], live_mode=False)
            c_state = svc._contracts[CID_MYM]
            seq_before = c_state.coverage_heal_seq

            # 1) Direct single-day repair returns True, issues exact +-7d probe, purges
            # stale local Parquet bar, and commits PROVIDER_GAP.
            ok1 = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1d,
                tf="1d",
                span_s=gap1_s,
                span_e=gap1_e,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert ok1 is True
            assert c_state.coverage_heal_seq == seq_before + 1
            assert rest_1d_calls == [
                (gap1_s, gap1_e + 4 * 3600),
                (gap1_s - 7 * 86400, min(t_now, gap1_e + 7 * 86400)),
            ]
            cov1 = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                r.status == "PROVIDER_GAP"
                and r.provider_gap is True
                and r.start_ts == gap1_s
                and r.end_ts == gap1_e
                for r in cov1
            )
            assert not any(
                r.status == "CORRUPTED" and r.start_ts < gap1_e and r.end_ts > gap1_s
                for r in cov1
            )
            bars_gap1 = await parquet.read_bars(
                key_1d, start_ts=gap1_s, end_ts=gap1_e - 1, include_provisional=False
            )
            assert bars_gap1 == []

            # 2) Full contract recovery heals remaining gap2 via neighbor probe and
            # converges MYM.H27 to LIVE while keeping prev_d_s intact in Parquet.
            await svc.trigger_contract_recovery(CID_MYM, now_utc=t_now)
            cov2 = await sqlite.get_coverage_intervals(key_1d)
            assert not any(r.status == "CORRUPTED" for r in cov2)
            assert any(
                r.status == "PROVIDER_GAP"
                and r.provider_gap is True
                and r.start_ts == gap2_s
                and r.end_ts == gap2_e
                for r in cov2
            )
            bars_gap2 = await parquet.read_bars(
                key_1d, start_ts=gap2_s, end_ts=gap2_e - 1, include_provisional=False
            )
            assert bars_gap2 == []
            tail_1d_bars = await parquet.read_bars(
                key_1d, start_ts=prev_d_s, end_ts=d_open - 1, include_provisional=False
            )
            assert [b.time for b in tail_1d_bars] == [prev_d_s]
            assert svc._contracts[CID_MYM].state == "LIVE"
            assert sqlite._active_repair_keys.get(key_1d, 0) == 0
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_packet2c_historical_1d_empty_span_fail_closed_controls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Empty-span neighbor liveness probe MUST fail closed (preserve CORRUPTED
    and local Parquet, return False or raise _StaleGenerationAbort with clean active
    repair locks) on:
      1) total REST outage (empty probe),
      2) truncated probe,
      3) provider_gap=True on probe,
      4) probe_issues > 0 (corrupt bar or MGC/live_mode=True UTC-midnight rejection),
      5) unexpected valid closed 1d bar inside [span_s, span_e) in probe,
      6) recent 1d bucket (b_end > eff_now - 900) without issuing probe,
      7) oversized empty 1d span (> 7 sessions) without issuing probe,
      8) empty historical 1m span without issuing probe,
      9) generation/contract epoch bump during probe await, and
     10) Parquet delete failure during commit_paired_repair.

    Defect caught: Misclassifying outages, corrupt/incomplete probes, oversized/recent
    spans, 1m spans, or stale-generation probes as non-blocking PROVIDER_GAP.
    """
    t_now = _et_ts(2026, 12, 16, 10, 0, 0)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_mym_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    try:
        calls: list[tuple[str, str, bool, int, int]] = []
        probe_cfg: dict[str, Any] = {
            "raw_bars": [],
            "truncated": False,
            "provider_gap": False,
            "on_probe": None,
        }

        class _ControlProbeRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                cid = str(kw["contract_id"])
                tf = str(kw["timeframe"])
                live = bool(kw["live"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                calls.append((cid, tf, live, s_ts, e_ts))
                if len(calls) >= 2 and probe_cfg["on_probe"] is not None:
                    probe_cfg["on_probe"]()
                is_probe = len(calls) >= 2
                return PaginatedBarsResult(
                    raw_bars=list(probe_cfg["raw_bars"]) if is_probe else [],
                    pages_fetched=1,
                    truncated=bool(probe_cfg["truncated"]) if is_probe else False,
                    provider_gap=bool(probe_cfg["provider_gap"]) if is_probe else True,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub = _StubHub([CID_MYM], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-packet2c-controls")
            svc = LiveFeedService(
                settings,
                auth,
                _ControlProbeRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MYM], live_mode=False)
            c_state = svc._contracts[CID_MYM]

            def _neighbor_bar_for(d_s: int) -> dict[str, Any]:
                cand_open = d_s - 3 * 86400
                while not has_open_session_in_range(
                    cand_open, cand_open + 3600, root_symbol="MYM"
                ):
                    cand_open -= 86400
                next_day = datetime.fromtimestamp(cand_open + 86400, tz=UTC)
                cand_mid = _utc_ts(next_day.year, next_day.month, next_day.day, 0, 0)
                return _wire_bar(cand_mid, 44100.0, 44150.0, 44050.0, 44120.0, 120.0)

            bad_ohlc = _wire_bar(
                _utc_ts(2026, 12, 3, 0, 0), 44100.0, 44000.0, 44050.0, 44120.0, 5.0
            )

            # Cases 1..5: Probe executed -> all fail closed, preserve CORRUPTED & local Parquet.
            case_days = [
                _et_ts(2026, 12, 6, 18, 0, 0),
                _et_ts(2026, 12, 7, 18, 0, 0),
                _et_ts(2026, 12, 8, 18, 0, 0),
                _et_ts(2026, 12, 9, 18, 0, 0),
                _et_ts(2026, 12, 10, 18, 0, 0),
            ]
            case_configs = [
                {"raw_bars": [], "truncated": False, "provider_gap": False},
                {
                    "raw_bars": [_neighbor_bar_for(case_days[1])],
                    "truncated": True,
                    "provider_gap": False,
                },
                {
                    "raw_bars": [_neighbor_bar_for(case_days[2])],
                    "truncated": False,
                    "provider_gap": True,
                },
                {
                    "raw_bars": [_neighbor_bar_for(case_days[3]), bad_ohlc],
                    "truncated": False,
                    "provider_gap": False,
                },
                {
                    "raw_bars": [
                        _neighbor_bar_for(case_days[4]),
                        _wire_bar(case_days[4], 44200.0, 44250.0, 44180.0, 44210.0, 50.0),
                    ],
                    "truncated": False,
                    "provider_gap": False,
                },
            ]
            for d_s, cfg in zip(case_days, case_configs, strict=True):
                _, d_e = bucket_bounds(d_s, "1d", root_symbol="MYM")
                await parquet.upsert_bars(
                    key_mym_1d,
                    [OHLCVBar(d_s, 44000.0, 44010.0, 43990.0, 44005.0, 10.0, is_closed=True)],
                    root_symbol="MYM",
                    now_utc=t_now,
                )
                await sqlite.commit_quarantine_rule_a(
                    key_mym_1d, d_s, d_e, quarantined_count=1, repair_reason="quarantine"
                )
                calls.clear()
                probe_cfg.update(**cfg, on_probe=None)
                ok = await svc._repair_abandoned_span_via_rest(
                    c_state=c_state,
                    key=key_mym_1d,
                    tf="1d",
                    span_s=d_s,
                    span_e=d_e,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
                assert ok is False
                assert len(calls) == 2
                cov = await sqlite.get_coverage_intervals(key_mym_1d)
                assert any(
                    r.status == "CORRUPTED" and r.start_ts == d_s and r.end_ts == d_e for r in cov
                )
                assert not any(
                    r.status == "PROVIDER_GAP" and r.start_ts < d_e and r.end_ts > d_s
                    for r in cov
                )
                kept = await parquet.read_bars(
                    key_mym_1d, start_ts=d_s, end_ts=d_e - 1, include_provisional=False
                )
                assert [b.time for b in kept] == [d_s]

            # Case 4b: MGC (sim) and MYM (live_mode=True) UTC-midnight probe bars fail
            # validation (probe_issues > 0) and remain CORRUPTED.
            for excl_cid, excl_root, excl_live in (
                (CID_MGC, "MGC", False),
                (CID_MYM, "MYM", True),
            ):
                key_ex = StorageDatasetKey("topstepx", excl_live, excl_cid, "1d")
                await hub.update_contracts([excl_cid], live_mode=excl_live)
                await svc.set_active_contracts([excl_cid], live_mode=excl_live)
                ex_state = svc._contracts[excl_cid]
                ex_s = _et_ts(2026, 12, 6, 18, 0, 0)
                _, ex_e = bucket_bounds(ex_s, "1d", root_symbol=excl_root)
                await sqlite.commit_quarantine_rule_a(
                    key_ex, ex_s, ex_e, quarantined_count=1, repair_reason="quarantine"
                )
                calls.clear()
                probe_cfg.update(
                    raw_bars=[_neighbor_bar_for(ex_s)],
                    truncated=False,
                    provider_gap=False,
                    on_probe=None,
                )
                ok_ex = await svc._repair_abandoned_span_via_rest(
                    c_state=ex_state,
                    key=key_ex,
                    tf="1d",
                    span_s=ex_s,
                    span_e=ex_e,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=ex_state.generation,
                )
                assert ok_ex is False
                cov_ex = await sqlite.get_coverage_intervals(key_ex)
                assert any(
                    r.status == "CORRUPTED" and r.start_ts == ex_s and r.end_ts == ex_e
                    for r in cov_ex
                )
                assert not any(r.status == "PROVIDER_GAP" for r in cov_ex)

            await hub.update_contracts([CID_MYM], live_mode=False)
            await svc.set_active_contracts([CID_MYM], live_mode=False)
            c_state = svc._contracts[CID_MYM]

            # Case 6: Recent 1d bucket (b_end > eff_now_recent - 900) -> 0 probe calls.
            recent_now = _et_ts(2026, 12, 16, 17, 5, 0)
            rec_s = _et_ts(2026, 12, 15, 18, 0, 0)
            _, rec_e = bucket_bounds(rec_s, "1d", root_symbol="MYM")  # 17:00 ET = 300s ago
            await sqlite.commit_quarantine_rule_a(
                key_mym_1d, rec_s, rec_e, quarantined_count=1, repair_reason="quarantine"
            )
            calls.clear()
            probe_cfg.update(
                raw_bars=[_neighbor_bar_for(rec_s)],
                truncated=False,
                provider_gap=False,
                on_probe=None,
            )
            ok_rec = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_mym_1d,
                tf="1d",
                span_s=rec_s,
                span_e=rec_e,
                eff_now=recent_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert ok_rec is False
            assert len(calls) == 1
            assert any(
                r.status == "CORRUPTED" and r.start_ts == rec_s and r.end_ts == rec_e
                for r in await sqlite.get_coverage_intervals(key_mym_1d)
            )

            # Case 7: Oversized empty 1d span (> 7 trading sessions) -> 0 probe calls.
            big_s = _et_ts(2026, 11, 22, 18, 0, 0)
            big_e = _et_ts(2026, 12, 3, 17, 0, 0)  # 8 sessions (Nov 23..25,27,30, Dec 1..3)
            await sqlite.commit_quarantine_rule_a(
                key_mym_1d, big_s, big_e, quarantined_count=1, repair_reason="quarantine"
            )
            calls.clear()
            ok_big = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_mym_1d,
                tf="1d",
                span_s=big_s,
                span_e=big_e,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert ok_big is False
            assert len(calls) == 1
            cov_big = await sqlite.get_coverage_intervals(key_mym_1d)
            assert any(
                r.status == "CORRUPTED" and r.start_ts >= big_s and r.end_ts <= big_e
                for r in cov_big
            )
            assert not any(
                r.status == "PROVIDER_GAP" and r.start_ts < big_e and r.end_ts > big_s
                for r in cov_big
            )

            # Case 8: Empty historical 1m span -> 0 probe calls, stays CORRUPTED.
            key_mym_1m = StorageDatasetKey("topstepx", False, CID_MYM, "1m")
            m_s = _et_ts(2026, 12, 8, 9, 0, 0)
            m_e = m_s + 180
            f_1m = await sqlite.begin_paired_repair(key_mym_1m, m_s, m_e)
            assert await sqlite.abort_abandoned_paired_repair(key_mym_1m, f_1m) is True
            calls.clear()
            ok_1m = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_mym_1m,
                tf="1m",
                span_s=m_s,
                span_e=m_e,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert ok_1m is False
            assert len(calls) == 1
            assert any(
                r.status == "CORRUPTED" and r.start_ts == m_s and r.end_ts == m_e
                for r in await sqlite.get_coverage_intervals(key_mym_1m)
            )

            # Case 9: Parquet delete failure inside commit_paired_repair keeps CORRUPTED.
            err_s = _et_ts(2026, 12, 14, 18, 0, 0)
            _, err_e = bucket_bounds(err_s, "1d", root_symbol="MYM")
            await sqlite.commit_quarantine_rule_a(
                key_mym_1d, err_s, err_e, quarantined_count=1, repair_reason="quarantine"
            )
            orig_del = parquet.delete_bars_in_ranges
            fail_del_calls = 0

            async def _fail_del(*_args: Any, **_kwargs: Any) -> int:
                nonlocal fail_del_calls
                fail_del_calls += 1
                raise RuntimeError("disk io failure during parquet purge")

            monkeypatch.setattr(parquet, "delete_bars_in_ranges", _fail_del)
            try:
                calls.clear()
                probe_cfg.update(
                    raw_bars=[_neighbor_bar_for(err_s)],
                    truncated=False,
                    provider_gap=False,
                    on_probe=None,
                )
                ok_err = await svc._repair_abandoned_span_via_rest(
                    c_state=c_state,
                    key=key_mym_1d,
                    tf="1d",
                    span_s=err_s,
                    span_e=err_e,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
            finally:
                monkeypatch.setattr(parquet, "delete_bars_in_ranges", orig_del)
            assert ok_err is False
            assert len(calls) == 2
            assert fail_del_calls >= 1
            assert sqlite._active_repair_keys.get(key_mym_1d, 0) == 0
            assert any(
                r.status == "CORRUPTED" and r.start_ts == err_s and r.end_ts == err_e
                for r in await sqlite.get_coverage_intervals(key_mym_1d)
            )

            # Case 10: Contract generation bump during probe await aborts via
            # _StaleGenerationAbort, leaving active repair keys clean & CORRUPTED untouched.
            stale_s = _et_ts(2026, 12, 13, 18, 0, 0)
            _, stale_e = bucket_bounds(stale_s, "1d", root_symbol="MYM")
            await parquet.upsert_bars(
                key_mym_1d,
                [OHLCVBar(stale_s, 44000.0, 44010.0, 43990.0, 44005.0, 10.0, is_closed=True)],
                root_symbol="MYM",
                now_utc=t_now,
            )
            await sqlite.commit_quarantine_rule_a(
                key_mym_1d, stale_s, stale_e, quarantined_count=1, repair_reason="quarantine"
            )

            def _bump_gen() -> None:
                c_state.generation += 1

            calls.clear()
            probe_cfg.update(
                raw_bars=[_neighbor_bar_for(stale_s)],
                truncated=False,
                provider_gap=False,
                on_probe=_bump_gen,
            )
            with pytest.raises(Exception) as exc_info:
                await svc._repair_abandoned_span_via_rest(
                    c_state=c_state,
                    key=key_mym_1d,
                    tf="1d",
                    span_s=stale_s,
                    span_e=stale_e,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
            assert "_StaleGenerationAbort" in type(exc_info.value).__name__
            assert sqlite._active_repair_keys.get(key_mym_1d, 0) == 0
            assert any(
                r.status == "CORRUPTED" and r.start_ts == stale_s and r.end_ts == stale_e
                for r in await sqlite.get_coverage_intervals(key_mym_1d)
            )
            assert [
                b.time
                for b in await parquet.read_bars(
                    key_mym_1d, start_ts=stale_s, end_ts=stale_e - 1, include_provisional=False
                )
            ] == [stale_s]
    finally:
        sqlite.close()


def _init_packet2d_stores(
    tmp_path: Path,
    subdir: str = "",
) -> tuple[Settings, SqliteStore, _StoragePublicationCoordinator, ParquetStore]:
    base_dir = tmp_path / subdir if subdir else tmp_path
    base_dir.mkdir(parents=True, exist_ok=True)
    settings = Settings(data_dir=base_dir / "data", signalr_enabled=True)
    sqlite = SqliteStore(base_dir / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    return settings, sqlite, coord, parquet


@pytest.mark.asyncio
async def test_packet2d_1d_quarantine_falls_back_to_rest_when_1m_has_provider_gap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When _run_bounded_abandoned_repairs_for_contract encounters a 1d
    CORRUPTED (repair_reason='quarantine') span with span_s >= covered_start_1m whose
    1m coverage contains COMPLETE + PROVIDER_GAP, _repair_abandoned_span_from_source
    returns False and tf == '1d' checks _ensure_generation before falling back to
    _repair_abandoned_span_via_rest (healing via Packet 2c neighbor probe even when
    retrieve_bars_paginated sets provider_gap=True on empty open-session 1d target).
    Non-1d HTFs (45m, src_tf='15m') do NOT fall back to REST (0 REST calls),
    truncated=True 1d REST fallback aborts paired repair to preserve CORRUPTED + set
    cooldown, and an isolated generation bump between _repair_abandoned_span_from_source
    and fallback raises _StaleGenerationAbort before calling _repair_abandoned_span_via_rest.

    Defect caught: Leaving 1d quarantine spans stuck CORRUPTED when 1m has PROVIDER_GAP,
    skipping the neighbor probe on realistic empty-REST provider_gap=True responses, or
    overwriting CORRUPTED with TRUNCATED when fallback REST is truncated.
    """
    t_now = _utc_ts(2026, 12, 16, 15, 0)  # 2026-12-16 10:00 ET
    settings, sqlite, coord, parquet = _init_packet2d_stores(tmp_path)
    key_1m = StorageDatasetKey("topstepx", False, CID_MYM, "1m")
    key_15m = StorageDatasetKey("topstepx", False, CID_MYM, "15m")
    key_45m = StorageDatasetKey("topstepx", False, CID_MYM, "45m")
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    try:
        covered_s = _utc_ts(2026, 12, 7, 23, 0)  # Dec 7 18:00 ET
        neighbor_mid = _utc_ts(2026, 12, 8, 0, 0)
        gap1_s = _utc_ts(2026, 12, 8, 23, 0)  # Dec 8 18:00 ET
        gap1_e = _utc_ts(2026, 12, 9, 22, 0)  # Dec 9 17:00 ET
        expected_probe_s = _utc_ts(2026, 12, 1, 23, 0)  # gap1_s - 7d
        expected_probe_e = _utc_ts(2026, 12, 16, 15, 0)  # min(t_now, gap1_e + 7d)
        gap1_mid_s = _utc_ts(2026, 12, 9, 14, 30)  # Dec 9 09:30 ET
        gap1_mid_e = _utc_ts(2026, 12, 9, 14, 35)
        s_45m = _utc_ts(2026, 12, 9, 14, 0)  # Dec 9 09:00 ET
        e_45m = _utc_ts(2026, 12, 9, 14, 45)  # Dec 9 09:45 ET

        gap2_s = _utc_ts(2026, 12, 9, 23, 0)  # Dec 9 18:00 ET
        gap2_e = _utc_ts(2026, 12, 10, 22, 0)  # Dec 10 17:00 ET
        gap2_mid = _utc_ts(2026, 12, 10, 0, 0)
        gap2_1m_s = _utc_ts(2026, 12, 10, 14, 30)
        gap2_1m_e = _utc_ts(2026, 12, 10, 14, 35)

        async def _seed_1m_complete(seg_s: int, seg_e: int) -> None:
            bars = [
                OHLCVBar(ts, 44000.0, 44010.0, 43990.0, 44005.0, 5.0, is_closed=True)
                for ts in range(seg_s, seg_e, 60)
                if has_open_session_in_range(ts, ts + 60, root_symbol="MYM")
            ]
            if bars:
                await parquet.upsert_bars(key_1m, bars, root_symbol="MYM", now_utc=t_now)
            await sqlite.record_coverage(key_1m, seg_s, seg_e, status="COMPLETE")

        # 1m coverage starts at covered_s < gap1_s and has COMPLETE + PROVIDER_GAP across
        # both gap1 (Dec 8-9) and gap2 (Dec 9-10).
        await _seed_1m_complete(covered_s, gap1_mid_s)
        await sqlite.record_coverage(
            key_1m, gap1_mid_s, gap1_mid_e, status="PROVIDER_GAP", provider_gap=True
        )
        await _seed_1m_complete(gap1_mid_e, gap2_1m_s)
        await sqlite.record_coverage(
            key_1m, gap2_1m_s, gap2_1m_e, status="PROVIDER_GAP", provider_gap=True
        )
        await _seed_1m_complete(gap2_1m_e, gap2_e)
        await sqlite.upsert_watermark(key_1m, gap2_e - 60)

        # Seed gap1 1d CORRUPTED (quarantine) with a stale local Parquet bar.
        await parquet.upsert_bars(
            key_1d,
            [OHLCVBar(gap1_s, 99999.0, 99999.0, 99999.0, 99999.0, 999.0, is_closed=True)],
            root_symbol="MYM",
            now_utc=t_now,
        )
        await sqlite.commit_quarantine_rule_a(
            key_1d, gap1_s, gap1_e, quarantined_count=1, repair_reason="quarantine"
        )

        all_rest_calls: list[tuple[str, int, int]] = []
        trunc_mode = False

        class _Packet2dRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                all_rest_calls.append((tf, s_ts, e_ts))
                if trunc_mode and tf == "1d":
                    return PaginatedBarsResult(
                        raw_bars=[_wire_bar(gap2_mid, 44200.0, 44250.0, 44180.0, 44210.0, 90.0)],
                        pages_fetched=1,
                        truncated=True,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                if tf == "1d" and s_ts < gap1_s and e_ts > gap1_e:
                    return PaginatedBarsResult(
                        raw_bars=[
                            _wire_bar(neighbor_mid, 44100.0, 44150.0, 44050.0, 44120.0, 120.0)
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                # Realistic empty open-session response from retrieve_bars_paginated.
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=True,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub = _StubHub([CID_MYM], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-packet2d-fallback")
            svc = LiveFeedService(
                settings,
                auth,
                _Packet2dRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "15m", "45m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await svc.set_active_contracts([CID_MYM], live_mode=False)
            c_state = svc._contracts[CID_MYM]

            from_source_calls: list[tuple[str, str, int, int]] = []
            rest_via_calls: list[tuple[str, int, int]] = []

            orig_from_source = svc._repair_abandoned_span_from_source
            orig_via_rest = svc._repair_abandoned_span_via_rest

            async def _spy_from_source(**kw: Any) -> bool:
                from_source_calls.append(
                    (str(kw["tf"]), str(kw["src_tf"]), int(kw["span_s"]), int(kw["span_e"]))
                )
                return await orig_from_source(**kw)

            async def _spy_via_rest(**kw: Any) -> bool:
                rest_via_calls.append((str(kw["tf"]), int(kw["span_s"]), int(kw["span_e"])))
                return await orig_via_rest(**kw)

            monkeypatch.setattr(svc, "_repair_abandoned_span_from_source", _spy_from_source)
            monkeypatch.setattr(svc, "_repair_abandoned_span_via_rest", _spy_via_rest)

            # 1) 1d CORRUPTED (quarantine) with span_s >= covered_start_1m and 1m PROVIDER_GAP:
            # tries _repair_abandoned_span_from_source (returns False), falls back to
            # _repair_abandoned_span_via_rest, and heals via Packet 2c neighbor probe even
            # when the empty 1d target response has realistic provider_gap=True.
            still_corrupted_1d = await svc._run_bounded_abandoned_repairs_for_contract(
                c_state,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert still_corrupted_1d is False
            assert from_source_calls == [("1d", "1m", gap1_s, gap1_e)]
            assert rest_via_calls == [("1d", gap1_s, gap1_e)]
            assert all_rest_calls == [
                ("1d", gap1_s, gap1_e + 4 * 3600),
                ("1d", expected_probe_s, expected_probe_e),
            ]
            cov_1d = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                r.status == "PROVIDER_GAP"
                and r.provider_gap is True
                and r.start_ts == gap1_s
                and r.end_ts == gap1_e
                for r in cov_1d
            )
            assert not any(r.status == "CORRUPTED" for r in cov_1d)
            assert (
                await parquet.read_bars(
                    key_1d, start_ts=gap1_s, end_ts=gap1_e - 1, include_provisional=False
                )
                == []
            )
            assert ("1d", gap1_s, gap1_e) not in c_state.abandoned_repair_cooldowns
            assert sqlite._active_repair_keys.get(key_1d, 0) == 0

            # 2) Non-1d HTF (45m, resolve_resample_source='15m') with span_s >= covered_start_1m
            # and 15m COMPLETE + PROVIDER_GAP: must NOT fall back to _repair_abandoned_span_via_rest
            # (0 REST calls) and preserves 45m CORRUPTED with cooldown set.
            await sqlite.record_coverage(key_15m, s_45m, s_45m + 900, status="COMPLETE")
            await sqlite.record_coverage(
                key_15m, s_45m + 900, s_45m + 1800, status="PROVIDER_GAP", provider_gap=True
            )
            await sqlite.record_coverage(key_15m, s_45m + 1800, e_45m, status="COMPLETE")
            f_45m = await sqlite.begin_paired_repair(key_45m, s_45m, e_45m)
            assert await sqlite.abort_abandoned_paired_repair(key_45m, f_45m) is True
            from_source_calls.clear()
            rest_via_calls.clear()
            all_rest_calls.clear()

            still_corrupted_45m = await svc._run_bounded_abandoned_repairs_for_contract(
                c_state,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert still_corrupted_45m is True
            assert from_source_calls == [("45m", "15m", s_45m, e_45m)]
            assert rest_via_calls == []
            assert all_rest_calls == []
            cov_45m = await sqlite.get_coverage_intervals(key_45m)
            assert any(
                r.status == "CORRUPTED" and r.start_ts == s_45m and r.end_ts == e_45m
                for r in cov_45m
            )
            assert not any(r.status == "PROVIDER_GAP" for r in cov_45m)
            assert ("45m", s_45m, e_45m) in c_state.abandoned_repair_cooldowns

            # 3) Truncated 1d REST fallback (valid closed bar, issues=[], truncated=True) aborts
            # paired repair so CORRUPTED is strictly preserved (never overwritten with TRUNCATED),
            # cooldown is set, and _run_bounded_abandoned_repairs_for_contract returns True.
            await sqlite.commit_quarantine_rule_a(
                key_1d, gap2_s, gap2_e, quarantined_count=1, repair_reason="quarantine"
            )
            from_source_calls.clear()
            rest_via_calls.clear()
            all_rest_calls.clear()
            trunc_mode = True
            still_corrupted_trunc = await svc._run_bounded_abandoned_repairs_for_contract(
                c_state,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert still_corrupted_trunc is True
            assert from_source_calls == [("1d", "1m", gap2_s, gap2_e)]
            assert rest_via_calls == [("1d", gap2_s, gap2_e)]
            assert ("1d", gap2_s, gap2_e) in c_state.abandoned_repair_cooldowns
            assert sqlite._active_repair_keys.get(key_1d, 0) == 0
            cov_trunc = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                r.status == "CORRUPTED" and r.start_ts == gap2_s and r.end_ts == gap2_e
                for r in cov_trunc
            )
            assert not any(
                r.status == "TRUNCATED" and r.start_ts < gap2_e and r.end_ts > gap2_s
                for r in cov_trunc
            )
    finally:
        sqlite.close()

    # 4) Isolated generation bump between _repair_abandoned_span_from_source and fallback
    # raises _StaleGenerationAbort before calling _repair_abandoned_span_via_rest.
    iso_settings, iso_sqlite, iso_coord, iso_parquet = _init_packet2d_stores(
        tmp_path, "gen_bump"
    )
    iso_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    iso_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        iso_s = _utc_ts(2026, 12, 8, 23, 0)
        iso_e = _utc_ts(2026, 12, 9, 22, 0)
        iso_gap_s = _utc_ts(2026, 12, 9, 14, 30)
        iso_gap_e = _utc_ts(2026, 12, 9, 14, 35)
        iso_bars_a = [
            OHLCVBar(ts, 6000.0, 6002.0, 5999.0, 6001.0, 5.0, is_closed=True)
            for ts in range(iso_s, iso_gap_s, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        iso_bars_b = [
            OHLCVBar(ts, 6000.0, 6002.0, 5999.0, 6001.0, 5.0, is_closed=True)
            for ts in range(iso_gap_e, iso_e, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        await iso_parquet.upsert_bars(iso_key_1m, iso_bars_a, root_symbol="MES", now_utc=t_now)
        await iso_sqlite.record_coverage(iso_key_1m, iso_s, iso_gap_s, status="COMPLETE")
        await iso_sqlite.record_coverage(
            iso_key_1m, iso_gap_s, iso_gap_e, status="PROVIDER_GAP", provider_gap=True
        )
        await iso_parquet.upsert_bars(iso_key_1m, iso_bars_b, root_symbol="MES", now_utc=t_now)
        await iso_sqlite.record_coverage(iso_key_1m, iso_gap_e, iso_e, status="COMPLETE")
        await iso_sqlite.upsert_watermark(iso_key_1m, iso_e - 60)
        await iso_sqlite.commit_quarantine_rule_a(
            iso_key_1d, iso_s, iso_e, quarantined_count=1, repair_reason="quarantine"
        )

        iso_rest_calls: list[tuple[str, int, int]] = []

        class _IsoEmptyRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                iso_rest_calls.append(
                    (str(kw["timeframe"]), int(kw["start_ts"]), int(kw["end_ts"]))
                )
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=True,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        iso_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(iso_settings, client)
            await auth.login("alice", "key-packet2d-iso-gen")
            iso_svc = LiveFeedService(
                iso_settings,
                auth,
                _IsoEmptyRest(),
                iso_parquet,
                iso_sqlite,
                signalr_hub=cast(Any, iso_hub),
                coordinator=iso_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await iso_svc.set_active_contracts([CID_MES], live_mode=False)
            iso_c_state = iso_svc._contracts[CID_MES]

            iso_from_source_calls: list[tuple[str, str, int, int]] = []
            iso_via_rest_calls: list[tuple[str, int, int]] = []
            orig_iso_from_source = iso_svc._repair_abandoned_span_from_source
            orig_iso_via_rest = iso_svc._repair_abandoned_span_via_rest

            async def _spy_iso_from_source(**kw: Any) -> bool:
                iso_from_source_calls.append(
                    (str(kw["tf"]), str(kw["src_tf"]), int(kw["span_s"]), int(kw["span_e"]))
                )
                res = await orig_iso_from_source(**kw)
                iso_c_state.generation += 1
                return res

            async def _spy_iso_via_rest(**kw: Any) -> bool:
                iso_via_rest_calls.append((str(kw["tf"]), int(kw["span_s"]), int(kw["span_e"])))
                return await orig_iso_via_rest(**kw)

            monkeypatch.setattr(iso_svc, "_repair_abandoned_span_from_source", _spy_iso_from_source)
            monkeypatch.setattr(iso_svc, "_repair_abandoned_span_via_rest", _spy_iso_via_rest)

            expected_iso_c_gen = iso_c_state.generation
            with pytest.raises(Exception) as exc_info:
                await iso_svc._run_bounded_abandoned_repairs_for_contract(
                    iso_c_state,
                    eff_now=t_now,
                    expected_gen=iso_svc._generation,
                    expected_contract_gen=expected_iso_c_gen,
                )
            assert "_StaleGenerationAbort" in type(exc_info.value).__name__
            assert iso_from_source_calls == [("1d", "1m", iso_s, iso_e)]
            assert iso_via_rest_calls == []
            assert iso_rest_calls == []
            assert iso_sqlite._active_repair_keys.get(iso_key_1d, 0) == 0
            cov_iso_after = await iso_sqlite.get_coverage_intervals(iso_key_1d)
            assert any(
                r.status == "CORRUPTED"
                and r.repair_reason == "quarantine"
                and r.start_ts == iso_s
                and r.end_ts == iso_e
                for r in cov_iso_after
            )
    finally:
        iso_sqlite.close()

@pytest.mark.asyncio
async def test_packet2d_1d_partial_2day_recovery_and_truncated_issues_abort(
    tmp_path: Path,
) -> None:
    """Contract: Multi-day 1d source recovery preserves healed Day 1 COMPLETE while Day 2
    REST fallback respects truncated=True fail-closed (and recovers COMPLETE once REST is
    non-truncated), and truncated=True with mixed valid + defective bars aborts paired
    repair before any Parquet write.

    Defect caught: Re-querying healed Day 1, overwriting CORRUPTED with TRUNCATED, or
    writing partial/defective bars to Parquet on truncated mixed-issue responses.
    """
    t_now = _utc_ts(2026, 12, 16, 15, 0)  # 2026-12-16 10:00 ET
    # 5 & 6) Multi-day 1d CORRUPTED span where _repair_abandoned_span_from_source commits
    # Day 1 as COMPLETE and leaves Day 2 CORRUPTED before returning False:
    # - Sub-case 5: Day-2 REST fallback returns truncated=True -> REST is queried ONLY for
    #   Day 2 (not Day 1), Day 1 remains COMPLETE in SQLite + Parquet, Day 2 remains CORRUPTED.
    # - Sub-case 6: Subsequent pass where Day-2 REST returns a valid closed 1d bar -> writes
    #   the normalized 1d bar's OHLCV to Parquet and commits COMPLETE over both days.
    p_settings, p_sqlite, p_coord, p_parquet = _init_packet2d_stores(tmp_path, "partial_2day")
    p_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    p_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        day1_s = _utc_ts(2026, 12, 8, 23, 0)  # Dec 8 18:00 ET
        day1_e = _utc_ts(2026, 12, 9, 22, 0)  # Dec 9 17:00 ET
        day2_s = _utc_ts(2026, 12, 9, 23, 0)  # Dec 9 18:00 ET
        day2_e = _utc_ts(2026, 12, 10, 22, 0)  # Dec 10 17:00 ET
        day2_mid = _utc_ts(2026, 12, 10, 0, 0)

        day1_1m_bars = [
            OHLCVBar(ts, 6000.0, 6012.0, 5995.0, 6008.0, 5.0, is_closed=True)
            for ts in range(day1_s, day1_e, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        assert day1_1m_bars
        await p_parquet.upsert_bars(p_key_1m, day1_1m_bars, root_symbol="MES", now_utc=t_now)
        # 1m SQLite coverage is COMPLETE across [day1_s, day2_e), while Parquet has 1m bars
        # only for Day 1 so _repair_abandoned_span_from_source partially heals Day 1 only.
        await p_sqlite.record_coverage(p_key_1m, day1_s, day2_e, status="COMPLETE")
        await p_sqlite.upsert_watermark(p_key_1m, day2_e - 60)
        await p_sqlite.commit_quarantine_rule_a(
            p_key_1d, day1_s, day2_e, quarantined_count=1, repair_reason="quarantine"
        )

        p_rest_calls: list[tuple[str, int, int]] = []
        p_rest_truncated = True

        class _Partial2DayRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                p_rest_calls.append((tf, s_ts, e_ts))
                if not has_open_session_in_range(s_ts, e_ts, root_symbol="MES"):
                    return PaginatedBarsResult(
                        raw_bars=[],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return PaginatedBarsResult(
                    raw_bars=[_wire_bar(day2_mid, 6010.0, 6025.0, 6005.0, 6020.0, 250.0)],
                    pages_fetched=1,
                    truncated=p_rest_truncated,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        p_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(p_settings, client)
            await auth.login("alice", "key-packet2d-partial-2day")
            p_svc = LiveFeedService(
                p_settings,
                auth,
                _Partial2DayRest(),
                p_parquet,
                p_sqlite,
                signalr_hub=cast(Any, p_hub),
                coordinator=p_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await p_svc.set_active_contracts([CID_MES], live_mode=False)
            p_c_state = p_svc._contracts[CID_MES]

            still_corrupted_p1 = await p_svc._run_bounded_abandoned_repairs_for_contract(
                p_c_state,
                eff_now=t_now,
                expected_gen=p_svc._generation,
                expected_contract_gen=p_c_state.generation,
            )
            assert still_corrupted_p1 is True
            # Maintenance break (day1_e, day2_s) heals COMPLETE; REST was queried for the
            # break and Day 2 (day2_s, day2_e), never Day 1 (day1_s, day1_e).
            assert p_rest_calls == [
                ("1d", day1_e, day2_s),
                ("1d", day2_s, day2_e + 4 * 3600),
            ]
            cov_p1 = await p_sqlite.get_coverage_intervals(p_key_1d)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= day1_s and r.end_ts >= day2_s
                for r in cov_p1
            )
            assert any(
                r.status == "CORRUPTED" and r.start_ts == day2_s and r.end_ts == day2_e
                for r in cov_p1
            )
            assert not any(r.status == "TRUNCATED" for r in cov_p1)
            day1_bars = await p_parquet.read_bars(
                p_key_1d, start_ts=day1_s, end_ts=day1_e - 1, include_provisional=False
            )
            assert [b.time for b in day1_bars] == [day1_s]
            assert day1_bars[0].open == 6000.0
            assert day1_bars[0].high == 6012.0
            assert day1_bars[0].low == 5995.0
            assert day1_bars[0].close == 6008.0
            assert day1_bars[0].volume == pytest.approx(5.0 * len(day1_1m_bars))
            assert ("1d", day2_s, day2_e) in p_c_state.abandoned_repair_cooldowns

            # Immediate second pass WITHOUT clearing cooldowns makes ZERO REST calls.
            p_rest_calls.clear()
            still_corrupted_p1b = await p_svc._run_bounded_abandoned_repairs_for_contract(
                p_c_state,
                eff_now=t_now,
                expected_gen=p_svc._generation,
                expected_contract_gen=p_c_state.generation,
            )
            assert still_corrupted_p1b is True
            assert p_rest_calls == []

            # Sub-case 6: Clear cooldown and return a non-truncated valid 1d bar for Day 2 ->
            # writes normalized OHLCV to Parquet and commits COMPLETE.
            p_c_state.abandoned_repair_cooldowns.clear()
            p_rest_calls.clear()
            p_rest_truncated = False
            still_corrupted_p2 = await p_svc._run_bounded_abandoned_repairs_for_contract(
                p_c_state,
                eff_now=t_now,
                expected_gen=p_svc._generation,
                expected_contract_gen=p_c_state.generation,
            )
            assert still_corrupted_p2 is False
            assert p_rest_calls == [("1d", day2_s, day2_e + 4 * 3600)]
            cov_p2 = await p_sqlite.get_coverage_intervals(p_key_1d)
            assert not any(r.status == "CORRUPTED" for r in cov_p2)
            assert any(
                r.status == "COMPLETE"
                and r.quarantined_count == 0
                and r.start_ts <= day1_s
                and r.end_ts >= day2_e
                for r in cov_p2
            )
            both_bars = await p_parquet.read_bars(
                p_key_1d, start_ts=day1_s, end_ts=day2_e - 1, include_provisional=False
            )
            assert [b.time for b in both_bars] == [day1_s, day2_s]
            assert both_bars[1].open == 6010.0
            assert both_bars[1].high == 6025.0
            assert both_bars[1].low == 6005.0
            assert both_bars[1].close == 6020.0
            assert both_bars[1].volume == 250.0
    finally:
        p_sqlite.close()

    # 7) 1d truncated=True with mixed valid + defective (issues) bars aborts paired repair
    # BEFORE any Parquet write: CORRUPTED is preserved and 0 bars are written to Parquet.
    ti_settings, ti_sqlite, ti_coord, ti_parquet = _init_packet2d_stores(tmp_path, "trunc_issues")
    ti_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    ti_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        ti_s = _utc_ts(2026, 12, 8, 23, 0)
        ti_e = _utc_ts(2026, 12, 9, 22, 0)
        ti_gap_s = _utc_ts(2026, 12, 9, 14, 30)
        ti_gap_e = _utc_ts(2026, 12, 9, 14, 35)
        await ti_sqlite.record_coverage(ti_key_1m, ti_s, ti_gap_s, status="COMPLETE")
        await ti_sqlite.record_coverage(
            ti_key_1m, ti_gap_s, ti_gap_e, status="PROVIDER_GAP", provider_gap=True
        )
        await ti_sqlite.record_coverage(ti_key_1m, ti_gap_e, ti_e, status="COMPLETE")
        await ti_sqlite.upsert_watermark(ti_key_1m, ti_e - 60)
        await ti_sqlite.commit_quarantine_rule_a(
            ti_key_1d, ti_s, ti_e, quarantined_count=1, repair_reason="quarantine"
        )

        class _TruncMixedIssuesRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                del kw
                return PaginatedBarsResult(
                    raw_bars=[
                        _wire_bar(_utc_ts(2026, 12, 9, 0, 0), 6010.0, 6020.0, 6005.0, 6015.0, 80.0),
                        _wire_bar(_utc_ts(2026, 12, 9, 12, 0), 6010.0, 6000.0, 6005.0, 6015.0, 5.0),
                    ],
                    pages_fetched=1,
                    truncated=True,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        ti_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(ti_settings, client)
            await auth.login("alice", "key-packet2d-trunc-issues")
            ti_svc = LiveFeedService(
                ti_settings,
                auth,
                _TruncMixedIssuesRest(),
                ti_parquet,
                ti_sqlite,
                signalr_hub=cast(Any, ti_hub),
                coordinator=ti_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await ti_svc.set_active_contracts([CID_MES], live_mode=False)
            ti_c_state = ti_svc._contracts[CID_MES]
            still_corrupted_ti = await ti_svc._run_bounded_abandoned_repairs_for_contract(
                ti_c_state,
                eff_now=t_now,
                expected_gen=ti_svc._generation,
                expected_contract_gen=ti_c_state.generation,
            )
            assert still_corrupted_ti is True
            cov_ti = await ti_sqlite.get_coverage_intervals(ti_key_1d)
            assert any(
                r.status == "CORRUPTED" and r.start_ts == ti_s and r.end_ts == ti_e
                for r in cov_ti
            )
            assert (
                await ti_parquet.read_bars(
                    ti_key_1d, start_ts=ti_s, end_ts=ti_e - 1, include_provisional=False
                )
                == []
            )
    finally:
        ti_sqlite.close()

@pytest.mark.asyncio
async def test_packet2d_1d_multi_day_split_respects_pass_budget_and_p102_no_issues_on_trunc(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Disjoint 1d sub-spans cap single-pass REST calls at
    _MAX_ABANDONED_REPAIRS_PER_PASS (2) with per-sub-span cooldowns, and truncated=True +
    defective bars never call record_quality_issues (while generation bump during abort still
    raises _StaleGenerationAbort).

    Defect caught: Unbounded REST repair fan-out across multi-day spans, parent cooldown
    blocking subsequent days, or spurious quality_issues rows on truncated aborts.
    """
    t_now = _utc_ts(2026, 12, 16, 15, 0)  # 2026-12-16 10:00 ET
    # 8) When source repair splits a 5-day 1d span into 3 disjoint remaining CORRUPTED
    # sub-spans (Days 1, 3, 5 after healing Days 2 & 4), a single pass issues at most
    # _MAX_ABANDONED_REPAIRS_PER_PASS (2) REST repair calls.
    b_settings, b_sqlite, b_coord, b_parquet = _init_packet2d_stores(tmp_path, "budget_3split")
    b_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    b_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        span5_s = _utc_ts(2026, 11, 29, 23, 0)  # Sun Nov 29 18:00 ET (Mon session)
        span5_e = _utc_ts(2026, 12, 4, 22, 0)  # Fri Dec 4 17:00 ET
        tue_s, tue_e = _utc_ts(2026, 11, 30, 23, 0), _utc_ts(2026, 12, 1, 22, 0)
        thu_s, thu_e = _utc_ts(2026, 12, 2, 23, 0), _utc_ts(2026, 12, 3, 22, 0)

        bars_1m_partial = [
            OHLCVBar(ts, 6000.0, 6005.0, 5995.0, 6002.0, 5.0, is_closed=True)
            for seg_s, seg_e in ((tue_s, tue_e), (thu_s, thu_e))
            for ts in range(seg_s, seg_e, 60)
            if has_open_session_in_range(ts, ts + 60, root_symbol="MES")
        ]
        await b_parquet.upsert_bars(b_key_1m, bars_1m_partial, root_symbol="MES", now_utc=t_now)
        await b_sqlite.record_coverage(b_key_1m, span5_s, span5_e, status="COMPLETE")
        await b_sqlite.upsert_watermark(b_key_1m, span5_e - 60)
        await b_sqlite.commit_quarantine_rule_a(
            b_key_1d, span5_s, span5_e, quarantined_count=1, repair_reason="quarantine"
        )

        b_rest_calls: list[tuple[str, int, int]] = []

        class _BudgetSplitRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                b_rest_calls.append((str(kw["timeframe"]), s_ts, e_ts))
                if not has_open_session_in_range(s_ts, e_ts, root_symbol="MES"):
                    return PaginatedBarsResult(
                        raw_bars=[],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=True,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        b_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(b_settings, client)
            await auth.login("alice", "key-packet2d-budget")
            b_svc = LiveFeedService(
                b_settings,
                auth,
                _BudgetSplitRest(),
                b_parquet,
                b_sqlite,
                signalr_hub=cast(Any, b_hub),
                coordinator=b_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            monkeypatch.setattr(b_svc, "_mono_clock", lambda: 1000.0)
            await b_svc.set_active_contracts([CID_MES], live_mode=False)
            b_c_state = b_svc._contracts[CID_MES]
            mon_s, mon_e = _utc_ts(2026, 11, 29, 23, 0), _utc_ts(2026, 11, 30, 22, 0)
            wed_s, wed_e = _utc_ts(2026, 12, 1, 23, 0), _utc_ts(2026, 12, 2, 22, 0)
            fri_s, fri_e = _utc_ts(2026, 12, 3, 23, 0), _utc_ts(2026, 12, 4, 22, 0)

            still_corrupted_b = await b_svc._run_bounded_abandoned_repairs_for_contract(
                b_c_state,
                eff_now=t_now,
                expected_gen=b_svc._generation,
                expected_contract_gen=b_c_state.generation,
            )
            assert still_corrupted_b is True
            assert len(b_rest_calls) == 2
            assert ("1d", mon_s, mon_e) in b_c_state.abandoned_repair_cooldowns
            assert ("1d", span5_s, span5_e) not in b_c_state.abandoned_repair_cooldowns

            # Immediate Pass 2 (same mono_clock): skips failed Mon via sub-span cooldown,
            # reaches Wed (attempts capped at 2), and skips parent cooldown while budget
            # was exhausted so subsequent passes reach Fri.
            b_rest_calls.clear()
            await b_svc._run_bounded_abandoned_repairs_for_contract(
                b_c_state,
                eff_now=t_now,
                expected_gen=b_svc._generation,
                expected_contract_gen=b_c_state.generation,
            )
            assert len(b_rest_calls) == 2
            assert ("1d", mon_s, mon_e + 4 * 3600) not in b_rest_calls
            assert ("1d", wed_s, wed_e + 4 * 3600) in b_rest_calls
            assert ("1d", wed_s, wed_e) in b_c_state.abandoned_repair_cooldowns

            b_rest_calls.clear()
            await b_svc._run_bounded_abandoned_repairs_for_contract(
                b_c_state,
                eff_now=t_now,
                expected_gen=b_svc._generation,
                expected_contract_gen=b_c_state.generation,
            )
            assert len(b_rest_calls) == 2
            assert ("1d", mon_s, mon_e + 4 * 3600) not in b_rest_calls
            assert ("1d", wed_s, wed_e + 4 * 3600) not in b_rest_calls
            assert ("1d", fri_s, fri_e + 4 * 3600) in b_rest_calls
            assert ("1d", fri_s, fri_e) in b_c_state.abandoned_repair_cooldowns

            b_rest_calls.clear()
            await b_svc._run_bounded_abandoned_repairs_for_contract(
                b_c_state,
                eff_now=t_now,
                expected_gen=b_svc._generation,
                expected_contract_gen=b_c_state.generation,
            )
            thu_s_brk = _utc_ts(2026, 12, 2, 23, 0)
            assert b_rest_calls == [("1d", wed_e, thu_s_brk)]
    finally:
        b_sqlite.close()

    # 9) P1-F03-002 & P2-R04-003: On a 1d truncated=True + issues response,
    # record_quality_issues is NEVER called (even when abort succeeds cleanly with no
    # generation change), and a generation bump during abort still raises _StaleGenerationAbort.
    p102_settings, p102_sqlite, p102_coord, p102_parquet = _init_packet2d_stores(tmp_path, "p102")
    p102_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        p102_s = _utc_ts(2026, 12, 8, 23, 0)
        p102_e = _utc_ts(2026, 12, 9, 22, 0)
        await p102_sqlite.commit_quarantine_rule_a(
            p102_key_1d, p102_s, p102_e, quarantined_count=1, repair_reason="quarantine"
        )

        class _TruncIssuesRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                del kw
                return PaginatedBarsResult(
                    raw_bars=[
                        _wire_bar(_utc_ts(2026, 12, 9, 12, 0), 6010.0, 6000.0, 6005.0, 6015.0, 5.0)
                    ],
                    pages_fetched=1,
                    truncated=True,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        p102_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(p102_settings, client)
            await auth.login("alice", "key-packet2d-p102")
            p102_svc = LiveFeedService(
                p102_settings,
                auth,
                _TruncIssuesRest(),
                p102_parquet,
                p102_sqlite,
                signalr_hub=cast(Any, p102_hub),
                coordinator=p102_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await p102_svc.set_active_contracts([CID_MES], live_mode=False)
            p102_c_state = p102_svc._contracts[CID_MES]
            orig_abort = p102_sqlite.abort_abandoned_paired_repair
            orig_record_issues = p102_sqlite.record_quality_issues
            record_issue_calls = 0
            bump_in_abort = False

            async def _spy_abort(*args: Any, **kwargs: Any) -> bool:
                if bump_in_abort:
                    p102_c_state.generation += 1
                return await orig_abort(*args, **kwargs)

            async def _spy_record_issues(*args: Any, **kwargs: Any) -> Any:
                nonlocal record_issue_calls
                record_issue_calls += 1
                return await orig_record_issues(*args, **kwargs)

            monkeypatch.setattr(p102_sqlite, "abort_abandoned_paired_repair", _spy_abort)
            monkeypatch.setattr(p102_sqlite, "record_quality_issues", _spy_record_issues)

            # (a) Clean abort without generation change: returns False, never writes issues.
            ok_p102_clean = await p102_svc._repair_abandoned_span_via_rest(
                c_state=p102_c_state,
                key=p102_key_1d,
                tf="1d",
                span_s=p102_s,
                span_e=p102_e,
                eff_now=t_now,
                expected_gen=p102_svc._generation,
                expected_contract_gen=p102_c_state.generation,
            )
            assert ok_p102_clean is False
            assert record_issue_calls == 0

            # (b) Generation change during abort: raises _StaleGenerationAbort, no issues.
            bump_in_abort = True
            expected_p102_gen = p102_c_state.generation
            with pytest.raises(Exception) as exc_info:
                await p102_svc._repair_abandoned_span_via_rest(
                    c_state=p102_c_state,
                    key=p102_key_1d,
                    tf="1d",
                    span_s=p102_s,
                    span_e=p102_e,
                    eff_now=t_now,
                    expected_gen=p102_svc._generation,
                    expected_contract_gen=expected_p102_gen,
                )
            assert "_StaleGenerationAbort" in type(exc_info.value).__name__
            assert record_issue_calls == 0
    finally:
        p102_sqlite.close()

@pytest.mark.asyncio
async def test_packet2d_1d_r05_maintenance_break_and_midsession_neighbor_probe_guard(
    tmp_path: Path,
) -> None:
    """Contract: 1d spans starting at the 17:00 ET maintenance break enter neighbor probe and
    heal empty responses to PROVIDER_GAP, while mid-session multi-day slices with an
    overlapping neighbor bar fail closed (CORRUPTED preserved).

    Defect caught: False PROVIDER_GAP healing over live mid-session slices or failing to heal
    maintenance-break-anchored empty 1d spans.
    """
    t_now = _utc_ts(2026, 12, 16, 15, 0)  # 2026-12-16 10:00 ET
    # 10) P1-R05-001 & P2-R05-001:
    # (a) Remaining 1d span starting at 17:00 ET maintenance break (day1_e..day2_e) with
    #     empty 1d REST (provider_gap=True) enters neighbor probe and heals to PROVIDER_GAP.
    # (b) Exact mid-session multi-day span 2026-12-09T14:00Z..2026-12-10T22:00Z with empty
    #     1d REST (provider_gap=True) and probe returning Dec 9 bar FAILS CLOSED (CORRUPTED
    #     preserved, never PROVIDER_GAP or COMPLETE).
    r05_settings, r05_sqlite, r05_coord, r05_parquet = _init_packet2d_stores(tmp_path, "r05")
    r05_key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")
    try:
        maint_s = _utc_ts(2026, 12, 9, 22, 0)  # Dec 9 17:00 ET maintenance break
        maint_e = _utc_ts(2026, 12, 10, 22, 0)  # Dec 10 17:00 ET
        mid_slice_s = _utc_ts(2026, 12, 9, 14, 0)  # Dec 9 09:00 ET (mid-session)
        mid_slice_e = _utc_ts(2026, 12, 10, 22, 0)  # Dec 10 17:00 ET (multi-day)
        dec8_bar_ts = _utc_ts(2026, 12, 8, 0, 0)
        dec9_bar_ts = _utc_ts(2026, 12, 9, 0, 0)

        await r05_sqlite.commit_quarantine_rule_a(
            r05_key_1d, maint_s, maint_e, quarantined_count=1, repair_reason="quarantine"
        )
        await r05_sqlite.commit_quarantine_rule_a(
            r05_key_1d, mid_slice_s, mid_slice_e, quarantined_count=1, repair_reason="quarantine"
        )

        r05_calls: list[tuple[int, int]] = []
        probe_bars_override: list[dict[str, Any]] = [
            _wire_bar(dec8_bar_ts, 44100.0, 44150.0, 44050.0, 44120.0, 120.0)
        ]

        class _R05NeighborRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                r05_calls.append((s_ts, e_ts))
                if len(r05_calls) >= 2:
                    return PaginatedBarsResult(
                        raw_bars=list(probe_bars_override),
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=True,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        r05_hub = _StubHub([CID_MYM], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(r05_settings, client)
            await auth.login("alice", "key-packet2d-r05")
            r05_svc = LiveFeedService(
                r05_settings,
                auth,
                _R05NeighborRest(),
                r05_parquet,
                r05_sqlite,
                signalr_hub=cast(Any, r05_hub),
                coordinator=r05_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await r05_svc.set_active_contracts([CID_MYM], live_mode=False)
            r05_c_state = r05_svc._contracts[CID_MYM]

            # (a) 17:00 ET maintenance-break start -> heals via neighbor probe to PROVIDER_GAP.
            ok_maint = await r05_svc._repair_abandoned_span_via_rest(
                c_state=r05_c_state,
                key=r05_key_1d,
                tf="1d",
                span_s=maint_s,
                span_e=maint_e,
                eff_now=t_now,
                expected_gen=r05_svc._generation,
                expected_contract_gen=r05_c_state.generation,
            )
            assert ok_maint is True
            assert len(r05_calls) == 2
            cov_r05_a = await r05_sqlite.get_coverage_intervals(r05_key_1d)
            assert any(
                r.status == "PROVIDER_GAP"
                and r.provider_gap is True
                and r.start_ts == maint_s
                and r.end_ts == maint_e
                for r in cov_r05_a
            )

            # (b) Mid-session multi-day span 2026-12-09T14:00Z..2026-12-10T22:00Z with empty
            # 1d REST (provider_gap=True) and probe returning Dec 9 bar -> fails closed!
            r05_calls.clear()
            probe_bars_override[:] = [
                _wire_bar(dec9_bar_ts, 44100.0, 44150.0, 44050.0, 44120.0, 120.0)
            ]
            ok_mid = await r05_svc._repair_abandoned_span_via_rest(
                c_state=r05_c_state,
                key=r05_key_1d,
                tf="1d",
                span_s=mid_slice_s,
                span_e=mid_slice_e,
                eff_now=t_now,
                expected_gen=r05_svc._generation,
                expected_contract_gen=r05_c_state.generation,
            )
            assert ok_mid is False
            assert r05_calls == [(mid_slice_s, mid_slice_e + 4 * 3600)]
            cov_r05_b = await r05_sqlite.get_coverage_intervals(r05_key_1d)
            assert any(
                r.status == "CORRUPTED" and r.start_ts == mid_slice_s and r.end_ts == mid_slice_e
                for r in cov_r05_b
            )
            assert not any(
                r.status in {"PROVIDER_GAP", "COMPLETE"}
                and r.start_ts < mid_slice_e
                and r.end_ts > mid_slice_s
                and r.start_ts >= mid_slice_s
                for r in cov_r05_b
            )
            # Also verify _probe_empty_historical_1d_gap_liveness rejects Dec 9 overlapping bar.
            assert (
                await r05_svc._probe_empty_historical_1d_gap_liveness(
                    c_state=r05_c_state,
                    key=r05_key_1d,
                    span_s=mid_slice_s,
                    span_e=mid_slice_e,
                    eff_now=t_now,
                    expected_gen=r05_svc._generation,
                    expected_contract_gen=r05_c_state.generation,
                )
                is False
            )
    finally:
        r05_sqlite.close()

@pytest.mark.asyncio
async def test_packet2d_1d_atomic_per_day_split_protects_concurrent_complete_subspans(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Per-day atomic splitting across multi-day, maintenance-break, and mid-session
    1d CORRUPTED spans uses require_existing_corrupted=True so concurrently completed days
    stay COMPLETE with zero redundant REST queries or overwrites.

    Defect caught: Multi-day fallback REST repair overwriting concurrently completed COMPLETE
    sub-spans or mis-splitting maintenance-break / mid-session boundaries.
    """
    t_now = _utc_ts(2026, 12, 16, 15, 0)  # 2026-12-16 10:00 ET
    # 11) P2-F05-002: Per-day atomic splitting on 2-day 1d fallback ensures each day runs
    # its own single-day begin_paired_repair(require_existing_corrupted=True) so if Day 1
    # becomes COMPLETE before Day 1 REST runs, Day 1 stays COMPLETE and Day 2 still heals.
    f05_settings, f05_sqlite, f05_coord, f05_parquet = _init_packet2d_stores(tmp_path, "f05")
    f05_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    f05_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        f_d1_s = _utc_ts(2026, 12, 8, 23, 0)
        f_d1_e = _utc_ts(2026, 12, 9, 22, 0)
        f_d2_e = _utc_ts(2026, 12, 10, 22, 0)
        f_d2_mid = _utc_ts(2026, 12, 10, 0, 0)

        await f05_sqlite.record_coverage(f05_key_1m, f_d1_s, f_d1_s + 60, status="COMPLETE")
        await f05_sqlite.record_coverage(
            f05_key_1m, f_d1_s + 60, f_d2_e, status="PROVIDER_GAP", provider_gap=True
        )
        await f05_sqlite.upsert_watermark(f05_key_1m, f_d2_e - 60)
        await f05_sqlite.commit_quarantine_rule_a(
            f05_key_1d, f_d1_s, f_d2_e, quarantined_count=1, repair_reason="quarantine"
        )

        f05_rest_calls: list[tuple[int, int]] = []

        class _F05Rest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                f05_rest_calls.append((s_ts, e_ts))
                return PaginatedBarsResult(
                    raw_bars=[_wire_bar(f_d2_mid, 6030.0, 6040.0, 6025.0, 6035.0, 150.0)],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        f05_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(f05_settings, client)
            await auth.login("alice", "key-packet2d-f05")
            f05_svc = LiveFeedService(
                f05_settings,
                auth,
                _F05Rest(),
                f05_parquet,
                f05_sqlite,
                signalr_hub=cast(Any, f05_hub),
                coordinator=f05_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await f05_svc.set_active_contracts([CID_MES], live_mode=False)
            f05_c_state = f05_svc._contracts[CID_MES]
            orig_f05_from_source = f05_svc._repair_abandoned_span_from_source

            async def _noop_pw() -> None:
                return None

            async def _simulate_concurrent_day1_backfill(**kw: Any) -> bool:
                res = await orig_f05_from_source(**kw)
                # Concurrent backfill completes Day 1 via paired repair before fallback.
                f_conc = await f05_sqlite.begin_paired_repair(f05_key_1d, f_d1_s, f_d1_e)
                assert f_conc is not None
                assert (
                    await f05_sqlite.commit_paired_repair(
                        f05_key_1d,
                        f_d1_s,
                        f_d1_e,
                        fence_seq=f_conc,
                        parquet_write=_noop_pw,
                        terminal_status="COMPLETE",
                    )
                    is True
                )
                return res

            monkeypatch.setattr(
                f05_svc, "_repair_abandoned_span_from_source", _simulate_concurrent_day1_backfill
            )

            f_d2_s = _utc_ts(2026, 12, 9, 23, 0)
            await f05_svc._run_bounded_abandoned_repairs_for_contract(
                f05_c_state,
                eff_now=t_now,
                expected_gen=f05_svc._generation,
                expected_contract_gen=f05_c_state.generation,
            )
            # Only closed break + Day 2 were queried via REST because Day 1 was COMPLETE!
            assert f05_rest_calls == [
                (f_d1_e, f_d2_s),
                (f_d2_s, f_d2_e + 4 * 3600),
            ]
            cov_f05 = await f05_sqlite.get_coverage_intervals(f05_key_1d)
            assert not any(r.status == "CORRUPTED" for r in cov_f05)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= f_d1_s and r.end_ts >= f_d2_e
                for r in cov_f05
            )
    finally:
        f05_sqlite.close()

    # 12) P1-F03-001: Span starting at 17:00 ET maintenance break (22:00Z..next 22:00Z)
    # splits into (22:00Z, 23:00Z) + (23:00Z, next 22:00Z); if Day 2 [23:00Z, next 22:00Z)
    # is concurrently committed COMPLETE right before begin_paired_repair, Day 2 stays
    # COMPLETE and is NEVER overwritten (0 REST calls for Day 2).
    f03_settings, f03_sqlite, f03_coord, f03_parquet = _init_packet2d_stores(tmp_path, "f03")
    f03_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    f03_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        m_brk_s = _utc_ts(2026, 12, 9, 22, 0)
        d2_open = _utc_ts(2026, 12, 9, 23, 0)
        d2_close = _utc_ts(2026, 12, 10, 22, 0)
        await f03_sqlite.record_coverage(f03_key_1m, m_brk_s, d2_open, status="COMPLETE")
        await f03_sqlite.record_coverage(
            f03_key_1m, d2_open, d2_close, status="PROVIDER_GAP", provider_gap=True
        )
        await f03_sqlite.upsert_watermark(f03_key_1m, d2_close - 60)
        await f03_sqlite.commit_quarantine_rule_a(
            f03_key_1d, m_brk_s, d2_close, quarantined_count=1, repair_reason="quarantine"
        )

        f03_rest_calls: list[tuple[int, int]] = []

        class _F03EmptyRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                f03_rest_calls.append((int(kw["start_ts"]), int(kw["end_ts"])))
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=True,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        f03_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(f03_settings, client)
            await auth.login("alice", "key-packet2d-f03")
            f03_svc = LiveFeedService(
                f03_settings,
                auth,
                _F03EmptyRest(),
                f03_parquet,
                f03_sqlite,
                signalr_hub=cast(Any, f03_hub),
                coordinator=f03_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await f03_svc.set_active_contracts([CID_MES], live_mode=False)
            f03_c_state = f03_svc._contracts[CID_MES]
            orig_begin_repair = f03_sqlite.begin_paired_repair
            injected_concurrent_d2 = False

            async def _noop_f03_pw() -> None:
                return None

            async def _concurrent_d2_on_begin(
                b_key: StorageDatasetKey,
                b_s: int,
                b_e: int,
                *,
                require_existing_corrupted: bool = False,
                preserve_complete_subspans: bool = False,
            ) -> int | None:
                nonlocal injected_concurrent_d2
                if b_s == d2_open and b_e == d2_close and not injected_concurrent_d2:
                    injected_concurrent_d2 = True
                    f_conc_d2 = await orig_begin_repair(
                        b_key,
                        b_s,
                        b_e,
                        require_existing_corrupted=require_existing_corrupted,
                        preserve_complete_subspans=preserve_complete_subspans,
                    )
                    assert f_conc_d2 is not None
                    assert (
                        await f03_sqlite.commit_paired_repair(
                            b_key,
                            b_s,
                            b_e,
                            fence_seq=f_conc_d2,
                            parquet_write=_noop_f03_pw,
                            terminal_status="COMPLETE",
                        )
                        is True
                    )
                return await orig_begin_repair(
                    b_key,
                    b_s,
                    b_e,
                    require_existing_corrupted=require_existing_corrupted,
                    preserve_complete_subspans=preserve_complete_subspans,
                )

            monkeypatch.setattr(f03_sqlite, "begin_paired_repair", _concurrent_d2_on_begin)
            await f03_svc._run_bounded_abandoned_repairs_for_contract(
                f03_c_state,
                eff_now=t_now,
                expected_gen=f03_svc._generation,
                expected_contract_gen=f03_c_state.generation,
            )
            assert injected_concurrent_d2 is True
            assert f03_rest_calls == [(m_brk_s, d2_open)]
            cov_f03 = await f03_sqlite.get_coverage_intervals(f03_key_1d)
            assert not any(r.status == "CORRUPTED" for r in cov_f03)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= m_brk_s and r.end_ts >= d2_close
                for r in cov_f03
            )
    finally:
        f03_sqlite.close()

    # 13) P1-R05-001 & P2-R04-001: Mid-session CORRUPTED span [2026-12-09T14:00Z,
    # 2026-12-10T22:00Z) splits (14:00Z, 23:00Z) cleanly at 22:00Z into (14:00Z, 22:00Z)
    # + (22:00Z, 23:00Z); if Day 1 [2026-12-08T23:00Z, 2026-12-09T22:00Z) is concurrently
    # committed COMPLETE right before begin_paired_repair, Day 1 remains 100% COMPLETE
    # (never cut at 14:00Z) and 0 REST calls occur for (14:00Z, 22:00Z).
    ms_settings, ms_sqlite, ms_coord, ms_parquet = _init_packet2d_stores(tmp_path, "ms_split")
    ms_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    ms_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        ms_d1_s = _utc_ts(2026, 12, 8, 23, 0)
        ms_d1_e = _utc_ts(2026, 12, 9, 22, 0)
        ms_mid_s = _utc_ts(2026, 12, 9, 14, 0)
        ms_d2_s = _utc_ts(2026, 12, 9, 23, 0)
        ms_d2_e = _utc_ts(2026, 12, 10, 22, 0)
        ms_d2_mid = _utc_ts(2026, 12, 10, 0, 0)

        await ms_sqlite.record_coverage(ms_key_1m, ms_d1_s, ms_mid_s, status="COMPLETE")
        await ms_sqlite.record_coverage(
            ms_key_1m, ms_mid_s, ms_d2_e, status="PROVIDER_GAP", provider_gap=True
        )
        await ms_sqlite.upsert_watermark(ms_key_1m, ms_d2_e - 60)
        await ms_sqlite.commit_quarantine_rule_a(
            ms_key_1d, ms_mid_s, ms_d2_e, quarantined_count=1, repair_reason="quarantine"
        )

        ms_rest_calls: list[tuple[int, int]] = []

        class _MsSplitRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                ms_rest_calls.append((s_ts, e_ts))
                if not has_open_session_in_range(s_ts, e_ts, root_symbol="MES"):
                    return PaginatedBarsResult(
                        raw_bars=[],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return PaginatedBarsResult(
                    raw_bars=[_wire_bar(ms_d2_mid, 6010.0, 6025.0, 6005.0, 6020.0, 250.0)],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        ms_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(ms_settings, client)
            await auth.login("alice", "key-packet2d-ms-split")
            ms_svc = LiveFeedService(
                ms_settings,
                auth,
                _MsSplitRest(),
                ms_parquet,
                ms_sqlite,
                signalr_hub=cast(Any, ms_hub),
                coordinator=ms_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await ms_svc.set_active_contracts([CID_MES], live_mode=False)
            ms_c_state = ms_svc._contracts[CID_MES]
            orig_ms_begin = ms_sqlite.begin_paired_repair
            injected_ms_d1 = False

            async def _noop_ms_pw() -> None:
                return None

            async def _concurrent_ms_d1_on_begin(
                b_key: StorageDatasetKey,
                b_s: int,
                b_e: int,
                *,
                require_existing_corrupted: bool = False,
                preserve_complete_subspans: bool = False,
            ) -> int | None:
                nonlocal injected_ms_d1
                if b_s == ms_mid_s and not injected_ms_d1:
                    injected_ms_d1 = True
                    f_conc_d1 = await orig_ms_begin(
                        b_key,
                        ms_d1_s,
                        ms_d1_e,
                        require_existing_corrupted=True,
                        preserve_complete_subspans=preserve_complete_subspans,
                    )
                    assert f_conc_d1 is not None
                    assert (
                        await ms_sqlite.commit_paired_repair(
                            b_key,
                            ms_d1_s,
                            ms_d1_e,
                            fence_seq=f_conc_d1,
                            parquet_write=_noop_ms_pw,
                            terminal_status="COMPLETE",
                        )
                        is True
                    )
                return await orig_ms_begin(
                    b_key,
                    b_s,
                    b_e,
                    require_existing_corrupted=require_existing_corrupted,
                    preserve_complete_subspans=preserve_complete_subspans,
                )

            monkeypatch.setattr(ms_sqlite, "begin_paired_repair", _concurrent_ms_d1_on_begin)
            await ms_svc._run_bounded_abandoned_repairs_for_contract(
                ms_c_state,
                eff_now=t_now,
                expected_gen=ms_svc._generation,
                expected_contract_gen=ms_c_state.generation,
            )
            assert injected_ms_d1 is True
            # (14:00Z, 22:00Z) had 0 REST calls; only (22:00Z, 23:00Z) ran (attempts hit 2
            # after skipping (14:00Z, 22:00Z) as attempt 1, then (22:00Z, 23:00Z) attempt 2).
            assert all(s_ts != ms_mid_s for s_ts, _ in ms_rest_calls)
            assert ms_rest_calls == [(ms_d1_e, ms_d2_s)]
            cov_ms = await ms_sqlite.get_coverage_intervals(ms_key_1d)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= ms_d1_s and r.end_ts >= ms_d2_s
                for r in cov_ms
            )
            assert not any(
                r.status == "CORRUPTED" and r.start_ts < ms_d1_e and r.end_ts > ms_d1_s
                for r in cov_ms
            )

            # Verify [2026-12-09T14:00Z, 2026-12-10T14:00Z) splits into the exact 3 spans
            # [(14:00Z, 22:00Z), (22:00Z, 23:00Z), (23:00Z, 14:00Z)] and protects concurrent
            # Day-2 COMPLETE [2026-12-09T23:00Z, 2026-12-10T22:00Z).
            from app.services.live_feed_service import _split_1d_atomic_spans

            ms_d2_mid_end = _utc_ts(2026, 12, 10, 14, 0)
            assert _split_1d_atomic_spans(
                ms_mid_s, ms_d2_mid_end, root_symbol="MES"
            ) == [
                (ms_mid_s, ms_d1_e),
                (ms_d1_e, ms_d2_s),
                (ms_d2_s, ms_d2_mid_end),
            ]
    finally:
        ms_sqlite.close()

    # Sub-case 13b: [2026-12-09T14:00Z, 2026-12-10T14:00Z) with concurrent Day-2 COMPLETE
    # [2026-12-09T23:00Z, 2026-12-10T22:00Z) before begin_paired_repair preserves Day 2
    # 100% COMPLETE (never overwritten).
    ms2_settings, ms2_sqlite, ms2_coord, ms2_parquet = _init_packet2d_stores(tmp_path, "ms2_split")
    ms2_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    ms2_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        ms2_d1_s = _utc_ts(2026, 12, 8, 23, 0)
        ms2_d1_e = _utc_ts(2026, 12, 9, 22, 0)
        ms2_mid_s = _utc_ts(2026, 12, 9, 14, 0)
        ms2_d2_s = _utc_ts(2026, 12, 9, 23, 0)
        ms2_d2_mid_e = _utc_ts(2026, 12, 10, 14, 0)
        ms2_d2_e = _utc_ts(2026, 12, 10, 22, 0)

        await ms2_sqlite.record_coverage(ms2_key_1m, ms2_d1_s, ms2_mid_s, status="COMPLETE")
        await ms2_sqlite.record_coverage(
            ms2_key_1m, ms2_mid_s, ms2_d2_e, status="PROVIDER_GAP", provider_gap=True
        )
        await ms2_sqlite.upsert_watermark(ms2_key_1m, ms2_d2_e - 60)
        await ms2_sqlite.commit_quarantine_rule_a(
            ms2_key_1d, ms2_mid_s, ms2_d2_mid_e, quarantined_count=1, repair_reason="quarantine"
        )

        ms2_rest_calls: list[tuple[int, int]] = []

        class _Ms2Rest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                ms2_rest_calls.append((s_ts, e_ts))
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=has_open_session_in_range(s_ts, e_ts, root_symbol="MES"),
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        ms2_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(ms2_settings, client)
            await auth.login("alice", "key-packet2d-ms2")
            ms2_svc = LiveFeedService(
                ms2_settings,
                auth,
                _Ms2Rest(),
                ms2_parquet,
                ms2_sqlite,
                signalr_hub=cast(Any, ms2_hub),
                coordinator=ms2_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await ms2_svc.set_active_contracts([CID_MES], live_mode=False)
            ms2_c_state = ms2_svc._contracts[CID_MES]
            # Cool down (14:00Z, 22:00Z) so Pass 1 reaches (22:00Z, 23:00Z) & (23:00Z, 14:00Z).
            ms2_c_state.abandoned_repair_cooldowns[("1d", ms2_mid_s, ms2_d1_e)] = 10**12
            orig_ms2_begin = ms2_sqlite.begin_paired_repair
            injected_ms2_d2 = False

            async def _noop_ms2_pw() -> None:
                return None

            async def _concurrent_ms2_d2_on_begin(
                b_key: StorageDatasetKey,
                b_s: int,
                b_e: int,
                *,
                require_existing_corrupted: bool = False,
                preserve_complete_subspans: bool = False,
            ) -> int | None:
                nonlocal injected_ms2_d2
                if b_s == ms2_d2_s and not injected_ms2_d2:
                    injected_ms2_d2 = True
                    f_conc_d2 = await orig_ms2_begin(
                        b_key,
                        ms2_d2_s,
                        ms2_d2_mid_e,
                        require_existing_corrupted=True,
                        preserve_complete_subspans=preserve_complete_subspans,
                    )
                    assert f_conc_d2 is not None
                    assert (
                        await ms2_sqlite.commit_paired_repair(
                            b_key,
                            ms2_d2_s,
                            ms2_d2_mid_e,
                            fence_seq=f_conc_d2,
                            parquet_write=_noop_ms2_pw,
                            terminal_status="COMPLETE",
                        )
                        is True
                    )
                return await orig_ms2_begin(
                    b_key,
                    b_s,
                    b_e,
                    require_existing_corrupted=require_existing_corrupted,
                    preserve_complete_subspans=preserve_complete_subspans,
                )

            monkeypatch.setattr(ms2_sqlite, "begin_paired_repair", _concurrent_ms2_d2_on_begin)
            await ms2_svc._run_bounded_abandoned_repairs_for_contract(
                ms2_c_state,
                eff_now=t_now,
                expected_gen=ms2_svc._generation,
                expected_contract_gen=ms2_c_state.generation,
            )
            assert injected_ms2_d2 is True
            assert ms2_rest_calls == [(ms2_d1_e, ms2_d2_s)]
            cov_ms2 = await ms2_sqlite.get_coverage_intervals(ms2_key_1d)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= ms2_d1_e and r.end_ts >= ms2_d2_mid_e
                for r in cov_ms2
            )
    finally:
        ms2_sqlite.close()

@pytest.mark.asyncio
async def test_packet2d_1d_cooldown_refund_and_concurrent_completion_cursor_advance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Cooled-down 1d parents refund attempt budget to subsequent timeframes without
    stamping parent cooldowns, disjoint sub-span cooldowns never leak/extend across days, and
    concurrently completed 1d spans advance abandoned_repair_cursor by candidates_processed.

    Defect caught: Parent 1d cooldown starvation blocking 5m/15m repairs, extending cooled
    sub-span expiries, or cursor drift skipping 1h repairs after concurrent completion.
    """
    t_now = _utc_ts(2026, 12, 16, 15, 0)  # 2026-12-16 10:00 ET
    # 14) P1-F03-002 & P2-F03-002: When a 1d parent has all its sub-spans in cooldown
    # and two eligible candidates (5m, 15m) follow in the same pass, the parent's attempts
    # slot is refunded so BOTH 5m and 15m execute in that pass, and the 1d parent does NOT
    # receive a new parent cooldown.
    cd_settings, cd_sqlite, cd_coord, cd_parquet = _init_packet2d_stores(tmp_path, "cd_refund")
    cd_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    cd_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    cd_key_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
    cd_key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    try:
        cd_d1_s = _utc_ts(2026, 12, 8, 23, 0)
        cd_d1_e = _utc_ts(2026, 12, 9, 22, 0)
        cd_d2_s = _utc_ts(2026, 12, 9, 23, 0)
        cd_d2_e = _utc_ts(2026, 12, 10, 22, 0)
        cd_5m_s, cd_5m_e = _utc_ts(2026, 12, 9, 14, 30), _utc_ts(2026, 12, 9, 14, 35)
        cd_15m_s, cd_15m_e = _utc_ts(2026, 12, 9, 14, 30), _utc_ts(2026, 12, 9, 14, 45)

        await cd_sqlite.record_coverage(cd_key_1m, cd_d1_s, cd_d1_s + 60, status="COMPLETE")
        await cd_sqlite.record_coverage(
            cd_key_1m, cd_d1_s + 60, cd_d2_e, status="PROVIDER_GAP", provider_gap=True
        )
        await cd_sqlite.upsert_watermark(cd_key_1m, cd_d2_e - 60)
        await cd_sqlite.commit_quarantine_rule_a(
            cd_key_1d, cd_d1_s, cd_d2_e, quarantined_count=1, repair_reason="quarantine"
        )
        f_cd5 = await cd_sqlite.begin_paired_repair(cd_key_5m, cd_5m_s, cd_5m_e)
        assert await cd_sqlite.abort_abandoned_paired_repair(cd_key_5m, f_cd5) is True
        f_cd15 = await cd_sqlite.begin_paired_repair(cd_key_15m, cd_15m_s, cd_15m_e)
        assert await cd_sqlite.abort_abandoned_paired_repair(cd_key_15m, f_cd15) is True

        cd_rest_tfs: list[str] = []

        class _CdRefundRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                cd_rest_tfs.append(str(kw["timeframe"]))
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=True,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        cd_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(cd_settings, client)
            await auth.login("alice", "key-packet2d-cd-refund")
            cd_svc = LiveFeedService(
                cd_settings,
                auth,
                _CdRefundRest(),
                cd_parquet,
                cd_sqlite,
                signalr_hub=cast(Any, cd_hub),
                coordinator=cd_coord,
                recovery_timeframes=("1m", "1d", "5m", "15m"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            monkeypatch.setattr(cd_svc, "_mono_clock", lambda: 1000.0)
            await cd_svc.set_active_contracts([CID_MES], live_mode=False)
            cd_c_state = cd_svc._contracts[CID_MES]
            # Put ALL 1d sub-spans into active cooldown while keeping parent 1d span uncooled.
            cd_c_state.abandoned_repair_cooldowns[("1d", cd_d1_s, cd_d1_e)] = 1500.0
            cd_c_state.abandoned_repair_cooldowns[("1d", cd_d1_e, cd_d2_s)] = 1500.0
            cd_c_state.abandoned_repair_cooldowns[("1d", cd_d2_s, cd_d2_e)] = 1500.0

            await cd_svc._run_bounded_abandoned_repairs_for_contract(
                cd_c_state,
                eff_now=t_now,
                expected_gen=cd_svc._generation,
                expected_contract_gen=cd_c_state.generation,
            )
            assert cd_rest_tfs == ["5m", "15m"]
            assert ("1d", cd_d1_s, cd_d2_e) not in cd_c_state.abandoned_repair_cooldowns
    finally:
        cd_sqlite.close()

    # 15) P1-F03-001 & P2-F03-001: When remaining CORRUPTED has 2 disjoint days A & B,
    # A has a short cooldown expiring at t=1001, and B fails REST at t=1000, A's cooldown
    # remains 1001 (NOT extended to 1120), B's cooldown is 1120, parent cooldown is NOT
    # stamped, and at t=1002 Pass 2 immediately attempts A while skipping B.
    ab_settings, ab_sqlite, ab_coord, ab_parquet = _init_packet2d_stores(tmp_path, "ab_cd")
    ab_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    ab_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    try:
        ab_a_s, ab_a_e = _utc_ts(2026, 12, 7, 23, 0), _utc_ts(2026, 12, 8, 22, 0)
        ab_b_s, ab_b_e = _utc_ts(2026, 12, 9, 23, 0), _utc_ts(2026, 12, 10, 22, 0)

        await ab_sqlite.record_coverage(ab_key_1m, ab_a_s, ab_a_s + 60, status="COMPLETE")
        await ab_sqlite.record_coverage(
            ab_key_1m, ab_a_s + 60, ab_b_e, status="PROVIDER_GAP", provider_gap=True
        )
        await ab_sqlite.upsert_watermark(ab_key_1m, ab_b_e - 60)
        await ab_sqlite.commit_quarantine_rule_a(
            ab_key_1d, ab_a_s, ab_b_e, quarantined_count=1, repair_reason="quarantine"
        )

        async def _noop_ab_pw() -> None:
            return None

        ab_rest_calls: list[tuple[int, int]] = []

        class _AbRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                ab_rest_calls.append((int(kw["start_ts"]), int(kw["end_ts"])))
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=True,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        ab_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(ab_settings, client)
            await auth.login("alice", "key-packet2d-ab-cd")
            ab_svc = LiveFeedService(
                ab_settings,
                auth,
                _AbRest(),
                ab_parquet,
                ab_sqlite,
                signalr_hub=cast(Any, ab_hub),
                coordinator=ab_coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            now_m = 1000.0
            monkeypatch.setattr(ab_svc, "_mono_clock", lambda: now_m)
            await ab_svc.set_active_contracts([CID_MES], live_mode=False)
            ab_c_state = ab_svc._contracts[CID_MES]
            ab_c_state.abandoned_repair_cooldowns[("1d", ab_a_s, ab_a_e)] = 1001.0

            async def _ab_partial_from_source(**kw: Any) -> bool:
                del kw
                f_in = await ab_sqlite.begin_paired_repair(ab_key_1d, ab_a_e, ab_b_s)
                if f_in is not None:
                    await ab_sqlite.commit_paired_repair(
                        ab_key_1d,
                        ab_a_e,
                        ab_b_s,
                        fence_seq=f_in,
                        parquet_write=_noop_ab_pw,
                        terminal_status="COMPLETE",
                    )
                return False

            monkeypatch.setattr(
                ab_svc, "_repair_abandoned_span_from_source", _ab_partial_from_source
            )
            await ab_svc._run_bounded_abandoned_repairs_for_contract(
                ab_c_state,
                eff_now=t_now,
                expected_gen=ab_svc._generation,
                expected_contract_gen=ab_c_state.generation,
            )
            assert ab_rest_calls == [(ab_b_s, ab_b_e + 4 * 3600)]
            assert ab_c_state.abandoned_repair_cooldowns[("1d", ab_a_s, ab_a_e)] == 1001.0
            assert ab_c_state.abandoned_repair_cooldowns[("1d", ab_b_s, ab_b_e)] == 1120.0
            assert ("1d", ab_a_s, ab_b_e) not in ab_c_state.abandoned_repair_cooldowns

            # At t=1002, Pass 2 immediately attempts A while skipping B!
            now_m = 1002.0
            ab_rest_calls.clear()
            await ab_svc._run_bounded_abandoned_repairs_for_contract(
                ab_c_state,
                eff_now=t_now,
                expected_gen=ab_svc._generation,
                expected_contract_gen=ab_c_state.generation,
            )
            assert ab_rest_calls == [(ab_a_s, ab_a_e + 4 * 3600)]
            assert ab_c_state.abandoned_repair_cooldowns[("1d", ab_a_s, ab_a_e)] == 1122.0
            assert ab_c_state.abandoned_repair_cooldowns[("1d", ab_b_s, ab_b_e)] == 1120.0
    finally:
        ab_sqlite.close()

    # 16) P1-F03-001 & P2-F03-001: When 1d coverage is concurrently completed (COMPLETE)
    # between source repair and fallback, repaired=True, no cooldown is set on 1d,
    # unresolved_gaps is not incremented by 1d, both subsequent candidates (5m, 15m)
    # execute in the same pass, and abandoned_repair_cursor advances by candidates_processed.
    c16_settings, c16_sqlite, c16_coord, c16_parquet = _init_packet2d_stores(tmp_path, "c16")
    c16_key_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
    c16_key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    c16_key_5m = StorageDatasetKey("topstepx", False, CID_MES, "5m")
    c16_key_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
    c16_key_1h = StorageDatasetKey("topstepx", False, CID_MES, "1h")
    try:
        c16_d_s, c16_d_e = _utc_ts(2026, 12, 8, 23, 0), _utc_ts(2026, 12, 9, 22, 0)
        c16_5m_s, c16_5m_e = _utc_ts(2026, 12, 9, 14, 30), _utc_ts(2026, 12, 9, 14, 35)
        c16_15m_s, c16_15m_e = _utc_ts(2026, 12, 9, 14, 30), _utc_ts(2026, 12, 9, 14, 45)
        c16_1h_s, c16_1h_e = _utc_ts(2026, 12, 9, 14, 0), _utc_ts(2026, 12, 9, 15, 0)

        await c16_sqlite.record_coverage(c16_key_1m, c16_d_s, c16_d_s + 60, status="COMPLETE")
        await c16_sqlite.record_coverage(
            c16_key_1m, c16_d_s + 60, c16_d_e, status="PROVIDER_GAP", provider_gap=True
        )
        await c16_sqlite.upsert_watermark(c16_key_1m, c16_d_e - 60)
        await c16_sqlite.commit_quarantine_rule_a(
            c16_key_1d, c16_d_s, c16_d_e, quarantined_count=1, repair_reason="quarantine"
        )
        f_c5 = await c16_sqlite.begin_paired_repair(c16_key_5m, c16_5m_s, c16_5m_e)
        assert await c16_sqlite.abort_abandoned_paired_repair(c16_key_5m, f_c5) is True
        f_c15 = await c16_sqlite.begin_paired_repair(c16_key_15m, c16_15m_s, c16_15m_e)
        assert await c16_sqlite.abort_abandoned_paired_repair(c16_key_15m, f_c15) is True
        f_c1h = await c16_sqlite.begin_paired_repair(c16_key_1h, c16_1h_s, c16_1h_e)
        assert await c16_sqlite.abort_abandoned_paired_repair(c16_key_1h, f_c1h) is True

        c16_rest_tfs: list[str] = []

        class _C16Rest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                c16_rest_tfs.append(tf)
                if tf == "5m":
                    return PaginatedBarsResult(
                        raw_bars=[_wire_bar(c16_5m_s, 6010.0, 6012.0, 6009.0, 6011.0, 10.0)],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                if tf == "15m":
                    return PaginatedBarsResult(
                        raw_bars=[_wire_bar(c16_15m_s, 6010.0, 6012.0, 6009.0, 6011.0, 30.0)],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return PaginatedBarsResult(
                    raw_bars=[_wire_bar(c16_1h_s, 6010.0, 6012.0, 6009.0, 6011.0, 60.0)],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        c16_hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(c16_settings, client)
            await auth.login("alice", "key-packet2d-c16")
            c16_svc = LiveFeedService(
                c16_settings,
                auth,
                _C16Rest(),
                c16_parquet,
                c16_sqlite,
                signalr_hub=cast(Any, c16_hub),
                coordinator=c16_coord,
                recovery_timeframes=("1m", "1d", "5m", "15m", "1h"),
                scanner_enabled=False,
                clock=lambda: t_now,
            )
            await c16_svc.set_active_contracts([CID_MES], live_mode=False)
            c16_c_state = c16_svc._contracts[CID_MES]
            orig_c16_from_source = c16_svc._repair_abandoned_span_from_source

            async def _noop_c16_pw() -> None:
                return None

            async def _complete_1d_after_source(**kw: Any) -> bool:
                res = await orig_c16_from_source(**kw)
                f_conc = await c16_sqlite.begin_paired_repair(c16_key_1d, c16_d_s, c16_d_e)
                if f_conc is not None:
                    await c16_sqlite.commit_paired_repair(
                        c16_key_1d,
                        c16_d_s,
                        c16_d_e,
                        fence_seq=f_conc,
                        parquet_write=_noop_c16_pw,
                        terminal_status="COMPLETE",
                    )
                return res

            monkeypatch.setattr(
                c16_svc, "_repair_abandoned_span_from_source", _complete_1d_after_source
            )
            still_corrupted_c16 = await c16_svc._run_bounded_abandoned_repairs_for_contract(
                c16_c_state,
                eff_now=t_now,
                expected_gen=c16_svc._generation,
                expected_contract_gen=c16_c_state.generation,
            )
            assert still_corrupted_c16 is True
            assert c16_rest_tfs == ["5m", "15m"]
            assert ("1d", c16_d_s, c16_d_e) not in c16_c_state.abandoned_repair_cooldowns
            assert c16_c_state.unresolved_gaps == 0
            # Cursor advanced by candidates_processed (3: 1d, 5m, 15m) -> 3 % 4 == 3 (1h), not 2!
            assert c16_c_state.abandoned_repair_cursor == 3

            # Pass 2 immediately heals the remaining 1h candidate.
            c16_rest_tfs.clear()
            still_corrupted_c16_p2 = await c16_svc._run_bounded_abandoned_repairs_for_contract(
                c16_c_state,
                eff_now=t_now,
                expected_gen=c16_svc._generation,
                expected_contract_gen=c16_c_state.generation,
            )
            assert still_corrupted_c16_p2 is False
            assert c16_rest_tfs == ["1h"]
    finally:
        c16_sqlite.close()


@pytest.mark.asyncio
async def test_packet2e_1d_rest_end_pad_crosses_utc_midnight_for_single_day_span(
    tmp_path: Path,
) -> None:
    """Contract: _repair_abandoned_span_via_rest pads 1d REST end_ts by +4h clamped to
    max(span_e, min(eff_now, span_e + 4 * 3600)) so single-day CME Globex 1d spans ending
    at 22:00Z EST / 21:00Z EDT cross UTC midnight (00:00Z) to retrieve TopstepX's 00:00Z
    bar, while keeping closed_bars strictly within [span_s, span_e) and leaving non-1d
    abandoned repairs unpadded at exact span_e.

    Defect caught: Querying TopstepX 1d REST with unpadded end_ts=22:00Z returns 0 bars
    (provider_gap=True) because TopstepX indexes 1d bars at 00:00Z UTC midnight.
    """
    settings = Settings(data_dir=tmp_path / "p2e" / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "p2e" / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")
    key_1m = StorageDatasetKey("topstepx", False, CID_MYM, "1m")

    try:
        span_s = _utc_ts(2026, 12, 6, 23, 0)  # Dec 6 18:00 ET
        span_e = _utc_ts(2026, 12, 7, 22, 0)  # Dec 7 17:00 ET
        dec7_mid = _utc_ts(2026, 12, 7, 0, 0)
        dec8_mid = _utc_ts(2026, 12, 8, 0, 0)
        eff_now_hist = _utc_ts(2026, 12, 16, 15, 0)

        await sqlite.commit_quarantine_rule_a(
            key_1d, span_s, span_e, quarantined_count=1, repair_reason="quarantine"
        )

        recent_s = _utc_ts(2026, 12, 7, 23, 0)
        recent_e = _utc_ts(2026, 12, 8, 22, 0)
        eff_now_recent = _utc_ts(2026, 12, 8, 23, 30)  # < recent_e + 4h
        await sqlite.commit_quarantine_rule_a(
            key_1d, recent_s, recent_e, quarantined_count=1, repair_reason="quarantine"
        )

        m1_s = _utc_ts(2026, 12, 7, 14, 30)
        m1_e = _utc_ts(2026, 12, 7, 14, 35)
        f_1m = await sqlite.begin_paired_repair(key_1m, m1_s, m1_e)
        assert f_1m is not None
        assert await sqlite.abort_abandoned_paired_repair(key_1m, f_1m) is True

        rest_calls: list[tuple[str, int, int]] = []
        include_extra_next_day = False

        class _UtcMidnightRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                rest_calls.append((tf, s_ts, e_ts))
                if tf == "1d":
                    if s_ts == span_s and e_ts >= dec8_mid:
                        bars = [_wire_bar(dec7_mid, 51291.0, 51400.0, 50809.0, 50876.0, 1168.0)]
                        if include_extra_next_day:
                            bars.append(
                                _wire_bar(dec8_mid, 51000.0, 51100.0, 50900.0, 51050.0, 500.0)
                            )
                        return PaginatedBarsResult(
                            raw_bars=bars,
                            pages_fetched=1,
                            truncated=False,
                            provider_gap=False,
                            earliest_bar_time=None,
                            latest_bar_time=None,
                        )
                    return PaginatedBarsResult(
                        raw_bars=[],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=has_open_session_in_range(s_ts, e_ts, root_symbol="MYM"),
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return PaginatedBarsResult(
                    raw_bars=[
                        _wire_bar(ts, 51000.0, 51010.0, 50990.0, 51005.0, 5.0)
                        for ts in range(s_ts, e_ts, 60)
                    ],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub = _StubHub([CID_MYM], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-packet2e")
            svc = LiveFeedService(
                settings,
                auth,
                _UtcMidnightRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "1d"),
                scanner_enabled=False,
                clock=lambda: eff_now_hist,
            )
            await svc.set_active_contracts([CID_MYM], live_mode=False)
            c_state = svc._contracts[CID_MYM]

            # 1) Historical single-day 1d span heals COMPLETE using +4h padded end_ts.
            healed = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1d,
                tf="1d",
                span_s=span_s,
                span_e=span_e,
                eff_now=eff_now_hist,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert healed is True
            assert rest_calls == [("1d", span_s, span_e + 4 * 3600)]
            cov_1d = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                r.status == "COMPLETE" and r.start_ts == span_s and r.end_ts == span_e
                for r in cov_1d
            )
            assert not any(
                r.status == "CORRUPTED" and r.start_ts == span_s and r.end_ts == span_e
                for r in cov_1d
            )
            bars_1d = await parquet.read_bars(
                key_1d, start_ts=span_s, end_ts=span_e - 1, include_provisional=False
            )
            assert len(bars_1d) == 1
            assert bars_1d[0].time == span_s
            assert bars_1d[0].is_closed is True
            assert (
                bars_1d[0].open,
                bars_1d[0].high,
                bars_1d[0].low,
                bars_1d[0].close,
                bars_1d[0].volume,
            ) == (51291.0, 51400.0, 50809.0, 50876.0, 1168.0)

            # 1b) If REST also returns the adjacent day's 00:00Z bar inside [span_s, fetch_end],
            # _validate_rest_bars accepts it via interval_end=fetch_end while closed_bars keeps
            # Parquet strictly scoped to [span_s, span_e).
            await sqlite.commit_quarantine_rule_a(
                key_1d, span_s, span_e, quarantined_count=1, repair_reason="quarantine"
            )
            rest_calls.clear()
            include_extra_next_day = True
            healed_extra = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1d,
                tf="1d",
                span_s=span_s,
                span_e=span_e,
                eff_now=eff_now_hist,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert healed_extra is True
            all_bars_1d = await parquet.read_bars(
                key_1d, start_ts=span_s, end_ts=span_e + 4 * 3600, include_provisional=False
            )
            assert [b.time for b in all_bars_1d] == [span_s]

            # 2) Recent 1d span clamps end_ts to max(span_e, min(eff_now, span_e + 4 * 3600)).
            rest_calls.clear()
            await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1d,
                tf="1d",
                span_s=recent_s,
                span_e=recent_e,
                eff_now=eff_now_recent,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rest_calls[0] == ("1d", recent_s, eff_now_recent)

            # Also verify floor at span_e if eff_now < span_e.
            rest_calls.clear()
            await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1d,
                tf="1d",
                span_s=recent_s,
                span_e=recent_e,
                eff_now=recent_e - 600,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert rest_calls[0] == ("1d", recent_s, recent_e)

            # 3) Pure closed maintenance break (22:00Z..23:00Z) on 1d stays unpadded (span_e).
            brk_s = _utc_ts(2026, 12, 7, 22, 0)
            brk_e = _utc_ts(2026, 12, 7, 23, 0)
            await sqlite.commit_quarantine_rule_a(
                key_1d, brk_s, brk_e, quarantined_count=1, repair_reason="quarantine"
            )
            rest_calls.clear()
            healed_brk = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1d,
                tf="1d",
                span_s=brk_s,
                span_e=brk_e,
                eff_now=eff_now_hist,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert healed_brk is True
            assert rest_calls == [("1d", brk_s, brk_e)]

            # 4) Non-1d (1m) abandoned repair uses exact span_e (zero padding).
            rest_calls.clear()
            healed_1m = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key_1m,
                tf="1m",
                span_s=m1_s,
                span_e=m1_e,
                eff_now=eff_now_hist,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert healed_1m is True
            assert rest_calls == [("1m", m1_s, m1_e)]
    finally:
        sqlite.close()


def test_followup_f1_pad_helper_boundaries() -> None:
    """Contract: pad_open_1d_rest_end_ts pads +4h clamped to max(span_e, min(eff_now, span_e+4h))
    strictly when tf == '1d' and has_open_session_in_range(span_s, span_e, root_symbol=root_symbol);
    weekend/holiday/maintenance spans, degenerate spans, and non-1d timeframes stay at span_e.

    Defect caught: Missing or overly broad 1d REST end_ts padding that either leaves open 1d
    sessions unpadded or wrongly pads closed/non-1d spans or shrinks below span_e.
    """
    from app.engine.session_calendar import pad_open_1d_rest_end_ts

    # 1) Open EST 1d session (23:00Z..22:00Z) with eff_now >= span_e + 4h -> +4h pad
    est_s = _utc_ts(2026, 12, 6, 23, 0)
    est_e = _utc_ts(2026, 12, 7, 22, 0)
    assert pad_open_1d_rest_end_ts(
        "1d", est_s, est_e, _utc_ts(2026, 12, 8, 10, 0), root_symbol="MES"
    ) == est_e + 4 * 3600

    # 2) Open EDT 1d session (22:00Z..21:00Z) with eff_now >= span_e + 4h -> +4h pad
    edt_s = _utc_ts(2026, 6, 15, 22, 0)
    edt_e = _utc_ts(2026, 6, 16, 21, 0)
    assert pad_open_1d_rest_end_ts(
        "1d", edt_s, edt_e, _utc_ts(2026, 6, 17, 2, 0), root_symbol="MNQ"
    ) == edt_e + 4 * 3600

    # 3) Clamping: span_e <= eff_now < span_e + 4h -> eff_now; eff_now < span_e -> span_e
    assert pad_open_1d_rest_end_ts("1d", est_s, est_e, est_e + 1800, root_symbol="MES") == (
        est_e + 1800
    )
    assert pad_open_1d_rest_end_ts("1d", est_s, est_e, est_e - 600, root_symbol="MES") == est_e

    # 4) Closed spans (maintenance break, weekend, full holiday, empty span) -> unpadded span_e
    brk_s = _utc_ts(2026, 12, 7, 22, 0)
    brk_e = _utc_ts(2026, 12, 7, 23, 0)
    wknd_s = _utc_ts(2026, 12, 12, 0, 0)
    wknd_e = _utc_ts(2026, 12, 13, 22, 0)
    xmas_s = _utc_ts(2026, 12, 24, 23, 0)
    xmas_e = _utc_ts(2026, 12, 25, 22, 0)
    far_now = _utc_ts(2026, 12, 30, 0, 0)
    assert pad_open_1d_rest_end_ts("1d", brk_s, brk_e, far_now, root_symbol="MES") == brk_e
    assert pad_open_1d_rest_end_ts("1d", wknd_s, wknd_e, far_now, root_symbol="MES") == wknd_e
    assert pad_open_1d_rest_end_ts("1d", xmas_s, xmas_e, far_now, root_symbol="MES") == xmas_e
    assert pad_open_1d_rest_end_ts("1d", est_e, est_e, far_now, root_symbol="MES") == est_e

    # 5) Non-1d timeframes on open session -> unpadded span_e
    for non_1d in ("1m", "5m", "15m", "1h", "4h"):
        assert pad_open_1d_rest_end_ts(non_1d, est_s, est_e, far_now, root_symbol="MES") == est_e

    # 6) MGC root_symbol forwarding on open session -> +4h pad
    assert pad_open_1d_rest_end_ts("1d", est_s, est_e, far_now, root_symbol="MGC") == (
        est_e + 4 * 3600
    )


@pytest.mark.asyncio
async def test_followup_f1_history_and_live_1d_rest_end_pad(tmp_path: Path) -> None:
    """Contract: HistoryBackfillService and LiveFeedService (main backfill, sub-span fallback,
    and _repair_abandoned_span_via_rest) pad 1d REST end_ts via pad_open_1d_rest_end_ts, pass
    matching interval_end to validation, and exclude extra bars outside the requested span.

    Defect caught: Unpadded 22:00Z/21:00Z 1d REST end_ts failing to retrieve TopstepX's 00:00Z
    bar (marking PROVIDER_GAP), or leaking extra bars from the +4h padded window into storage.
    """
    settings = Settings(data_dir=tmp_path / "f1_pad" / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "f1_pad" / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    try:
        span_s = _utc_ts(2026, 12, 6, 23, 0)  # Dec 6 18:00 ET
        span_e = _utc_ts(2026, 12, 7, 22, 0)  # Dec 7 17:00 ET
        dec7_mid = _utc_ts(2026, 12, 7, 0, 0)
        dec8_mid = _utc_ts(2026, 12, 8, 0, 0)
        eff_now = _utc_ts(2026, 12, 10, 15, 0)

        hist_calls: list[tuple[str, int, int]] = []

        class _HistoryMidnightRest:
            def active_redaction_secrets(self) -> tuple[str, ...]:
                return ()

            def redaction_scope(self) -> Any:
                return _FakeRestClient(lambda **_kw: []).redaction_scope()

            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                hist_calls.append((tf, s_ts, e_ts))
                bars: list[dict[str, Any]] = []
                if tf == "1d" and s_ts <= span_s and e_ts >= dec8_mid:
                    bars.append(_wire_bar(dec7_mid, 6010.0, 6025.0, 6005.0, 6020.0, 250.0))
                    # Extra adjacent-day bar inside padded [span_e, span_e + 4h) window
                    bars.append(_wire_bar(dec8_mid, 6020.0, 6030.0, 6015.0, 6025.0, 180.0))
                return PaginatedBarsResult(
                    raw_bars=bars,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hist = HistoryBackfillService(settings, cast(Any, _HistoryMidnightRest()), parquet, sqlite)
        res = await hist.sync_and_read_bars(
            contract_id=CID_MES,
            live=False,
            timeframe="1d",
            start_ts=span_s,
            end_ts=span_e - 1,
            root_symbol="MES",
            now_utc=eff_now,
        )
        assert hist_calls == [("1d", span_s, span_e + 4 * 3600)]
        assert res.provider_gap is False
        assert res.quarantined_count == 0
        assert res.is_complete is True
        assert len(res.bars) == 1
        assert res.bars[0].time == span_s
        assert res.bars[0].is_closed is True
        assert (res.bars[0].open, res.bars[0].high, res.bars[0].low, res.bars[0].close) == (
            6010.0,
            6025.0,
            6005.0,
            6020.0,
        )
        key_1d_mes = StorageDatasetKey("topstepx", False, CID_MES, "1d")
        stored_bars = await parquet.read_bars(
            key_1d_mes, start_ts=span_s, end_ts=span_e + 4 * 3600, include_provisional=False
        )
        assert [b.time for b in stored_bars] == [span_s]
        cov_hist = await sqlite.get_coverage_intervals(key_1d_mes)
        assert any(
            r.status == "COMPLETE" and r.start_ts == span_s and r.end_ts == span_e
            for r in cov_hist
        )
        assert all(r.end_ts <= span_e for r in cov_hist)

        # Closed weekend 1d span must remain unpadded at exact r_end.
        wk_s = _utc_ts(2026, 12, 12, 0, 0)
        wk_e = _utc_ts(2026, 12, 12, 23, 0)
        wk_now = _utc_ts(2026, 12, 15, 15, 0)
        hist_calls.clear()
        await hist.sync_and_read_bars(
            contract_id=CID_MES,
            live=False,
            timeframe="1d",
            start_ts=wk_s,
            end_ts=wk_e - 1,
            root_symbol="MES",
            now_utc=wk_now,
        )
        assert hist_calls == [("1d", wk_s, wk_e)]

        # LiveFeedService main backfill AND sub-span fallback 1d UTC-midnight normalization,
        # +4h padding, and strict [sub_s, sub_e) bar exclusion.
        day1_s = _utc_ts(2026, 12, 6, 23, 0)
        day1_e = _utc_ts(2026, 12, 7, 22, 0)
        day1_mid = _utc_ts(2026, 12, 7, 0, 0)
        day2_s = _utc_ts(2026, 12, 7, 23, 0)
        day2_e = _utc_ts(2026, 12, 8, 22, 0)
        day2_mid = _utc_ts(2026, 12, 8, 0, 0)
        live_now = _utc_ts(2026, 12, 9, 12, 0)

        # (a) Main backfill success with UTC-midnight 2026-12-07T00:00Z 1d bar
        key_1d_mym = StorageDatasetKey("topstepx", False, CID_MYM, "1d")
        await sqlite.upsert_watermark(key_1d_mym, day1_s)

        class _LiveMain1dMidnightRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                e_ts = int(kw["end_ts"])
                bars: list[dict[str, Any]] = []
                if e_ts >= day2_e + 4 * 3600:
                    bars = [
                        _wire_bar(day1_mid, 44000.0, 44100.0, 43950.0, 44050.0, 300.0),
                        _wire_bar(day2_mid, 44050.0, 44150.0, 44000.0, 44100.0, 350.0),
                    ]
                return PaginatedBarsResult(
                    raw_bars=bars,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub_mym = _StubHub([CID_MYM], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client_mym:
            auth_mym = TopstepAuthService(settings, client_mym)
            await auth_mym.login("alice", "key-followup-f1-main")
            svc_mym = LiveFeedService(
                settings,
                auth_mym,
                _LiveMain1dMidnightRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub_mym),
                coordinator=coord,
                recovery_timeframes=("1d",),
                scanner_enabled=False,
                initial_backfill_bars=3,
                clock=lambda: live_now,
            )
            await svc_mym.set_active_contracts([CID_MYM], live_mode=False)
            c_state_mym = svc_mym._contracts[CID_MYM]
            await svc_mym._recover_single_timeframe_rest(
                cid=CID_MYM,
                c_state=c_state_mym,
                tf="1d",
                eff_now=live_now,
                expected_gen=svc_mym._generation,
                pending_by_contract={},
                expected_contract_gen=c_state_mym.generation,
            )
            mym_bars = await parquet.read_bars(
                key_1d_mym, start_ts=day1_s, end_ts=day2_e, include_provisional=False
            )
            assert [b.time for b in mym_bars] == [day1_s, day2_s]

        # (a2) Main backfill mid-session backfill_start excludes normalized bars < backfill_start.
        mid_now = _utc_ts(2026, 12, 11, 12, 0)
        mid_backfill_start = mid_now - 2 * 86400  # Dec 9 12:00Z (mid-session of Dec 8 23:00Z)
        dec9_globex_open = _utc_ts(2026, 12, 8, 23, 0)
        dec9_mid = _utc_ts(2026, 12, 9, 0, 0)
        dec10_globex_open = _utc_ts(2026, 12, 9, 23, 0)
        dec10_mid = _utc_ts(2026, 12, 10, 0, 0)
        mid_settings = Settings(data_dir=tmp_path / "f1_midstart" / "data", signalr_enabled=True)
        mid_sqlite = SqliteStore(tmp_path / "f1_midstart" / "meta.db")
        mid_sqlite.initialize()
        mid_parquet = ParquetStore(
            mid_settings.data_dir, sqlite_store=mid_sqlite, coordinator=coord
        )
        key_mid_mym = StorageDatasetKey("topstepx", False, CID_MYM, "1d")
        try:
            class _MidStartRest:
                async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                    return PaginatedBarsResult(
                        raw_bars=[
                            # Normalizes to Dec 8 23:00Z (< Dec 9 12:00Z backfill_start)
                            _wire_bar(dec9_mid, 44000.0, 44100.0, 43950.0, 44050.0, 120.0),
                            # Normalizes to Dec 9 23:00Z (>= Dec 9 12:00Z backfill_start)
                            _wire_bar(dec10_mid, 44100.0, 44200.0, 44050.0, 44150.0, 150.0),
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )

            hub_mid = _StubHub([CID_MYM], live_mode=False)
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client_mid:
                auth_mid = TopstepAuthService(mid_settings, client_mid)
                await auth_mid.login("alice", "key-followup-f1-mid")
                svc_mid = LiveFeedService(
                    mid_settings,
                    auth_mid,
                    _MidStartRest(),
                    mid_parquet,
                    mid_sqlite,
                    signalr_hub=cast(Any, hub_mid),
                    coordinator=coord,
                    recovery_timeframes=("1d",),
                    scanner_enabled=False,
                    initial_backfill_bars=2,
                    clock=lambda: mid_now,
                )
                await svc_mid.set_active_contracts([CID_MYM], live_mode=False)
                c_state_mid = svc_mid._contracts[CID_MYM]
                await svc_mid._recover_single_timeframe_rest(
                    cid=CID_MYM,
                    c_state=c_state_mid,
                    tf="1d",
                    eff_now=mid_now,
                    expected_gen=svc_mid._generation,
                    pending_by_contract={},
                    expected_contract_gen=c_state_mid.generation,
                )
                assert mid_backfill_start > dec9_globex_open
                mid_bars = await mid_parquet.read_bars(
                    key_mid_mym,
                    start_ts=dec9_globex_open,
                    end_ts=mid_now,
                    include_provisional=False,
                )
                assert [b.time for b in mid_bars] == [dec10_globex_open]
        finally:
            mid_sqlite.close()

        # (b) Sub-span fallback with UTC-midnight 2026-12-07T00:00Z bar & strict sub_e exclusion
        key_1d_mnq = StorageDatasetKey("topstepx", False, CID_MNQ, "1d")
        await sqlite.add_startup_pending_fences(
            key_1d_mnq, [(day1_s, day1_e, "startup_cut_probe")]
        )
        await sqlite.upsert_watermark(key_1d_mnq, day1_s)

        live_calls: list[tuple[str, int, int]] = []

        class _LiveFallbackRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                live_calls.append((tf, s_ts, e_ts))
                if s_ts <= day1_s and e_ts >= live_now:
                    raise RuntimeError("Force sub-span fallback")
                if s_ts <= day1_s and e_ts == day1_e + 4 * 3600:
                    return PaginatedBarsResult(
                        raw_bars=[
                            _wire_bar(day1_mid, 21000.0, 21100.0, 20950.0, 21050.0, 500.0),
                            # Extra UTC-midnight adjacent bar inside [day1_e, day1_e + 4h)
                            _wire_bar(day2_mid, 21050.0, 21150.0, 21000.0, 21100.0, 400.0),
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                raise RuntimeError("Later sub-span unavailable")

        hub = _StubHub([CID_MNQ], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-followup-f1-live")
            svc = LiveFeedService(
                settings,
                auth,
                _LiveFallbackRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1d",),
                scanner_enabled=False,
                initial_backfill_bars=3,
                clock=lambda: live_now,
            )
            await svc.set_active_contracts([CID_MNQ], live_mode=False)
            c_state = svc._contracts[CID_MNQ]
            await svc._recover_single_timeframe_rest(
                cid=CID_MNQ,
                c_state=c_state,
                tf="1d",
                eff_now=live_now,
                expected_gen=svc._generation,
                pending_by_contract={},
                expected_contract_gen=c_state.generation,
            )
            assert ("1d", day1_s, day1_e + 4 * 3600) in live_calls
            mnq_bars = await parquet.read_bars(
                key_1d_mnq, start_ts=day1_s, end_ts=day2_e, include_provisional=False
            )
            assert [b.time for b in mnq_bars] == [day1_s]
            mnq_cov = await sqlite.get_coverage_intervals(key_1d_mnq)
            assert any(
                r.status == "COMPLETE" and r.start_ts <= day1_s and r.end_ts >= day1_e
                for r in mnq_cov
            )
            assert not any(
                r.status == "COMPLETE" and r.start_ts <= day2_s and r.end_ts >= day2_e
                for r in mnq_cov
            )
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_followup_f1_subspan_fallback_strict_bounds_exclude_out_of_subspan_bars(
    tmp_path: Path,
) -> None:
    """Contract: Sub-span fallback in _recover_single_timeframe_rest filters closed bars strictly
    to [sub_s, sub_e) without rounding sub_s down via bucket_open_utc or extending past sub_e.

    Defect caught: Rounding sub_s backwards via bucket_open_utc allowing a failed earlier
    sub-span's bar (b.time < sub_s) from a mid-session cut to leak into Parquet.
    """
    settings = Settings(data_dir=tmp_path / "f1_subbounds" / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "f1_subbounds" / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    key_1d = StorageDatasetKey("topstepx", False, CID_MES, "1d")

    try:
        day1_s = _utc_ts(2026, 12, 6, 23, 0)
        mid_cut = _utc_ts(2026, 12, 7, 12, 0)  # mid-session cut inside day1
        day2_s = _utc_ts(2026, 12, 7, 23, 0)
        day2_e = _utc_ts(2026, 12, 8, 22, 0)
        eff_now = _utc_ts(2026, 12, 9, 10, 0)

        await sqlite.add_startup_pending_fences(
            key_1d, [(day1_s, mid_cut, "mid_cut_fence")]
        )
        await sqlite.upsert_watermark(key_1d, day1_s)

        class _MidCutFallbackRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                if s_ts == day1_s and e_ts >= eff_now:
                    raise RuntimeError("Force sub-span fallback")
                if s_ts == day1_s and e_ts <= mid_cut + 4 * 3600:
                    raise RuntimeError("First sub-span [day1_s, mid_cut) failed")
                if s_ts == mid_cut:
                    # Second sub-span returns day1 bar (b.time=day1_s < mid_cut) AND day2 bar
                    return PaginatedBarsResult(
                        raw_bars=[
                            _wire_bar(day1_s, 6000.0, 6010.0, 5990.0, 6005.0, 100.0),
                            _wire_bar(day2_s, 6005.0, 6015.0, 5995.0, 6010.0, 120.0),
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                raise RuntimeError("Unexpected call")

        hub = _StubHub([CID_MES], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-f1-subbounds")
            svc = LiveFeedService(
                settings,
                auth,
                _MidCutFallbackRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1d",),
                scanner_enabled=False,
                initial_backfill_bars=3,
                clock=lambda: eff_now,
            )
            await svc.set_active_contracts([CID_MES], live_mode=False)
            c_state = svc._contracts[CID_MES]
            await svc._recover_single_timeframe_rest(
                cid=CID_MES,
                c_state=c_state,
                tf="1d",
                eff_now=eff_now,
                expected_gen=svc._generation,
                pending_by_contract={},
                expected_contract_gen=c_state.generation,
            )
            persisted = await parquet.read_bars(
                key_1d, start_ts=day1_s, end_ts=day2_e, include_provisional=False
            )
            assert [b.time for b in persisted] == [day2_s]
            assert day1_s not in {b.time for b in persisted}
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_followup_f1_record_quality_issues_commit_fence_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: SqliteStore.record_quality_issues evaluates commit_fence_guard inside self._lock
    before INSERT and before conn.commit(), rolling back and returning 0 when False, and
    LiveFeedService recovery callers pass commit_fence_guard=fence_guard.

    Defect caught: Stale generation racing past check and persisting rows into data_quality_issues.
    """
    sqlite = SqliteStore(tmp_path / "f1_qguard.db")
    sqlite.initialize()
    key = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    issue = QualityIssueInput(
        bar_time=_utc_ts(2026, 12, 7, 0, 0),
        interval_start=_utc_ts(2026, 12, 6, 23, 0),
        interval_end=_utc_ts(2026, 12, 7, 22, 0),
        issue_code="unaligned_bar_timestamp",
        detail="stale generation test issue",
        raw_payload="{}",
    )
    try:
        # 1) Immediate False -> returns 0, zero rows inserted, clean tx state
        inserted_false = await sqlite.record_quality_issues(
            key, [issue], commit_fence_guard=lambda: False
        )
        assert inserted_false == 0
        assert await sqlite.list_quality_issues(key) == []
        assert sqlite._conn is not None and sqlite._conn.in_transaction is False

        # 2) Flips True -> False on call #3 (post-INSERT, pre-COMMIT) -> rolled back
        calls = 0
        sql_trace: list[str] = []

        def _flip_guard() -> bool:
            nonlocal calls
            calls += 1
            return calls < 3

        assert sqlite._conn is not None
        sqlite._conn.set_trace_callback(sql_trace.append)
        try:
            inserted_flip = await sqlite.record_quality_issues(
                key, [issue], commit_fence_guard=_flip_guard
            )
        finally:
            sqlite._conn.set_trace_callback(None)
        assert inserted_flip == 0
        assert calls == 3
        assert any("INSERT INTO data_quality_issues" in stmt for stmt in sql_trace)
        assert await sqlite.list_quality_issues(key) == []
        assert sqlite._conn.in_transaction is False

        # 3) True -> inserts 1 row cleanly
        inserted_ok = await sqlite.record_quality_issues(
            key, [issue], commit_fence_guard=lambda: True
        )
        assert inserted_ok == 1
        rows = await sqlite.list_quality_issues(key)
        assert len(rows) == 1

        # 4) LiveFeedService._repair_abandoned_span_via_rest passes commit_fence_guard=fence_guard
        settings = Settings(data_dir=tmp_path / "f1_qguard_svc" / "data", signalr_enabled=True)
        coord = _StoragePublicationCoordinator()
        parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
        span_s = _utc_ts(2026, 12, 8, 23, 0)
        span_e = _utc_ts(2026, 12, 9, 22, 0)
        eff_now = _utc_ts(2026, 12, 11, 10, 0)
        await sqlite.commit_quarantine_rule_a(
            key, span_s, span_e, quarantined_count=1, repair_reason="quarantine"
        )
        hub = _StubHub([CID_MES], live_mode=False)

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-f1-qguard")

            class _BadBarRest:
                def __init__(self, svc_ref: list[LiveFeedService]) -> None:
                    self._svc_ref = svc_ref

                async def retrieve_bars_paginated(self, **_kw: Any) -> PaginatedBarsResult:
                    return PaginatedBarsResult(
                        raw_bars=[_wire_bar(span_s + 123, 6000.0, 6010.0, 5990.0, 6005.0, 10.0)],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )

            svc_ref: list[LiveFeedService] = []
            svc = LiveFeedService(
                settings,
                auth,
                _BadBarRest(svc_ref),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1d",),
                scanner_enabled=False,
                clock=lambda: eff_now,
            )
            svc_ref.append(svc)
            await svc.set_active_contracts([CID_MES], live_mode=False)
            c_state = svc._contracts[CID_MES]
            expected_gen = svc._generation
            expected_cgen = c_state.generation

            orig_commit_q = sqlite.commit_quarantine_rule_a

            async def _bump_gen_on_quarantine(*args: Any, **kwargs: Any) -> int:
                res = await orig_commit_q(*args, **kwargs)
                svc._generation += 1
                return res

            monkeypatch.setattr(sqlite, "commit_quarantine_rule_a", _bump_gen_on_quarantine)
            repaired = await svc._repair_abandoned_span_via_rest(
                c_state=c_state,
                key=key,
                tf="1d",
                span_s=span_s,
                span_e=span_e,
                eff_now=eff_now,
                expected_gen=expected_gen,
                expected_contract_gen=expected_cgen,
            )
            assert repaired is False
            # Only the 1 pre-existing issue row exists; stale repair did not insert a 2nd issue.
            assert len(await sqlite.list_quality_issues(key)) == 1
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_followup_f1_begin_paired_repair_preserves_complete_subspans(
    tmp_path: Path,
) -> None:
    """Contract: SqliteStore.begin_paired_repair(..., preserve_complete_subspans=True) subtracts
    verified_complete spans inside BEGIN IMMEDIATE under quality_thread_lock and self._lock,
    marking CORRUPTED(repair_in_progress) ONLY on remaining non-COMPLETE sub-spans and returning
    None if the entire span is already COMPLETE.

    Defect caught: Overwriting concurrently COMPLETE sub-spans inside [a, d) with CORRUPTED.
    """
    sqlite = SqliteStore(tmp_path / "f1_preserve.db")
    sqlite.initialize()
    key = StorageDatasetKey("topstepx", False, CID_MES, "1d")
    a, b, c, d = 1000, 2000, 3000, 4000
    try:
        await sqlite.commit_quarantine_rule_a(
            key, a, b, quarantined_count=1, repair_reason="quarantine"
        )
        await sqlite.record_coverage(key, b, c, status="COMPLETE")
        await sqlite.commit_quarantine_rule_a(
            key, c, d, quarantined_count=1, repair_reason="quarantine"
        )

        fence_seq = await sqlite.begin_paired_repair(
            key, a, d, preserve_complete_subspans=True
        )
        assert fence_seq is not None and fence_seq > 0
        cov = await sqlite.get_coverage_intervals(key)
        assert [(r.start_ts, r.end_ts, r.status, r.repair_reason, r.fence_seq) for r in cov] == [
            (a, b, "CORRUPTED", "repair_in_progress", fence_seq),
            (b, c, "COMPLETE", "", 0),
            (c, d, "CORRUPTED", "repair_in_progress", fence_seq),
        ]
        assert sqlite._conn is not None and sqlite._conn.in_transaction is False

        # When entire span is COMPLETE, begin_paired_repair(..., preserve_complete_subspans=True)
        # rolls back and returns None without modifying COMPLETE coverage.
        key_full = StorageDatasetKey("topstepx", False, CID_MNQ, "1d")
        await sqlite.record_coverage(key_full, a, d, status="COMPLETE")
        full_fence = await sqlite.begin_paired_repair(
            key_full, a, d, preserve_complete_subspans=True
        )
        assert full_fence is None
        cov_full = await sqlite.get_coverage_intervals(key_full)
        assert [(r.start_ts, r.end_ts, r.status) for r in cov_full] == [
            (a, d, "COMPLETE")
        ]
        assert sqlite._conn.in_transaction is False

        # (a) Direct SqliteStore PROVIDER_GAP commit when [b, c) is COMPLETE inside [a, d):
        # [b, c) MUST stay COMPLETE while only [a, b) and [c, d) become PROVIDER_GAP.
        async def _noop_pw() -> None:
            return None

        pgap_ok = await sqlite.commit_paired_repair(
            key,
            a,
            d,
            fence_seq=fence_seq,
            parquet_write=_noop_pw,
            terminal_status="PROVIDER_GAP",
            provider_gap=True,
        )
        assert pgap_ok is True
        cov_pgap = await sqlite.get_coverage_intervals(key)
        assert [(r.start_ts, r.end_ts, r.status) for r in cov_pgap] == [
            (a, b, "PROVIDER_GAP"),
            (b, c, "COMPLETE"),
            (c, d, "PROVIDER_GAP"),
        ]
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_followup_f1_abandoned_repair_preserves_complete_subspans_end_to_end(
    tmp_path: Path,
) -> None:
    """Contract: LiveFeedService._repair_abandoned_span_via_rest scopes Parquet writes/deletes
    and coverage commits to fence_seq-owned sub-spans from get_repair_fence_spans so concurrent
    COMPLETE sub-spans are never deleted/downgraded on PROVIDER_GAP and valid adjacent CORRUPTED
    sub-spans heal COMPLETE without failing commit_paired_repair ownership checks.

    Defect caught: Deleting Parquet bars and downgrading COMPLETE sub-spans on PROVIDER_GAP, or
    passing unowned COMPLETE sub-spans in extra_complete_spans causing commit_paired_repair
    to return False.
    """
    settings = Settings(data_dir=tmp_path / "f1_e2e_preserve" / "data", signalr_enabled=True)
    sqlite = SqliteStore(tmp_path / "f1_e2e_preserve" / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    try:
        # Part 1: 3-session span [d1, d2, d3] where d1 is COMPLETE, d2 is CORRUPTED (valid bar),
        # d3 is CORRUPTED (missing/recent so blocking).
        d1_s = _utc_ts(2026, 12, 6, 23, 0)
        d1_e = _utc_ts(2026, 12, 7, 22, 0)
        d2_s = _utc_ts(2026, 12, 7, 23, 0)
        d2_e = _utc_ts(2026, 12, 8, 22, 0)
        d2_mid = _utc_ts(2026, 12, 8, 0, 0)
        d3_s = _utc_ts(2026, 12, 8, 23, 0)
        d3_e = _utc_ts(2026, 12, 9, 22, 0)
        eff_now_mixed = _utc_ts(2026, 12, 9, 22, 5)

        key_mix = StorageDatasetKey("topstepx", False, CID_MES, "1d")
        d1_orig = OHLCVBar(d1_s, 6000.0, 6010.0, 5995.0, 6005.0, 111.0, is_closed=True)
        await parquet.upsert_bars(key_mix, [d1_orig], root_symbol="MES", now_utc=eff_now_mixed)
        await sqlite.record_coverage(key_mix, d1_s, d1_e, status="COMPLETE")
        await sqlite.commit_quarantine_rule_a(
            key_mix, d2_s, d3_e, quarantined_count=1, repair_reason="quarantine"
        )

        # Part 2: 3-session span [p1, p2, p3] where p2 is COMPLETE with Parquet bar and
        # p1/p3 are CORRUPTED empty historical gaps healed to PROVIDER_GAP via neighbor probe.
        p1_s = _utc_ts(2026, 11, 29, 23, 0)
        p1_e = _utc_ts(2026, 11, 30, 22, 0)
        p2_s = _utc_ts(2026, 11, 30, 23, 0)
        p2_e = _utc_ts(2026, 12, 1, 22, 0)
        p3_s = _utc_ts(2026, 12, 1, 23, 0)
        p3_e = _utc_ts(2026, 12, 2, 22, 0)
        neighbor_mid = _utc_ts(2026, 12, 3, 0, 0)
        eff_now_pgap = _utc_ts(2026, 12, 16, 12, 0)

        key_pg = StorageDatasetKey("topstepx", False, CID_MYM, "1d")
        p2_orig = OHLCVBar(p2_s, 44000.0, 44100.0, 43900.0, 44050.0, 222.0, is_closed=True)
        await parquet.upsert_bars(key_pg, [p2_orig], root_symbol="MYM", now_utc=eff_now_pgap)
        await sqlite.commit_quarantine_rule_a(
            key_pg, p1_s, p1_e, quarantined_count=1, repair_reason="quarantine"
        )
        await sqlite.record_coverage(key_pg, p2_s, p2_e, status="COMPLETE")
        await sqlite.commit_quarantine_rule_a(
            key_pg, p3_s, p3_e, quarantined_count=1, repair_reason="quarantine"
        )

        class _PreserveRest:
            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                cid = str(kw["contract_id"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                if cid == CID_MES:
                    # Returns d1 (already COMPLETE) and d2 (valid), omits d3 (missing)
                    return PaginatedBarsResult(
                        raw_bars=[
                            _wire_bar(d1_s, 9999.0, 9999.0, 9999.0, 9999.0, 999.0),
                            _wire_bar(d2_mid, 6010.0, 6020.0, 6005.0, 6015.0, 333.0),
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                # CID_MYM: empty target span, neighbor bar outside [p1_s, p3_e) for probe
                if s_ts < p1_s and e_ts > p3_e:
                    return PaginatedBarsResult(
                        raw_bars=[
                            _wire_bar(neighbor_mid, 44200.0, 44300.0, 44100.0, 44250.0, 444.0)
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )
                return PaginatedBarsResult(
                    raw_bars=[],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=True,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hub = _StubHub([CID_MES, CID_MYM], live_mode=False)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-f1-e2e-preserve")
            svc = LiveFeedService(
                settings,
                auth,
                _PreserveRest(),
                parquet,
                sqlite,
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1d",),
                scanner_enabled=False,
                clock=lambda: eff_now_mixed,
            )
            await svc.set_active_contracts([CID_MES, CID_MYM], live_mode=False)

            c_mes = svc._contracts[CID_MES]
            ok_mix = await svc._repair_abandoned_span_via_rest(
                c_state=c_mes,
                key=key_mix,
                tf="1d",
                span_s=d1_s,
                span_e=d3_e,
                eff_now=eff_now_mixed,
                expected_gen=svc._generation,
                expected_contract_gen=c_mes.generation,
            )
            assert ok_mix is False  # d3 still missing/blocking
            cov_mix = await sqlite.get_coverage_intervals(key_mix)
            # d1 and d2 are COMPLETE (coalesced), d3 remains CORRUPTED
            assert any(
                r.status == "COMPLETE" and r.start_ts <= d1_s and r.end_ts >= d2_e
                for r in cov_mix
            )
            assert any(
                r.status == "CORRUPTED" and r.start_ts <= d3_s and r.end_ts >= d3_e
                for r in cov_mix
            )
            bars_mix = await parquet.read_bars(
                key_mix, start_ts=d1_s, end_ts=d3_e, include_provisional=False
            )
            assert [(b.time, b.close) for b in bars_mix] == [(d1_s, 6005.0), (d2_s, 6015.0)]

            c_mym = svc._contracts[CID_MYM]
            ok_pg = await svc._repair_abandoned_span_via_rest(
                c_state=c_mym,
                key=key_pg,
                tf="1d",
                span_s=p1_s,
                span_e=p3_e,
                eff_now=eff_now_pgap,
                expected_gen=svc._generation,
                expected_contract_gen=c_mym.generation,
            )
            assert ok_pg is True
            cov_pg = await sqlite.get_coverage_intervals(key_pg)
            assert [(r.start_ts, r.end_ts, r.status) for r in cov_pg] == [
                (p1_s, p2_s, "PROVIDER_GAP"),
                (p2_s, p2_e, "COMPLETE"),
                (p2_e, p3_e, "PROVIDER_GAP"),
            ]
            bars_pg = await parquet.read_bars(
                key_pg, start_ts=p1_s, end_ts=p3_e, include_provisional=False
            )
            assert [(b.time, b.close) for b in bars_pg] == [(p2_s, 44050.0)]

            # Part 3: Mid-session COMPLETE split [s1_open, s1_mid)=CORRUPTED(missing),
            # [s1_mid, s1_close)=COMPLETE, [s2_open, s2_close)=CORRUPTED(valid bar).
            # [s1_open, s1_mid) must NOT be falsely marked COMPLETE when s1 bar is missing.
            s1_open = _utc_ts(2026, 12, 6, 23, 0)
            s1_mid = _utc_ts(2026, 12, 7, 12, 0)
            s1_close = _utc_ts(2026, 12, 7, 22, 0)
            s2_open = _utc_ts(2026, 12, 7, 23, 0)
            s2_mid = _utc_ts(2026, 12, 8, 0, 0)
            s2_close = _utc_ts(2026, 12, 8, 22, 0)
            eff_now_split = s2_close + 300

            key_split = StorageDatasetKey("topstepx", False, CID_MNQ, "1d")
            await sqlite.commit_quarantine_rule_a(
                key_split, s1_open, s1_mid, quarantined_count=1, repair_reason="quarantine"
            )
            await sqlite.record_coverage(key_split, s1_mid, s1_close, status="COMPLETE")
            await sqlite.commit_quarantine_rule_a(
                key_split, s2_open, s2_close, quarantined_count=1, repair_reason="quarantine"
            )

            class _SplitSessionRest:
                async def retrieve_bars_paginated(self, **_kw: Any) -> PaginatedBarsResult:
                    return PaginatedBarsResult(
                        raw_bars=[
                            _wire_bar(s2_mid, 21100.0, 21200.0, 21050.0, 21150.0, 500.0)
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )

            split_hub = _StubHub([CID_MNQ], live_mode=False)
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client_split:
                auth_split = TopstepAuthService(settings, client_split)
                await auth_split.login("alice", "key-f1-split-session")
                svc_split = LiveFeedService(
                    settings,
                    auth_split,
                    _SplitSessionRest(),
                    parquet,
                    sqlite,
                    signalr_hub=cast(Any, split_hub),
                    coordinator=coord,
                    recovery_timeframes=("1d",),
                    scanner_enabled=False,
                    clock=lambda: eff_now_split,
                )
                await svc_split.set_active_contracts([CID_MNQ], live_mode=False)
                c_split = svc_split._contracts[CID_MNQ]
                ok_split = await svc_split._repair_abandoned_span_via_rest(
                    c_state=c_split,
                    key=key_split,
                    tf="1d",
                    span_s=s1_open,
                    span_e=s2_close,
                    eff_now=eff_now_split,
                    expected_gen=svc_split._generation,
                    expected_contract_gen=c_split.generation,
                )
                assert ok_split is True
                cov_split = await sqlite.get_coverage_intervals(key_split)
                # [s1_open, s1_mid) is NOT falsely marked COMPLETE (recorded PROVIDER_GAP),
                # [s1_mid, s1_close) stays COMPLETE, and [s2_open, s2_close) becomes COMPLETE.
                assert [(r.start_ts, r.end_ts, r.status) for r in cov_split] == [
                    (s1_open, s1_mid, "PROVIDER_GAP"),
                    (s1_mid, s2_close, "COMPLETE"),
                ]
                split_bars = await parquet.read_bars(
                    key_split, start_ts=s1_open, end_ts=s2_close, include_provisional=False
                )
                assert [b.time for b in split_bars] == [s2_open]

            # Part 4: Symmetric mid-session head-COMPLETE split:
            # [s1_open, s1_mid)=COMPLETE, [s1_mid, s1_close)=CORRUPTED(missing bar),
            # [s2_open, s2_close)=CORRUPTED(valid bar).
            # [s1_mid, s1_close) must NOT be falsely marked COMPLETE when s1 bar is missing.
            cid_tail = "CON.F.US.MES.M27"
            key_split_tail = StorageDatasetKey("topstepx", False, cid_tail, "1d")
            s1_orig_bar = OHLCVBar(
                s1_open, 6000.0, 6010.0, 5995.0, 6005.0, 100.0, is_closed=True
            )
            await parquet.upsert_bars(
                key_split_tail, [s1_orig_bar], root_symbol="MES", now_utc=eff_now_split
            )
            await sqlite.record_coverage(key_split_tail, s1_open, s1_mid, status="COMPLETE")
            await sqlite.commit_quarantine_rule_a(
                key_split_tail, s1_mid, s1_close, quarantined_count=1, repair_reason="quarantine"
            )
            await sqlite.commit_quarantine_rule_a(
                key_split_tail, s2_open, s2_close, quarantined_count=1, repair_reason="quarantine"
            )

            split_tail_hub = _StubHub([cid_tail], live_mode=False)
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client_tail:
                auth_tail = TopstepAuthService(settings, client_tail)
                await auth_tail.login("alice", "key-f1-split-tail")
                svc_tail = LiveFeedService(
                    settings,
                    auth_tail,
                    _SplitSessionRest(),
                    parquet,
                    sqlite,
                    signalr_hub=cast(Any, split_tail_hub),
                    coordinator=coord,
                    recovery_timeframes=("1d",),
                    scanner_enabled=False,
                    clock=lambda: eff_now_split,
                )
                await svc_tail.set_active_contracts([cid_tail], live_mode=False)
                c_tail = svc_tail._contracts[cid_tail]
                ok_tail = await svc_tail._repair_abandoned_span_via_rest(
                    c_state=c_tail,
                    key=key_split_tail,
                    tf="1d",
                    span_s=s1_open,
                    span_e=s2_close,
                    eff_now=eff_now_split,
                    expected_gen=svc_tail._generation,
                    expected_contract_gen=c_tail.generation,
                )
                assert ok_tail is True
                cov_tail = await sqlite.get_coverage_intervals(key_split_tail)
                assert [(r.start_ts, r.end_ts, r.status) for r in cov_tail] == [
                    (s1_open, s1_mid, "COMPLETE"),
                    (s1_mid, s1_close, "PROVIDER_GAP"),
                    (s1_close, s2_close, "COMPLETE"),
                ]
                tail_bars = await parquet.read_bars(
                    key_split_tail, start_ts=s1_open, end_ts=s2_close, include_provisional=False
                )
                assert [b.time for b in tail_bars] == [s1_open, s2_open]

            # Part 5: Same head-COMPLETE split [s1_open, s1_mid)=COMPLETE,
            # [s1_mid, s1_close)=CORRUPTED, [s2_open, s2_close)=CORRUPTED, where REST returns
            # BOTH valid s1 (UTC midnight -> s1_open) and valid s2 (UTC midnight -> s2_open).
            # [s1_mid, s1_close) must heal COMPLETE (not PROVIDER_GAP) while s1_orig_bar stays
            # untouched in Parquet.
            cid_head_valid = "CON.F.US.MNQ.M27"
            key_head_valid = StorageDatasetKey("topstepx", False, cid_head_valid, "1d")
            s1_mid_utc = _utc_ts(2026, 12, 7, 0, 0)
            s1_orig_mnq = OHLCVBar(
                s1_open, 21000.0, 21050.0, 20950.0, 21025.0, 111.0, is_closed=True
            )
            await parquet.upsert_bars(
                key_head_valid, [s1_orig_mnq], root_symbol="MNQ", now_utc=eff_now_split
            )
            await sqlite.record_coverage(key_head_valid, s1_open, s1_mid, status="COMPLETE")
            await sqlite.commit_quarantine_rule_a(
                key_head_valid, s1_mid, s1_close, quarantined_count=1, repair_reason="quarantine"
            )
            await sqlite.commit_quarantine_rule_a(
                key_head_valid, s2_open, s2_close, quarantined_count=1, repair_reason="quarantine"
            )

            class _BothSessionsRest:
                async def retrieve_bars_paginated(self, **_kw: Any) -> PaginatedBarsResult:
                    return PaginatedBarsResult(
                        raw_bars=[
                            _wire_bar(s1_mid_utc, 9999.0, 9999.0, 9999.0, 9999.0, 999.0),
                            _wire_bar(s2_mid, 21100.0, 21200.0, 21050.0, 21150.0, 500.0),
                        ],
                        pages_fetched=1,
                        truncated=False,
                        provider_gap=False,
                        earliest_bar_time=None,
                        latest_bar_time=None,
                    )

            head_valid_hub = _StubHub([cid_head_valid], live_mode=False)
            async with httpx.AsyncClient(transport=_make_auth_transport()) as client_hv:
                auth_hv = TopstepAuthService(settings, client_hv)
                await auth_hv.login("alice", "key-f1-head-valid")
                svc_hv = LiveFeedService(
                    settings,
                    auth_hv,
                    _BothSessionsRest(),
                    parquet,
                    sqlite,
                    signalr_hub=cast(Any, head_valid_hub),
                    coordinator=coord,
                    recovery_timeframes=("1d",),
                    scanner_enabled=False,
                    clock=lambda: eff_now_split,
                )
                await svc_hv.set_active_contracts([cid_head_valid], live_mode=False)
                c_hv = svc_hv._contracts[cid_head_valid]
                ok_hv = await svc_hv._repair_abandoned_span_via_rest(
                    c_state=c_hv,
                    key=key_head_valid,
                    tf="1d",
                    span_s=s1_open,
                    span_e=s2_close,
                    eff_now=eff_now_split,
                    expected_gen=svc_hv._generation,
                    expected_contract_gen=c_hv.generation,
                )
                assert ok_hv is True
                cov_hv = await sqlite.get_coverage_intervals(key_head_valid)
                assert [(r.start_ts, r.end_ts, r.status) for r in cov_hv] == [
                    (s1_open, s2_close, "COMPLETE"),
                ]
                hv_bars = await parquet.read_bars(
                    key_head_valid, start_ts=s1_open, end_ts=s2_close, include_provisional=False
                )
                assert [(b.time, b.close) for b in hv_bars] == [
                    (s1_open, 21025.0),
                    (s2_open, 21150.0),
                ]
    finally:
        sqlite.close()


def test_dr001_early_close_1d_pad_all_9_holidays_and_boundaries() -> None:
    """Contract: pad_open_1d_rest_end_ts anchors open 1d REST end_ts past UTC midnight
    to next_utc_01:00Z whenever [span_s, span_e) contains a closed session (including all
    9 CME early-close holidays in EST/EDT and MGC), while preserving +4h for ordinary
    EST/EDT closes and non-session-close open-day ends (e.g. 02:00Z), eff_now floor, and
    unpadded closed/non-1d spans.

    Defect caught: Unanchored +4h padding on early-close sessions (e.g. 2026-12-24 18:15Z
    + 4h = 22:15Z) stops before 00:00Z and fails to retrieve TopstepX's trade-date 1d bar,
    or overfetches +23h on non-session-close open-day ends.
    """
    from datetime import date

    from app.engine.session_calendar import (
        _cme_holidays_for_year,
        get_session_schedule,
        pad_open_1d_rest_end_ts,
    )

    far_now = _utc_ts(2027, 1, 5, 0, 0)

    # 1) Christmas Eve 2026-12-24 EST early close (18:15Z) -> must pad to 2026-12-25 01:00Z
    xmas_eve_sched = get_session_schedule(date(2026, 12, 24), root_symbol="DA6")
    assert xmas_eve_sched.is_early_close is True
    assert xmas_eve_sched.close_utc == _utc_ts(2026, 12, 24, 18, 15)
    assert pad_open_1d_rest_end_ts(
        "1d",
        xmas_eve_sched.open_utc,
        xmas_eve_sched.close_utc,
        far_now,
        root_symbol="DA6",
    ) == _utc_ts(2026, 12, 25, 1, 0)

    # 2) All 9 CME early-close holidays in 2026 for both standard (MES) and metals (MGC)
    early_dates = sorted(
        d
        for d, spec in _cme_holidays_for_year(2026, False).items()
        if not spec.is_full_close and spec.early_close_et is not None
    )
    assert len(early_dates) == 9
    for root in ("MES", "MGC"):
        for h_date in early_dates:
            sched = get_session_schedule(h_date, root_symbol=root)
            assert sched.close_utc is not None
            next_day = date.fromordinal(h_date.toordinal() + 1)
            expected_01z = _utc_ts(next_day.year, next_day.month, next_day.day, 1, 0)
            assert pad_open_1d_rest_end_ts(
                "1d",
                sched.open_utc,
                sched.close_utc,
                far_now,
                root_symbol=root,
            ) == expected_01z

            # Admissibility clamp: span_e <= eff_now < target_end -> eff_now;
            # eff_now < span_e -> span_e.
            assert pad_open_1d_rest_end_ts(
                "1d",
                sched.open_utc,
                sched.close_utc,
                sched.close_utc + 600,
                root_symbol=root,
            ) == sched.close_utc + 600
            assert pad_open_1d_rest_end_ts(
                "1d",
                sched.open_utc,
                sched.close_utc,
                sched.close_utc - 600,
                root_symbol=root,
            ) == sched.close_utc

            # Non-1d timeframes remain unpadded
            assert pad_open_1d_rest_end_ts(
                "15m",
                sched.open_utc,
                sched.close_utc,
                far_now,
                root_symbol=root,
            ) == sched.close_utc

    # 3) Non-session-close open-day end (02:00Z, no intersecting session has close_utc <= span_e)
    open_s = _utc_ts(2026, 12, 6, 23, 0)
    mid_e = _utc_ts(2026, 12, 7, 2, 0)
    assert pad_open_1d_rest_end_ts("1d", open_s, mid_e, far_now, root_symbol="MES") == (
        mid_e + 4 * 3600
    )

    # 4) Ordinary EST (22:00Z -> 02:00Z) and EDT (21:00Z -> 01:00Z) preserved
    est_s, est_e = _utc_ts(2026, 12, 6, 23, 0), _utc_ts(2026, 12, 7, 22, 0)
    edt_s, edt_e = _utc_ts(2026, 6, 15, 22, 0), _utc_ts(2026, 6, 16, 21, 0)
    assert pad_open_1d_rest_end_ts("1d", est_s, est_e, far_now, root_symbol="MES") == (
        est_e + 4 * 3600
    )
    assert pad_open_1d_rest_end_ts("1d", edt_s, edt_e, far_now, root_symbol="MNQ") == (
        edt_e + 4 * 3600
    )

    # 5) Multiday span ending on Christmas Eve early close -> pads to Dec 25 01:00Z
    dec22_s = _utc_ts(2026, 12, 22, 23, 0)
    assert xmas_eve_sched.close_utc is not None
    assert pad_open_1d_rest_end_ts(
        "1d",
        dec22_s,
        xmas_eve_sched.close_utc,
        far_now,
        root_symbol="MES",
    ) == _utc_ts(2026, 12, 25, 1, 0)

    # 6) Multiday span ending mid-session after a prior early close -> max(+4h, prev_close_01z)
    dec23_sched = get_session_schedule(date(2026, 12, 23), root_symbol="MES")
    dec24_mid = _utc_ts(2026, 12, 24, 2, 0)
    assert pad_open_1d_rest_end_ts(
        "1d",
        dec23_sched.open_utc,
        dec24_mid,
        far_now,
        root_symbol="MES",
    ) == dec24_mid + 4 * 3600


@pytest.mark.asyncio
async def test_dr001_early_close_1d_pad_dec24_history_fixture(tmp_path: Path) -> None:
    """Contract: HistoryBackfillService on Christmas Eve 2026-12-24 early-close 1d session
    requests end_ts=2026-12-25T01:00:00Z, normalizes the 2026-12-24T00:00:00Z trade-date bar
    to session open (2026-12-23T23:00:00Z), and filters out adjacent-day Dec 25 bars outside
    [span_s, span_e).

    Defect caught: Unanchored +4h end_ts (22:15Z) returns 0 bars for Dec 24 early close,
    falsely marking PROVIDER_GAP, or leaks adjacent-day bars from the padded window.
    """
    settings = Settings(data_dir=tmp_path / "dr001_dec24" / "data", signalr_enabled=False)
    sqlite = SqliteStore(tmp_path / "dr001_dec24" / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)

    try:
        span_s = _utc_ts(2026, 12, 23, 23, 0)  # Dec 23 18:00 ET
        span_e = _utc_ts(2026, 12, 24, 18, 15)  # Dec 24 13:15 ET early close
        expected_req_end = _utc_ts(2026, 12, 25, 1, 0)
        dec24_mid = _utc_ts(2026, 12, 24, 0, 0)
        dec25_mid = _utc_ts(2026, 12, 25, 0, 0)
        eff_now = _utc_ts(2026, 12, 29, 10, 0)
        cid_da6 = "CON.F.US.DA6.H27"

        hist_calls: list[tuple[str, int, int]] = []

        class _Dec24MidnightRest:
            def active_redaction_secrets(self) -> tuple[str, ...]:
                return ()

            def redaction_scope(self) -> Any:
                return _FakeRestClient(lambda **_kw: []).redaction_scope()

            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tf = str(kw["timeframe"])
                s_ts = int(kw["start_ts"])
                e_ts = int(kw["end_ts"])
                hist_calls.append((tf, s_ts, e_ts))
                bars: list[dict[str, Any]] = []
                # Simulate TopstepX historical threshold: trade-date 1d bar omitted unless
                # end_ts > 2026-12-24 23:00:00Z. Dec 25 is a full holiday (must not leak),
                # so also assert the clean Dec 24 bar alone passes with quarantined_count=0.
                if tf == "1d" and s_ts <= span_s and e_ts > _utc_ts(2026, 12, 24, 23, 0):
                    bars.append(_wire_bar(dec24_mid, 0.6510, 0.6540, 0.6500, 0.6530, 120.0))
                    if include_adjacent_holiday:
                        bars.append(_wire_bar(dec25_mid, 0.6530, 0.6550, 0.6520, 0.6540, 10.0))
                return PaginatedBarsResult(
                    raw_bars=bars,
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        include_adjacent_holiday = False
        hist = HistoryBackfillService(settings, cast(Any, _Dec24MidnightRest()), parquet, sqlite)
        res = await hist.sync_and_read_bars(
            contract_id=cid_da6,
            live=False,
            timeframe="1d",
            start_ts=span_s,
            end_ts=span_e - 1,
            root_symbol="6A",
            now_utc=eff_now,
        )
        assert hist_calls == [("1d", span_s, expected_req_end)]
        assert res.provider_gap is False
        assert res.quarantined_count == 0
        assert res.is_complete is True
        assert [b.time for b in res.bars] == [span_s]
        assert res.bars[0].is_closed is True
        assert res.bars[0].close == pytest.approx(0.6530)

        # Verify an adjacent-day Dec 25 bar inside the padded window is quarantined/excluded.
        include_adjacent_holiday = True
        hist_calls.clear()
        res_adj = await hist.sync_and_read_bars(
            contract_id="CON.F.US.EU6.H27",
            live=False,
            timeframe="1d",
            start_ts=span_s,
            end_ts=span_e - 1,
            root_symbol="6E",
            now_utc=eff_now,
        )
        assert hist_calls == [("1d", span_s, expected_req_end)]
        assert res_adj.quarantined_count == 1
        assert [b.time for b in res_adj.bars] == [span_s]

        # Open-day adjacent bar (Thanksgiving Nov 26 -> Day After Nov 27) filters cleanly (0 q).
        tkg_s = _utc_ts(2026, 11, 25, 23, 0)
        tkg_e = _utc_ts(2026, 11, 26, 18, 0)
        tkg_req_end = _utc_ts(2026, 11, 27, 1, 0)
        tkg_mid = _utc_ts(2026, 11, 26, 0, 0)
        dat_mid = _utc_ts(2026, 11, 27, 0, 0)
        tkg_calls: list[tuple[str, int, int]] = []

        class _ThanksgivingRest:
            def active_redaction_secrets(self) -> tuple[str, ...]:
                return ()

            def redaction_scope(self) -> Any:
                return _FakeRestClient(lambda **_kw: []).redaction_scope()

            async def retrieve_bars_paginated(self, **kw: Any) -> PaginatedBarsResult:
                tkg_calls.append((str(kw["timeframe"]), int(kw["start_ts"]), int(kw["end_ts"])))
                return PaginatedBarsResult(
                    raw_bars=[
                        _wire_bar(tkg_mid, 6000.0, 6010.0, 5990.0, 6005.0, 100.0),
                        _wire_bar(dat_mid, 6005.0, 6020.0, 6000.0, 6015.0, 50.0),
                    ],
                    pages_fetched=1,
                    truncated=False,
                    provider_gap=False,
                    earliest_bar_time=None,
                    latest_bar_time=None,
                )

        hist_tkg = HistoryBackfillService(settings, cast(Any, _ThanksgivingRest()), parquet, sqlite)
        res_tkg = await hist_tkg.sync_and_read_bars(
            contract_id="CON.F.US.MES.Z26",
            live=False,
            timeframe="1d",
            start_ts=tkg_s,
            end_ts=tkg_e - 1,
            root_symbol="MES",
            now_utc=eff_now,
        )
        assert tkg_calls == [("1d", tkg_s, tkg_req_end)]
        assert res_tkg.quarantined_count == 0
        assert res_tkg.is_complete is True
        assert [b.time for b in res_tkg.bars] == [tkg_s]

        key_1d_da6 = StorageDatasetKey("topstepx", False, cid_da6, "1d")
        stored_bars = await parquet.read_bars(
            key_1d_da6, start_ts=span_s, end_ts=expected_req_end, include_provisional=False
        )
        assert [b.time for b in stored_bars] == [span_s]
        cov_hist = await sqlite.get_coverage_intervals(key_1d_da6)
        assert any(
            r.status == "COMPLETE" and r.start_ts == span_s and r.end_ts == span_e
            for r in cov_hist
        )
        assert all(r.end_ts <= span_e for r in cov_hist)
    finally:
        sqlite.close()
