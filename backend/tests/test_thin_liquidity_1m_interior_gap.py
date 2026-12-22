"""Regression tests for thin-liquidity 1m interior zero-trade gap recovery (TP-20261222-01).

Covers T1-T12 and T14 from Task Packet TP-20261222-01 (Candidate R8, policy R3-E5).
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from zoneinfo import ZoneInfo

import httpx
import pytest

from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import has_open_session_in_range
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import PaginatedBarsResult
from app.topstep.signalr_hub import SignalRTickEvent

CID_BP6 = "CON.F.US.BP6.H27"
_NY_TZ = ZoneInfo("America/New_York")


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


class _FakeRestClient:
    def __init__(self, base_ts: int) -> None:
        self.base_ts = base_ts
        self.omit_ts: set[int] = set()
        self.custom_bars: dict[int, dict[str, Any]] = {}
        self.requests: list[tuple[str, int, int]] = []
        self.truncated = False
        self.provider_gap = False
        self.fail_next_1m_exc: Exception | None = None
        self.inject_bad_bar_ts: int | None = None
        self.min_return_ts: int | None = None
        self.force_start_ts: int | None = None

    async def retrieve_bars_paginated(
        self,
        *,
        contract_id: str,
        timeframe: str,
        start_ts: int,
        end_ts: int,
        live_mode: bool = False,
        include_partial_bar: bool = False,
        root_symbol: str | None = None,
        **_kwargs: Any,
    ) -> PaginatedBarsResult:
        self.requests.append((timeframe, start_ts, end_ts))
        if timeframe == "1m" and self.fail_next_1m_exc is not None:
            exc = self.fail_next_1m_exc
            self.fail_next_1m_exc = None
            raise exc
        step = {"1m": 60, "5m": 300, "15m": 900, "45m": 2700, "1h": 3600}.get(timeframe, 300)
        eff_start = (
            max(start_ts, self.min_return_ts) if self.min_return_ts is not None else start_ts
        )
        raw: list[dict[str, Any]] = []
        t = (eff_start // step) * step
        if t < eff_start:
            t += step
        while t < end_ts:
            if t not in self.omit_ts:
                if timeframe == "1m" and self.inject_bad_bar_ts == t:
                    raw.append(
                        {
                            "t": datetime.fromtimestamp(t, tz=UTC)
                            .isoformat()
                            .replace("+00:00", "Z"),
                            "o": 1.25,
                            "h": 1.20,
                            "l": 1.30,
                            "c": 1.25,
                            "v": -5,
                        }
                    )
                elif t in self.custom_bars:
                    raw.append(dict(self.custom_bars[t]))
                else:
                    idx = max(0, (t - self.base_ts) // 60)
                    px = round(1.250 + idx * 0.0005, 5)
                    raw.append(
                        {
                            "t": datetime.fromtimestamp(t, tz=UTC)
                            .isoformat()
                            .replace("+00:00", "Z"),
                            "o": px,
                            "h": round(px + 0.0002, 5),
                            "l": round(px - 0.0002, 5),
                            "c": px,
                            "v": 10,
                        }
                    )
            t += step
        return PaginatedBarsResult(
            raw_bars=raw,
            pages_fetched=1,
            truncated=self.truncated,
            provider_gap=self.provider_gap,
            earliest_bar_time=(eff_start if raw else None),
            latest_bar_time=(end_ts - step if raw else None),
        )


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-interior-gap"})
    )


async def _wait_contract_recovery(svc: LiveFeedService, cid: str) -> None:
    c_state = svc._contracts[cid]
    if c_state.recovery_task is not None:
        await c_state.recovery_task


def _make_bar(ts: int, *, px: float = 1.25, vol: float = 10.0) -> OHLCVBar:
    return OHLCVBar(
        time=ts,
        open=px,
        high=round(px + 0.0002, 5),
        low=round(px - 0.0002, 5),
        close=px,
        volume=vol,
        is_closed=True,
    )


def _find_globex_session_open_after_break(root_symbol: str = "6B") -> int:
    """Return an America/New_York-aligned 6B session open timestamp following a closed minute."""
    for day in (21, 22, 23):
        for hour in (17, 18, 19):
            ts = int(datetime(2026, 12, day, hour, 0, 0, tzinfo=_NY_TZ).timestamp())
            if not has_open_session_in_range(
                ts - 60, ts, root_symbol=root_symbol
            ) and has_open_session_in_range(ts, ts + 60, root_symbol=root_symbol):
                return ts
    raise AssertionError(f"Could not find Globex session open break for {root_symbol}")


async def _build_env(
    tmp_path: Path,
    *,
    t0: int,
    wall_init: int,
    mono_init: float = 100.0,
    late_tick_grace_sec: int = 2,
    recovery_timeframes: tuple[str, ...] = ("1m", "5m"),
    scanner_enabled: bool = False,
    on_bar_signal: Any = None,
    rest_client: _FakeRestClient | None = None,
    wm_1m: int | None = None,
    wm_5m: int | None = None,
) -> tuple[
    LiveFeedService,
    SqliteStore,
    ParquetStore,
    _FakeRestClient,
    WsBroadcaster,
    list[int],
    list[float],
    httpx.AsyncClient,
]:
    wall = [wall_init]
    mono = [mono_init]
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        late_tick_grace_sec=late_tick_grace_sec,
        per_contract_recovery_enabled=True,
    )
    sqlite = SqliteStore(tmp_path / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    broadcaster = WsBroadcaster()
    hub = _ConnectedStubHub([CID_BP6])
    rest = rest_client if rest_client is not None else _FakeRestClient(t0)

    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")
    key_5m = StorageDatasetKey("topstepx", False, CID_BP6, "5m")
    if wm_1m is not None:
        await sqlite.upsert_watermark(key_1m, wm_1m, force=True)
    if wm_5m is not None:
        await sqlite.upsert_watermark(key_5m, wm_5m, force=True)

    client = httpx.AsyncClient(transport=_make_auth_transport())
    auth = TopstepAuthService(settings, client)
    await auth.login("alice", "key-interior-gap")
    svc = LiveFeedService(
        settings,
        auth,
        cast(Any, rest),
        parquet,
        sqlite,
        broadcaster=broadcaster,
        signalr_hub=cast(Any, hub),
        coordinator=coord,
        recovery_timeframes=recovery_timeframes,
        scanner_enabled=scanner_enabled,
        on_bar_signal=on_bar_signal,
        clock=lambda: wall[0],
        monotonic_clock=lambda: mono[0],
        degraded_retry_interval_sec=15.0,
        bar_close_flush_grace_sec=late_tick_grace_sec,
    )
    await svc.set_active_contracts([(CID_BP6, "6B")], live_mode=False)
    return svc, sqlite, parquet, rest, broadcaster, wall, mono, client


@pytest.mark.asyncio
async def test_t1_t5_interior_gap_qualification_and_boundaries(tmp_path: Path) -> None:
    """Contract: Recent interior 1m gaps <= 300s with valid left/right witnesses qualify
    on the 2nd clean independent REST pass >= 15.0s apart; 14.9s, 301s, trailing edge,
    mid-session left-clip, and missing left witness all fail closed (DEGRADED);
    Globex session open boundary satisfies left_proven.

    Defect caught: Thin-liquidity contracts like 6B stay trapped in DEGRADED for 900s on
    short interior zero-trade omissions, or boundary checks relax 301s/14.9s/trailing/left-clip.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")
    key_5m = StorageDatasetKey("topstepx", False, CID_BP6, "5m")

    # Case A: 60s interior omission (06:10), witness at 06:11 (exact span_e) and 06:09 (left).
    svc, sqlite, _pq, rest, _bc, _wall, mono, client = await _build_env(
        tmp_path / "case_a",
        t0=t0,
        wall_init=t0 + 12 * 60 + 5,  # closed_1m_end = 06:12, witness at 06:11 == span_e
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc._contracts[CID_BP6]
        rest.omit_ts = {t0 + 10 * 60}

        # Pass 1 (t=100.0): must remain DEGRADED
        svc._launch_contract_recovery(c, reason="t1_p1")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_confirmed) == 0

        # Early retry (t=114.9 -> dt=14.9s < 15.0s): must remain DEGRADED
        mono[0] = 114.9
        svc._launch_contract_recovery(c, reason="t1_early")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_confirmed) == 0

        # Pass 2 (t=115.0 -> dt=15.0s from first_seen_mono=100.0):
        # qualifies Tier 2 -> LIVE, 1m wm advances to 06:11.
        mono[0] = 115.0
        svc._launch_contract_recovery(c, reason="t1_p2")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "LIVE"
        wm_1m_after = await sqlite.get_watermark(key_1m)
        assert wm_1m_after is not None and wm_1m_after.last_closed_bar_time == t0 + 11 * 60
        assert (t0 + 10 * 60, t0 + 11 * 60) in c.recent_interior_omission_confirmed

        # Advance past 06:20 so overlapping closed 5m [06:10, 06:15) is PROVIDER_GAP
        # and next clean 5m [06:15, 06:20) closes COMPLETE + advances 5m watermark.
        svc._clock = lambda: t0 + 21 * 60 + 5
        mono[0] = 140.0
        svc._launch_contract_recovery(c, reason="t1_next_5m")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "LIVE"
        cov_5m = await sqlite.get_coverage_intervals(key_5m)
        assert any(
            iv.start_ts == t0 + 10 * 60
            and iv.end_ts == t0 + 15 * 60
            and iv.status == "PROVIDER_GAP"
            for iv in cov_5m
        )
        assert any(
            iv.start_ts <= t0 + 15 * 60
            and iv.end_ts >= t0 + 20 * 60
            and iv.status == "COMPLETE"
            for iv in cov_5m
        )
        wm_5m_after = await sqlite.get_watermark(key_5m)
        assert wm_5m_after is not None and wm_5m_after.last_closed_bar_time == t0 + 15 * 60
        await svc.stop()
    finally:
        await client.aclose()
        sqlite.close()

    # Case B: Exact 300s interior run qualifies vs 301s (6 x 60s = 360s) blocks.
    svc_300, sq_300, _pq, rest_300, _bc, _w, mono_300, cl_300 = await _build_env(
        tmp_path / "case_300s",
        t0=t0,
        wall_init=t0 + 20 * 60 + 5,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc_300._contracts[CID_BP6]
        rest_300.omit_ts = {t0 + m * 60 for m in range(10, 15)}  # 300s
        svc_300._launch_contract_recovery(c, reason="b300_p1")
        await _wait_contract_recovery(svc_300, CID_BP6)
        assert c.state == "DEGRADED"
        mono_300[0] = 115.0
        await svc_300.run_watchdog_tick()
        await _wait_contract_recovery(svc_300, CID_BP6)
        assert c.state == "LIVE"
        await svc_300.stop()
    finally:
        await cl_300.aclose()
        sq_300.close()

    svc_360, sq_360, _pq, rest_360, _bc, _w, mono_360, cl_360 = await _build_env(
        tmp_path / "case_360s",
        t0=t0,
        wall_init=t0 + 20 * 60 + 5,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc_360._contracts[CID_BP6]
        rest_360.omit_ts = {t0 + m * 60 for m in range(10, 16)}  # 360s (> 300s)
        svc_360._launch_contract_recovery(c, reason="b360_p1")
        await _wait_contract_recovery(svc_360, CID_BP6)
        mono_360[0] = 115.0
        await svc_360.run_watchdog_tick()
        await _wait_contract_recovery(svc_360, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_confirmed) == 0
        await svc_360.stop()
    finally:
        await cl_360.aclose()
        sq_360.close()

    # Case C (T5): Trailing omission at closed_1m_end stays DEGRADED.
    svc_tr, sq_tr, _pq, rest_tr, _bc, _w, mono_tr, cl_tr = await _build_env(
        tmp_path / "case_trailing",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,  # closed_1m_end = 06:13
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc_tr._contracts[CID_BP6]
        rest_tr.omit_ts = {t0 + 12 * 60}  # trailing minute
        svc_tr._launch_contract_recovery(c, reason="tr_p1")
        await _wait_contract_recovery(svc_tr, CID_BP6)
        mono_tr[0] = 115.0
        await svc_tr.run_watchdog_tick()
        await _wait_contract_recovery(svc_tr, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_confirmed) == 0
        await svc_tr.stop()
    finally:
        await cl_tr.aclose()
        sq_tr.close()

    # Case D: Missing left witness (06:09 & 06:10 omitted with wm=06:12 on 1m-only recovery ->
    # backfill starts at 06:09, 06:08 never fetched/persisted -> left_proven False -> fails closed).
    svc_lw, sq_lw, _pq, rest_lw, _bc, _w, mono_lw, cl_lw = await _build_env(
        tmp_path / "case_missing_left",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0 + 12 * 60,
        wm_5m=None,
        recovery_timeframes=("1m",),
    )
    try:
        c = svc_lw._contracts[CID_BP6]
        c.unhealed_gap_buckets["1m"] = {t0 + 10 * 60}
        c.unhealed_gap_starts["1m"] = t0 + 10 * 60
        rest_lw.omit_ts = {t0 + 9 * 60, t0 + 10 * 60}
        svc_lw._launch_contract_recovery(c, reason="ml_p1")
        await _wait_contract_recovery(svc_lw, CID_BP6)
        reqs_lw = [r[1] for r in rest_lw.requests if r[0] == "1m"]
        assert reqs_lw and all(s >= t0 + 9 * 60 for s in reqs_lw)
        mono_lw[0] = 115.0
        await svc_lw.run_watchdog_tick()
        await _wait_contract_recovery(svc_lw, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_confirmed) == 0
        await svc_lw.stop()
    finally:
        await cl_lw.aclose()
        sq_lw.close()

    # Case E (T1_left_boundary): Restrictive left-witness padding fetches 06:09 and qualifies.
    svc_pad, sq_pad, _pq, rest_pad, _bc, _w, mono_pad, cl_pad = await _build_env(
        tmp_path / "case_pad",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0 + 12 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc_pad._contracts[CID_BP6]
        c.unhealed_gap_buckets["1m"] = {t0 + 10 * 60}
        c.unhealed_gap_starts["1m"] = t0 + 10 * 60
        rest_pad.omit_ts = {t0 + 10 * 60}
        svc_pad._launch_contract_recovery(c, reason="pad_p1")
        await _wait_contract_recovery(svc_pad, CID_BP6)
        reqs_1m = [r[1] for r in rest_pad.requests if r[0] == "1m"]
        assert reqs_1m and min(reqs_1m) <= t0 + 9 * 60
        assert c.state == "DEGRADED"
        mono_pad[0] = 115.0
        await svc_pad.run_watchdog_tick()
        await _wait_contract_recovery(svc_pad, CID_BP6)
        assert c.state == "LIVE"
        await svc_pad.stop()
    finally:
        await cl_pad.aclose()
        sq_pad.close()

    # Case F: 900s Tier 1 boundary (end_ts == closed_1m_end - 900) passes Pass 1,
    # while end_ts == closed_1m_end - 840 (strictly inside recent 900s window) blocks Pass 1.
    svc_t1b, sq_t1b, _pq, rest_t1b, _bc, _w, _m, cl_t1b = await _build_env(
        tmp_path / "case_900_tier1",
        t0=t0,
        wall_init=t0 + 25 * 60 + 5,  # closed_1m_end = 06:25 -> cutoff = 06:10
        wm_1m=t0 + 8 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc_t1b._contracts[CID_BP6]
        rest_t1b.omit_ts = {t0 + 9 * 60}  # [06:09, 06:10) end_ts == cutoff -> Tier 1
        svc_t1b._launch_contract_recovery(c, reason="t1_exact_900")
        await _wait_contract_recovery(svc_t1b, CID_BP6)
        assert c.state == "LIVE"
        assert len(c.recent_interior_omission_confirmed) == 0
        await svc_t1b.stop()
    finally:
        await cl_t1b.aclose()
        sq_t1b.close()

    svc_899, sq_899, _pq, rest_899, _bc, _w, _m, cl_899 = await _build_env(
        tmp_path / "case_899_tier2",
        t0=t0,
        wall_init=t0 + 25 * 60 + 5,  # cutoff = 06:10
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc_899._contracts[CID_BP6]
        rest_899.omit_ts = {t0 + 10 * 60}  # [06:10, 06:11) end_ts > cutoff -> Tier 2 (blocks P1)
        svc_899._launch_contract_recovery(c, reason="t2_inside_900")
        await _wait_contract_recovery(svc_899, CID_BP6)
        assert c.state == "DEGRADED"
        await svc_899.stop()
    finally:
        await cl_899.aclose()
        sq_899.close()

    # Case G: Globex session open break satisfies left_proven even with no bar at s - 60.
    sess_open = _find_globex_session_open_after_break("6B")
    svc_so, sq_so, _pq, rest_so, _bc, _w, mono_so, cl_so = await _build_env(
        tmp_path / "case_session_open",
        t0=sess_open,
        wall_init=sess_open + 3 * 60 + 5,
        wm_1m=None,
        wm_5m=None,
        recovery_timeframes=("1m",),
    )
    try:
        c = svc_so._contracts[CID_BP6]
        rest_so.omit_ts = {sess_open}  # missing exact first minute after session break
        svc_so._launch_contract_recovery(c, reason="so_p1")
        await _wait_contract_recovery(svc_so, CID_BP6)
        assert c.state == "DEGRADED"
        mono_so[0] = 115.0
        await svc_so.run_watchdog_tick()
        await _wait_contract_recovery(svc_so, CID_BP6)
        assert c.state == "LIVE"
        assert (sess_open, sess_open + 60) in c.recent_interior_omission_confirmed
        await svc_so.stop()
    finally:
        await cl_so.aclose()
        sq_so.close()


@pytest.mark.asyncio
async def test_t2_t3_healing_and_non_destructive_guards(tmp_path: Path) -> None:
    """Contract: Transient omissions heal cleanly on Pass 2; late bars arriving after LIVE
    upgrade PROVIDER_GAP -> COMPLETE on subsequent recovery; Tier 2 NEVER deletes local
    Parquet bars and NEVER retires startup_pending_fences or close_intent_journal.

    Defect caught: Tier 2 performing destructive Parquet deletion, retiring durable
    fences, or failing to heal a once-confirmed span when the late bar returns.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    gap_ts = t0 + 10 * 60
    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")

    # T2a: Transient omission (absent Pass 1, present Pass 2) heals to COMPLETE immediately.
    svc_tr, sq_tr, _pq, rest_tr, _bc, _w, mono_tr, cl_tr = await _build_env(
        tmp_path / "t2_transient",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc_tr._contracts[CID_BP6]
        rest_tr.omit_ts = {gap_ts}
        svc_tr._launch_contract_recovery(c, reason="t2a_p1")
        await _wait_contract_recovery(svc_tr, CID_BP6)
        assert c.state == "DEGRADED"
        assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_first_seen

        rest_tr.omit_ts.clear()
        mono_tr[0] = 105.0
        svc_tr._launch_contract_recovery(c, reason="t2a_p2_heal")
        await _wait_contract_recovery(svc_tr, CID_BP6)
        assert c.state == "LIVE"
        assert (gap_ts, gap_ts + 60) not in c.recent_interior_omission_first_seen
        assert (gap_ts, gap_ts + 60) not in c.recent_interior_omission_confirmed
        cov_1m = await sq_tr.get_coverage_intervals(key_1m)
        assert any(
            iv.start_ts <= gap_ts and iv.end_ts >= gap_ts + 60 and iv.status == "COMPLETE"
            for iv in cov_1m
        )
        await svc_tr.stop()
    finally:
        await cl_tr.aclose()
        sq_tr.close()

    # T2b + T3: Local Parquet bytes preserved, startup_pending_fence preserved,
    # and late bar heals after LIVE.
    svc, sqlite, parquet, rest, _bc, _w, mono, client = await _build_env(
        tmp_path / "t2b_t3",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc._contracts[CID_BP6]
        local_bar = _make_bar(gap_ts, px=999.0, vol=777.0)
        await parquet.upsert_bars(
            key_1m, [_make_bar(t0 + m * 60) for m in range(10)] + [local_bar]
        )
        await sqlite.add_startup_pending_fences(
            key_1m, [(gap_ts, gap_ts + 60, "protected_t3_fence")]
        )
        rest.omit_ts = {gap_ts}

        # Pass 1 & Pass 2 (with fence present, contract stays DEGRADED because of fence,
        # but Tier 2 confirmation must NOT delete Parquet or retire the startup fence!)
        svc._launch_contract_recovery(c, reason="t3_p1")
        await _wait_contract_recovery(svc, CID_BP6)
        mono[0] = 115.0
        await svc.run_watchdog_tick()
        await _wait_contract_recovery(svc, CID_BP6)
        assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_confirmed
        disk_bars = await parquet.read_bars(
            key_1m, start_ts=gap_ts, end_ts=gap_ts, include_provisional=False
        )
        assert len(disk_bars) == 1 and disk_bars[0].close == 999.0
        fences = await sqlite.get_startup_pending_fences(key=key_1m)
        assert len(fences) == 1

        # Remove fence manually to verify late bar heals PROVIDER_GAP -> COMPLETE after LIVE
        await sqlite.remove_startup_pending_fence_intervals(
            key_1m, [(gap_ts, gap_ts + 60)], clear_unknown_floor=False
        )
        mono[0] = 130.0
        svc._launch_contract_recovery(c, reason="t3_release_live")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "LIVE"

        # Late bar returns on a subsequent recovery crossing gap_ts
        rest.omit_ts.clear()
        rest.custom_bars[gap_ts] = {
            "t": datetime.fromtimestamp(gap_ts, tz=UTC).isoformat().replace("+00:00", "Z"),
            "o": 1.255,
            "h": 1.256,
            "l": 1.254,
            "c": 1.255,
            "v": 15,
        }
        c.unhealed_gap_buckets["1m"] = {gap_ts}
        c.unhealed_gap_starts["1m"] = gap_ts
        mono[0] = 145.0
        svc._launch_contract_recovery(c, reason="t2b_late_heal")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "LIVE"
        cov_1m_after = await sqlite.get_coverage_intervals(key_1m)
        assert any(
            iv.start_ts <= gap_ts and iv.end_ts >= gap_ts + 60 and iv.status == "COMPLETE"
            for iv in cov_1m_after
        )
        assert (gap_ts, gap_ts + 60) not in c.recent_interior_omission_confirmed
        await svc.stop()
    finally:
        await client.aclose()
        sqlite.close()


@pytest.mark.asyncio
async def test_t4_aggregate_420s_persisted_cohort_cap(tmp_path: Path) -> None:
    """Contract: Aggregate recent-900s cohort cap (420s) is computed on the coalesced union
    of persisted SQLite cov_1m PROVIDER_GAP + confirmed + candidates. Breaching 420s clears
    BOTH first_seen and confirmed maps and blocks even narrower same-horizon retries until
    a member span heals or ages past 900s.

    Defect caught: Aggregate cap checks only in-memory candidates, allowing repeated narrow
    retries to cumulatively excuse > 420s within the recent 900s window.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    # Case A: 2 x 240s = 480s (> 420s)
    svc, sqlite, _pq, rest, _bc, _w, mono, client = await _build_env(
        tmp_path / "t4_480s",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0,
        wm_5m=t0,
        recovery_timeframes=("1m",),
    )
    try:
        c = svc._contracts[CID_BP6]
        run1 = {t0 + m * 60 for m in range(1, 5)}  # 06:01..06:05 (240s)
        run2 = {t0 + m * 60 for m in range(7, 11)}  # 06:07..06:11 (240s)
        rest.omit_ts = run1 | run2

        svc._launch_contract_recovery(c, reason="t4_p1")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "DEGRADED"

        mono[0] = 115.0
        await svc.run_watchdog_tick()
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_first_seen) == 0
        assert len(c.recent_interior_omission_confirmed) == 0

        # Narrower same-horizon retry covering ONLY run2 (>= 06:05), suppressing persisted-gap
        # pullback during these 2 passes so actual REST requests exclude 06:01..06:05 while SQLite
        # cov_1m still retains the 480s PROVIDER_GAP cohort.
        key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")
        await sqlite.upsert_watermark(key_1m, t0 + 8 * 60, force=True)
        orig_restore = svc._restore_persisted_gap_buckets

        async def _noop_restore(*_a: Any, **_kw: Any) -> None:
            return None

        cast(Any, svc)._restore_persisted_gap_buckets = _noop_restore
        c.unhealed_gap_buckets["1m"] = {t0 + 7 * 60}
        c.unhealed_gap_starts["1m"] = t0 + 7 * 60
        rest.requests.clear()
        mono[0] = 130.0
        svc._launch_contract_recovery(c, reason="t4_narrow_p1")
        await _wait_contract_recovery(svc, CID_BP6)
        mono[0] = 145.0
        svc._launch_contract_recovery(c, reason="t4_narrow_p2")
        await _wait_contract_recovery(svc, CID_BP6)
        cast(Any, svc)._restore_persisted_gap_buckets = orig_restore
        narrow_starts = [r[1] for r in rest.requests if r[0] == "1m"]
        assert narrow_starts and all(s >= t0 + 5 * 60 for s in narrow_starts)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_confirmed) == 0

        # Healing run1 drops persisted cohort from 480s to 240s <= 420s -> recovers LIVE
        rest.omit_ts = set(run2)
        c.unhealed_gap_buckets["1m"] = {t0 + 1 * 60}
        c.unhealed_gap_starts["1m"] = t0 + 1 * 60
        await sqlite.upsert_watermark(key_1m, t0, force=True)
        mono[0] = 160.0
        svc._launch_contract_recovery(c, reason="t4_heal_p1")
        await _wait_contract_recovery(svc, CID_BP6)
        mono[0] = 175.0
        svc._launch_contract_recovery(c, reason="t4_heal_p2")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "LIVE"
        await svc.stop()
    finally:
        await client.aclose()
        sqlite.close()

    # Case B: 2 x 180s = 360s (<= 420s) qualifies on Pass 2.
    svc2, sq2, _pq2, rest2, _bc2, _w2, mono2, cl2 = await _build_env(
        tmp_path / "t4_360s",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0,
        wm_5m=t0,
    )
    try:
        c = svc2._contracts[CID_BP6]
        rest2.omit_ts = {t0 + m * 60 for m in (1, 2, 3, 7, 8, 9)}  # 180s + 180s = 360s
        svc2._launch_contract_recovery(c, reason="t4_360_p1")
        await _wait_contract_recovery(svc2, CID_BP6)
        assert c.state == "DEGRADED"
        mono2[0] = 115.0
        await svc2.run_watchdog_tick()
        await _wait_contract_recovery(svc2, CID_BP6)
        assert c.state == "LIVE"
        await svc2.stop()
    finally:
        await cl2.aclose()
        sq2.close()


@pytest.mark.asyncio
async def test_t6_t7_t8_adverse_invalidation_watchdog_lineage_and_legacy_rows(
    tmp_path: Path,
) -> None:
    """Contract: truncated=True alone, provider_gap=True alone, validation issues,
    intervening REST failure, global takeover, overflow, TTL (>900s), and legacy restart
    rows all invalidate/block Tier 2; normal single-contract watchdog retries (gen 1->2)
    preserve observation lineage; tracker maps cap at 64 entries.

    Defect caught: Adverse passes failing to clear tracked observations, watchdog retries
    accidentally resetting lineage, or legacy persisted rows bypassing 2-pass proof.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    gap_ts = t0 + 10 * 60
    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")

    # T6: truncated=True alone & provider_gap=True alone
    for flag_name in ("truncated", "provider_gap"):
        svc, sq, _pq, rest, _bc, _w, mono, cl = await _build_env(
            tmp_path / f"t6_{flag_name}",
            t0=t0,
            wall_init=t0 + 13 * 60 + 5,
            wm_1m=t0 + 9 * 60,
            wm_5m=t0 + 5 * 60,
        )
        try:
            c = svc._contracts[CID_BP6]
            rest.omit_ts = {gap_ts}
            svc._launch_contract_recovery(c, reason="t6_p1")
            await _wait_contract_recovery(svc, CID_BP6)
            assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_first_seen

            setattr(rest, flag_name, True)
            mono[0] = 115.0
            svc._launch_contract_recovery(c, reason="t6_adverse")
            await _wait_contract_recovery(svc, CID_BP6)
            assert c.state == "DEGRADED"
            assert len(c.recent_interior_omission_first_seen) == 0
            assert len(c.recent_interior_omission_confirmed) == 0
            await svc.stop()
        finally:
            await cl.aclose()
            sq.close()

    # T7: Normal watchdog retry (gen 1->2) survives; intervening validation issue,
    # global takeover, and overflow all invalidate.
    svc7, sq7, _pq7, rest7, _bc7, _w7, mono7, cl7 = await _build_env(
        tmp_path / "t7_lineage",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc7._contracts[CID_BP6]
        rest7.omit_ts = {gap_ts}

        # Watchdog retry gen 1 -> 2 qualifies
        svc7._launch_contract_recovery(c, reason="t7_p1")
        await _wait_contract_recovery(svc7, CID_BP6)
        gen1 = c.generation
        mono7[0] = 115.0
        await svc7.run_watchdog_tick()
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.generation > gen1
        assert c.state == "LIVE"

        # Intervening REST exception between Pass 1 and Pass 2 clears tracked maps
        # and keeps next clean pass DEGRADED.
        rest7.fail_next_1m_exc = RuntimeError("rest_503")
        mono7[0] = 122.0
        svc7._launch_contract_recovery(c, reason="t7_rest_503_between_p1_p2")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_first_seen) == 0
        assert len(c.recent_interior_omission_confirmed) == 0
        # Re-confirm cleanly (2 passes) then test REST exception AFTER Pass 2 confirmation.
        mono7[0] = 124.0
        svc7._launch_contract_recovery(c, reason="t7_re_p1_clean")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "DEGRADED"
        assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_first_seen
        mono7[0] = 126.0
        rest7.fail_next_1m_exc = RuntimeError("rest_503")
        svc7._launch_contract_recovery(c, reason="t7_rest_503_p1_to_p2")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_first_seen) == 0
        assert len(c.recent_interior_omission_confirmed) == 0

        # Seed Pass 1 -> Pass 2 -> LIVE, then test REST exception AFTER Pass 2 confirmed.
        mono7[0] = 128.0
        svc7._launch_contract_recovery(c, reason="t7_re_p1_for_post_p2")
        await _wait_contract_recovery(svc7, CID_BP6)
        mono7[0] = 144.0
        svc7._launch_contract_recovery(c, reason="t7_re_p2_for_post_p2")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "LIVE"
        assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_confirmed
        rest7.fail_next_1m_exc = RuntimeError("rest_503")
        mono7[0] = 146.0
        svc7._launch_contract_recovery(c, reason="t7_rest_503_after_p2")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_first_seen) == 0
        assert len(c.recent_interior_omission_confirmed) == 0

        # Re-confirm and test global takeover while ALREADY in confirmed with advanced 1m wm:
        # _prune_ancient_provider_gaps_upfront must NOT prune restored recent gap bucket,
        # backfill_start must include gap_ts, and contract stays DEGRADED until 2 fresh passes.
        mono7[0] = 148.0
        svc7._launch_contract_recovery(c, reason="t7_tk_p1")
        await _wait_contract_recovery(svc7, CID_BP6)
        mono7[0] = 164.0
        svc7._launch_contract_recovery(c, reason="t7_tk_p2")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "LIVE"
        assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_confirmed
        await sq7.upsert_watermark(key_1m, t0 + 12 * 60, force=True)
        svc7._bump_generation_and_cancel_live_tasks()
        assert len(c.recent_interior_omission_first_seen) == 0
        assert len(c.recent_interior_omission_confirmed) == 0
        c.unhealed_gap_buckets["1m"] = {gap_ts}
        c.unhealed_gap_starts["1m"] = gap_ts
        await svc7._prune_ancient_provider_gaps_upfront(
            cid=CID_BP6,
            c_state=c,
            key_1m=key_1m,
            closed_end_1m=t0 + 13 * 60,
            align_for_higher_tfs=("5m",),
            expected_gen=svc7._generation,
        )
        assert gap_ts in c.unhealed_gap_buckets.get("1m", set())
        rest7.requests.clear()
        mono7[0] = 180.0
        svc7._launch_contract_recovery(c, reason="t7_post_tk_p1")
        await _wait_contract_recovery(svc7, CID_BP6)
        post_tk_starts = [r[1] for r in rest7.requests if r[0] == "1m"]
        assert post_tk_starts and min(post_tk_starts) <= gap_ts
        assert c.state == "DEGRADED"
        mono7[0] = 196.0
        svc7._launch_contract_recovery(c, reason="t7_post_tk_p2")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "LIVE"

        # Explicit > 900s monotonic TTL expiry check in _prune_ancient_provider_gaps_upfront:
        c.recent_interior_omission_confirmed[(gap_ts, gap_ts + 60)] = (
            196.0,
            c.interior_fetch_seq,
            svc7._generation,
            c.generation,
            c.interior_lineage_epoch,
        )
        c.unhealed_gap_buckets["1m"] = {gap_ts}
        c.unhealed_gap_starts["1m"] = gap_ts
        mono7[0] = 196.0 + 901.0
        await svc7._prune_ancient_provider_gaps_upfront(
            cid=CID_BP6,
            c_state=c,
            key_1m=key_1m,
            closed_end_1m=t0 + 13 * 60,
            align_for_higher_tfs=("5m",),
            expected_gen=svc7._generation,
        )
        assert gap_ts in c.unhealed_gap_buckets.get("1m", set())
        assert (gap_ts, gap_ts + 60) not in c.recent_interior_omission_confirmed

        # Intervening validation issue invalidates confirmed + first_seen
        rest7.inject_bad_bar_ts = t0 + 11 * 60
        mono7[0] = 1105.0
        svc7._launch_contract_recovery(c, reason="t7_bad_bar")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "DEGRADED"
        assert len(c.recent_interior_omission_first_seen) == 0
        assert len(c.recent_interior_omission_confirmed) == 0

        # Clear CORRUPTED on a clean pass (pre_repair_defective_spans blocks same-pass seeding),
        # then re-seed Pass 1 and simulate global takeover (global_gen bump) -> Pass 2 DEGRADED.
        rest7.inject_bad_bar_ts = None
        mono7[0] = 1120.0
        svc7._launch_contract_recovery(c, reason="t7_clear_corrupted")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert len(c.recent_interior_omission_first_seen) == 0
        mono7[0] = 1125.0
        svc7._launch_contract_recovery(c, reason="t7_reseed_p1")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_first_seen
        svc7._bump_generation_and_cancel_live_tasks()
        mono7[0] = 1140.0
        svc7._launch_contract_recovery(c, reason="t7_after_global_bump")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert c.state == "DEGRADED"

        # Capacity cap at 64 entries
        for i in range(70):
            span = (t0 + i * 60, t0 + (i + 1) * 60)
            c.recent_interior_omission_first_seen[span] = (
                1140.0 + i * 0.01,
                1,
                svc7._generation,
                c.generation,
                c.interior_lineage_epoch,
            )
        mono7[0] = 1155.0
        svc7._launch_contract_recovery(c, reason="t7_cap_check")
        await _wait_contract_recovery(svc7, CID_BP6)
        assert len(c.recent_interior_omission_first_seen) <= 64
        await svc7.stop()
    finally:
        await cl7.aclose()
        sq7.close()

    # T8: Legacy persisted PROVIDER_GAP row stays blocking until 2 clean passes in current session.
    svc8, sq8, _pq8, rest8, _bc8, _w8, mono8, cl8 = await _build_env(
        tmp_path / "t8_legacy",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc8._contracts[CID_BP6]
        await sq8.record_coverage(key_1m, gap_ts, gap_ts + 60, status="PROVIDER_GAP")
        rest8.omit_ts = {gap_ts}
        svc8._launch_contract_recovery(c, reason="t8_p1")
        await _wait_contract_recovery(svc8, CID_BP6)
        assert c.state == "DEGRADED"
        mono8[0] = 115.0
        await svc8.run_watchdog_tick()
        await _wait_contract_recovery(svc8, CID_BP6)
        assert c.state == "LIVE"
        await svc8.stop()
    finally:
        await cl8.aclose()
        sq8.close()


@pytest.mark.asyncio
async def test_t9_t10_t11_t12_r64_pruning_open_htf_split_and_15m(tmp_path: Path) -> None:
    """Contract: R6-4 affected_intervals stay RECOVERY_OWNED under Tier 2;
    _prune_ancient_provider_gaps_upfront keeps unconfirmed recent 1m, prunes confirmed
    Tier 2, and keeps truncated HTF PROVIDER_GAP; open-HTF durable barriers stay strict
    while barrier-free open HTF progresses; clear_floor_htf blocks under Tier 2;
    Scanner 15m prerequisite stays independent of 1m Tier 2.

    Defect caught: Tier 2 weakening R6-4, retiring unknown_floor / durable open-HTF
    barriers, pruning unconfirmed recheck windows, or bypassing 15m bootstrap.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    gap_ts = t0 + 10 * 60
    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")
    key_5m = StorageDatasetKey("topstepx", False, CID_BP6, "5m")

    svc, sqlite, _pq, rest, _bc, _w, mono, client = await _build_env(
        tmp_path / "t9_t12",
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    try:
        c = svc._contracts[CID_BP6]
        rest.omit_ts = {gap_ts}
        # T9: R6-4 affected_intervals blocks release to LIVE
        c.affected_intervals["1m"] = {(gap_ts, gap_ts + 60)}
        c.write_owner_mode = "RECOVERY_OWNED"
        svc._launch_contract_recovery(c, reason="t9_p1")
        await _wait_contract_recovery(svc, CID_BP6)
        mono[0] = 115.0
        await svc.run_watchdog_tick()
        await _wait_contract_recovery(svc, CID_BP6)
        assert (gap_ts, gap_ts + 60) in c.recent_interior_omission_confirmed
        assert await svc._can_release_contract_to_live(c, eff_now=t0 + 13 * 60 + 5) is False
        assert c.write_owner_mode == "RECOVERY_OWNED"

        # T10: _prune_ancient_provider_gaps_upfront keeps truncated HTF PROVIDER_GAP,
        # prunes confirmed Tier 2 1m, keeps unconfirmed recent 1m.
        unconf_ts = t0 + 11 * 60
        await sqlite.record_coverage(key_1m, unconf_ts, unconf_ts + 60, status="PROVIDER_GAP")
        await sqlite.record_coverage(
            key_5m, t0 + 10 * 60, t0 + 15 * 60, status="PROVIDER_GAP", truncated=True
        )
        c.affected_intervals.clear()
        c.unhealed_gap_buckets["1m"] = {gap_ts, unconf_ts}
        c.unhealed_gap_starts["1m"] = gap_ts
        c.unhealed_gap_buckets["5m"] = {t0 + 10 * 60}
        c.unhealed_gap_starts["5m"] = t0 + 10 * 60
        await svc._prune_ancient_provider_gaps_upfront(
            cid=CID_BP6,
            c_state=c,
            key_1m=key_1m,
            closed_end_1m=t0 + 13 * 60,
            align_for_higher_tfs=("5m",),
            expected_gen=svc._generation,
        )
        assert gap_ts not in c.unhealed_gap_buckets.get("1m", set())
        assert unconf_ts in c.unhealed_gap_buckets.get("1m", set())
        assert c.unhealed_gap_starts.get("1m") == unconf_ts
        assert t0 + 10 * 60 in c.unhealed_gap_buckets.get("5m", set())

        # T11: Durable unknown_floor fence on 5m must NOT be cleared when Tier 2 1m is active.
        await sqlite.add_startup_pending_fences(
            key_5m, [(t0 + 10 * 60, t0 + 15 * 60, "unknown_floor")]
        )
        c.unhealed_gap_buckets.pop("1m", None)
        c.unhealed_gap_starts.pop("1m", None)
        mono[0] = 130.0
        svc._launch_contract_recovery(c, reason="t11_fence_guard")
        await _wait_contract_recovery(svc, CID_BP6)
        fences_5m = await sqlite.get_startup_pending_fences(key=key_5m)
        assert any(f.reason == "unknown_floor" for f in fences_5m)

        # T12: Scanner 15m independence — Tier 2 1m confirmation does not set scanner_bootstrapped.
        assert c.scanner_bootstrapped is False
        await svc.stop()
    finally:
        await client.aclose()
        sqlite.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("close_path", ["watchdog", "tick_rollover"])
@pytest.mark.parametrize("late_tick_grace_sec", [2, 0])
@pytest.mark.parametrize("return_missing_on_requery", [False, True])
async def test_t14_disputed_parquet_and_live_close_paths(
    tmp_path: Path,
    close_path: str,
    late_tick_grace_sec: int,
    return_missing_on_requery: bool,
) -> None:
    """Contract: A disputed local-only Parquet bar (close=999.0, vol=777) at a Tier 2 1m
    minute stays intact on disk, is excluded from forming 5m OHLCV/volume, and Tier 2 is
    NEVER passed to BarAggregator.excused_1m_gap_spans. On ordinary close (both watchdog
    flush_closed_bars AND tick process_tick, under grace=2 AND grace=0), 0 closed 5m events
    and 0 live alerts fire; post-discard left-padded recovery persists PROVIDER_GAP if still
    absent or heals COMPLETE if the late bar returns; next clean 5m closes normally.

    Defect caught: Fabricated COMPLETE bars or false live alerts on unresolved Tier 2
    buckets, or destructive removal of disputed local Parquet bytes.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    omitted_0610 = t0 + 10 * 60
    closed_5m_published: list[int] = []
    live_5m_alerts: list[int] = []

    async def _fake_alert_sink(event: Any, *_args: Any, **_kwargs: Any) -> None:
        if (
            getattr(event, "timeframe", None) == "5m"
            and getattr(event.bar, "is_closed", False)
            and not getattr(event, "is_recovered_historical", False)
        ):
            live_5m_alerts.append(event.bar.time)

    svc, sqlite, parquet, rest, broadcaster, wall, mono, client = await _build_env(
        tmp_path,
        t0=t0,
        wall_init=t0 + 13 * 60 + 5,
        late_tick_grace_sec=late_tick_grace_sec,
        on_bar_signal=_fake_alert_sink,
        wm_1m=t0 + 9 * 60,
        wm_5m=t0 + 5 * 60,
    )
    orig_pub = broadcaster.publish_bar

    def _spy_pub(event: Any) -> None:
        if getattr(event, "timeframe", None) == "5m" and getattr(event.bar, "is_closed", False):
            closed_5m_published.append(event.bar.time)
        orig_pub(event)

    cast(Any, broadcaster).publish_bar = _spy_pub

    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")
    key_5m = StorageDatasetKey("topstepx", False, CID_BP6, "5m")
    seed_1m = [_make_bar(t0 + m * 60) for m in range(10)]
    disputed_0610 = _make_bar(omitted_0610, px=999.0, vol=777.0)
    await parquet.upsert_bars(key_1m, [*seed_1m, disputed_0610])
    rest.omit_ts = {omitted_0610}

    excused_seen: list[tuple[tuple[int, int], ...]] = []
    orig_reconcile = svc._aggregator.reconcile_from_1m_bars

    def _spy_reconcile(*args: Any, **kwargs: Any) -> Any:
        excused_seen.append(tuple(kwargs.get("excused_1m_gap_spans", ())))
        return orig_reconcile(*args, **kwargs)

    cast(Any, svc._aggregator).reconcile_from_1m_bars = _spy_reconcile

    try:
        c = svc._contracts[CID_BP6]
        svc._launch_contract_recovery(c, reason="t14_p1")
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "DEGRADED"

        mono[0] = 115.0
        await svc.run_watchdog_tick()
        await _wait_contract_recovery(svc, CID_BP6)
        assert c.state == "LIVE"
        assert c.write_owner_mode == "LIVE"

        # Tier 2 span MUST NEVER be passed to BarAggregator.excused_1m_gap_spans
        assert all(
            (omitted_0610, omitted_0610 + 60) not in spans
            and not any(s <= omitted_0610 and omitted_0610 + 60 <= e for s, e in spans)
            for spans in excused_seen
        )

        # Disputed Parquet bytes remain intact on disk
        disk_p2 = await parquet.read_bars(
            key_1m, start_ts=omitted_0610, end_ts=omitted_0610, include_provisional=False
        )
        assert len(disk_p2) == 1 and disk_p2[0].close == 999.0 and disk_p2[0].volume == 777.0

        # Forming 5m [06:10, 06:15) excludes disputed OHLCV/volume (only 06:11 & 06:12 -> vol 20.0)
        open_5m = svc._aggregator.get_open_bar(CID_BP6, False, "5m")
        assert open_5m is not None
        assert open_5m.time == omitted_0610
        assert open_5m.high < 10.0
        assert open_5m.volume == 20.0

        # Advance to close of 5m [06:10, 06:15) via watchdog OR tick rollover
        closed_before = list(closed_5m_published)
        alerts_before = list(live_5m_alerts)
        wall[0] = t0 + 15 * 60 + late_tick_grace_sec
        mono[0] = 120.0
        if close_path == "watchdog":
            await svc.run_watchdog_tick()
        else:
            tick = SignalRTickEvent(
                contract_id=CID_BP6,
                live_mode=False,
                timestamp_utc_sec=float(t0 + 15 * 60 + late_tick_grace_sec),
                price=1.260,
                volume=1.0,
                source_target="GatewayTrade",
                received_monotonic=mono[0],
            )
            svc._ingest_live_tick_sync(tick)
        assert len(closed_5m_published) == len(closed_before)
        assert len(live_5m_alerts) == len(alerts_before)
        await _wait_contract_recovery(svc, CID_BP6)

        # Post-discard requery with left-witness padding (includes 06:09)
        wall[0] = t0 + 16 * 60 + 5
        mono[0] = 136.0
        if return_missing_on_requery:
            rest.omit_ts.clear()
            rest.custom_bars[omitted_0610] = {
                "t": datetime.fromtimestamp(omitted_0610, tz=UTC)
                .isoformat()
                .replace("+00:00", "Z"),
                "o": 1.255,
                "h": 1.256,
                "l": 1.254,
                "c": 1.255,
                "v": 15,
            }
        req_idx = len(rest.requests)
        c.unhealed_gap_buckets.setdefault("5m", set()).add(omitted_0610)
        c.unhealed_gap_starts["5m"] = omitted_0610
        svc._launch_contract_recovery(c, reason="t14_post_discard")
        await _wait_contract_recovery(svc, CID_BP6)
        req_1m_starts = [r[1] for r in rest.requests[req_idx:] if r[0] == "1m"]
        assert req_1m_starts and min(req_1m_starts) <= t0 + 9 * 60

        cov_5m_post = await sqlite.get_coverage_intervals(key_5m)
        if return_missing_on_requery:
            assert any(
                iv.start_ts <= omitted_0610
                and iv.end_ts >= omitted_0610 + 300
                and iv.status == "COMPLETE"
                for iv in cov_5m_post
            )
        else:
            assert any(
                iv.start_ts == omitted_0610
                and iv.end_ts == omitted_0610 + 300
                and iv.status == "PROVIDER_GAP"
                for iv in cov_5m_post
            )

        # Next clean 5m bucket [06:15, 06:20) closes COMPLETE normally
        wall[0] = t0 + 21 * 60 + 5
        mono[0] = 155.0
        svc._launch_contract_recovery(c, reason="t14_next_clean_5m")
        await _wait_contract_recovery(svc, CID_BP6)
        cov_5m_final = await sqlite.get_coverage_intervals(key_5m)
        assert any(
            iv.start_ts <= t0 + 15 * 60
            and iv.end_ts >= t0 + 20 * 60
            and iv.status == "COMPLETE"
            for iv in cov_5m_final
        )
        await svc.stop()
    finally:
        await client.aclose()
        sqlite.close()
