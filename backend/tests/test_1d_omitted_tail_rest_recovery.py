"""Regression tests for TP-20261224-01: 1d omitted_tail dirty-startup REST barrier recovery."""

from __future__ import annotations

import asyncio
import contextlib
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
from app.engine.session_calendar import (
    bucket_bounds,
    latest_closed_bucket_end_utc,
    pad_open_1d_rest_end_ts,
)
from app.services.live_feed_service import (
    _INTRADAY_15M_DERIVED_HTFS,
    LiveFeedService,
)
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import UpstreamHTTPError

_NY_TZ = ZoneInfo("America/New_York")
CID_MYM = "CON.F.US.MYM.Z26"
_ROOT_MYM = "MYM"
_RECOVERY_TFS_WITH_1D = ("1m", "5m", "15m", "45m", "1h", "135m", "4h", "405m", "1d")


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=_NY_TZ).timestamp())


def _wire_bar(
    ts: int,
    *,
    o: float = 0.6500,
    h: float = 0.6560,
    low: float = 0.6480,
    c: float = 0.6542,
    v: float = 1234.0,
) -> dict[str, Any]:
    return {
        "t": datetime.fromtimestamp(ts, tz=UTC).isoformat().replace("+00:00", "Z"),
        "o": o,
        "h": h,
        "l": low,
        "c": c,
        "v": v,
    }


def _midnight_utc_for_globex_day(day_open_utc: int, day_end_utc: int) -> int:
    """Return the UTC midnight timestamp (00:00Z) strictly inside [day_open_utc, day_end_utc)."""
    mid = day_open_utc + (86400 - (day_open_utc % 86400)) % 86400
    assert day_open_utc < mid < day_end_utc
    return mid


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
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-1d-rest-test"})
    )


class _Configurable1dRestStub:
    """REST stub recording all calls and serving deterministic 1m and 1d responses."""

    def __init__(
        self,
        *,
        omit_1m_minutes: set[int] | None = None,
        bars_1d_by_day_open: dict[int, list[dict[str, Any]]] | None = None,
        truncated_1d: bool = False,
        provider_gap_1d: bool = False,
        error_1d: BaseException | None = None,
        on_1d_call: Any = None,
    ) -> None:
        self.calls: list[tuple[str, str, int, int]] = []
        self.omit_1m_minutes = set(omit_1m_minutes or ())
        self.bars_1d_by_day_open = dict(bars_1d_by_day_open or {})
        self.truncated_1d = truncated_1d
        self.provider_gap_1d = provider_gap_1d
        self.error_1d = error_1d
        self.on_1d_call = on_1d_call

    @property
    def calls_1d(self) -> list[tuple[str, str, int, int]]:
        return [c for c in self.calls if c[1] == "1d"]

    def redaction_scope(self) -> Any:
        return contextlib.nullcontext()

    async def retrieve_bars_paginated(self, **kw: Any) -> Any:
        cid = str(kw.get("contract_id", ""))
        tf = str(kw.get("timeframe", ""))
        s_ts = int(kw.get("start_ts", 0))
        e_ts = int(kw.get("end_ts", 0))
        self.calls.append((cid, tf, s_ts, e_ts))
        if tf == "1d":
            if self.on_1d_call is not None:
                res = self.on_1d_call(cid, s_ts, e_ts)
                if asyncio.iscoroutine(res):
                    await res
            if self.error_1d is not None:
                raise self.error_1d
            matched: list[dict[str, Any]] = []
            for day_open, raw_list in self.bars_1d_by_day_open.items():
                if s_ts <= day_open < e_ts:
                    matched.extend(raw_list)
            return type(
                "R",
                (),
                {
                    "raw_bars": matched,
                    "truncated": self.truncated_1d,
                    "provider_gap": self.provider_gap_1d,
                },
            )()
        if tf != "1m":
            return type("R", (), {"raw_bars": [], "truncated": False, "provider_gap": False})()
        bars = [
            _wire_bar(ts, o=0.6500, h=0.6510, low=0.6495, c=0.6504, v=2.0)
            for ts in range(s_ts - (s_ts % 60), e_ts, 60)
            if ts not in self.omit_1m_minutes
        ]
        return type("R", (), {"raw_bars": bars, "truncated": False, "provider_gap": False})()


def _make_15m_bars(start_ts: int, end_ts: int) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    ts = start_ts
    while ts < end_ts:
        bars.append(OHLCVBar(ts, 0.6500, 0.6510, 0.6495, 0.6504, 10.0, is_closed=True))
        ts += 900
    return bars


async def _seed_intraday_baseline(
    *,
    sqlite: SqliteStore,
    parquet: ParquetStore,
    cid: str,
    start_ts: int,
    end_ts: int,
    gap_start: int,
    gap_end: int,
    now_utc: int,
    include_1d_complete: bool = False,
) -> None:
    """Seed 1m (with ancient PROVIDER_GAP), 15m COMPLETE, and clean intraday HTFs."""
    key_1m = StorageDatasetKey("topstepx", False, cid, "1m")
    key_15m = StorageDatasetKey("topstepx", False, cid, "15m")

    bars_1m = [
        OHLCVBar(ts, 0.6500, 0.6510, 0.6495, 0.6504, 2.0, is_closed=True)
        for ts in range(start_ts, end_ts, 60)
        if not (gap_start <= ts < gap_end)
    ]
    await parquet.upsert_bars(key_1m, bars_1m, root_symbol=_ROOT_MYM, now_utc=now_utc)
    await sqlite.record_coverage(key_1m, start_ts, gap_start, status="COMPLETE")
    await sqlite.record_coverage(
        key_1m, gap_start, gap_end, status="PROVIDER_GAP", provider_gap=True, truncated=False
    )
    await sqlite.record_coverage(key_1m, gap_end, end_ts, status="COMPLETE")
    await sqlite.upsert_watermark(key_1m, end_ts - 60)

    bars_15m = _make_15m_bars(start_ts, end_ts)
    await parquet.upsert_bars(key_15m, bars_15m, root_symbol=_ROOT_MYM, now_utc=now_utc)
    await sqlite.record_coverage(key_15m, start_ts, end_ts, status="COMPLETE")
    await sqlite.upsert_watermark(key_15m, end_ts - 900)

    for clean_tf in ("5m", "45m", "1h", "135m", "4h", "405m"):
        k_clean = StorageDatasetKey("topstepx", False, cid, clean_tf)
        horizon = latest_closed_bucket_end_utc(now_utc, clean_tf, root_symbol=_ROOT_MYM)
        if horizon > start_ts:
            await sqlite.record_coverage(k_clean, start_ts, horizon, status="COMPLETE")

    if include_1d_complete:
        key_1d = StorageDatasetKey("topstepx", False, cid, "1d")
        day_s, day_e = bucket_bounds(start_ts, "1d", root_symbol=_ROOT_MYM)
        bar_1d = OHLCVBar(day_s, 0.6500, 0.6560, 0.6480, 0.6542, 1234.0, is_closed=True)
        await parquet.upsert_bars(key_1d, [bar_1d], root_symbol=_ROOT_MYM, now_utc=now_utc)
        await sqlite.record_coverage(key_1d, day_s, day_e, status="COMPLETE")
        await sqlite.upsert_watermark(key_1d, day_s)


async def _make_service(
    tmp_path: Path,
    client: httpx.AsyncClient,
    *,
    contracts: list[str],
    now_utc: int,
    recovery_tfs: tuple[str, ...] = _RECOVERY_TFS_WITH_1D,
    scanner_enabled: bool = False,
    rest: _Configurable1dRestStub | None = None,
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
    await auth.login("alice", "key-1d-rest-suite")
    hub = _ConnectedStubHub(contracts)
    svc = LiveFeedService(
        settings,
        auth,
        rest or _Configurable1dRestStub(),
        eff_parquet,
        eff_sqlite,
        aggregator=BarAggregator(timeframes=recovery_tfs),
        signalr_hub=cast(Any, hub),
        coordinator=eff_coord,
        recovery_timeframes=recovery_tfs,
        scanner_symbols=(_ROOT_MYM,),
        scanner_enabled=scanner_enabled,
        on_bar_signal=on_bar_signal,
        clock=lambda: now_utc,
    )
    await svc.set_active_contracts(contracts, live_mode=False)
    return svc, eff_sqlite, eff_parquet, eff_coord


async def _run_recovery_mode(svc: LiveFeedService, cid: str, mode: str, now_utc: int) -> None:
    if mode == "scoped":
        await svc.trigger_contract_recovery(cid, now_utc=now_utc)
    else:
        await svc._run_recovery(now_utc=now_utc)


@pytest.mark.asyncio
@pytest.mark.parametrize("scanner_enabled", [True, False])
@pytest.mark.parametrize("mode", ["scoped", "global"])
async def test_1d_omitted_tail_with_1m_pgap_and_complete_15m_heals_via_rest(
    tmp_path: Path,
    scanner_enabled: bool,
    mode: str,
) -> None:
    """Contract: A closed 1d omitted_tail fence with empty 1d coverage, ancient 1m PROVIDER_GAP,
    and COMPLETE 15m heals via authoritative 1d REST (+4h UTC-midnight padding), persists the
    normalized Globex-open 1d bar and COMPLETE coverage, retires the 1d fence via receipt,
    advances the 1d watermark, emits zero live alerts, and releases the contract to LIVE.

    Defect caught: _recover_higher_timeframes_from_1m skips 1d when 15m is COMPLETE and
    _heal_fenced_15m_aligned_htfs_for_contract excludes 1d, leaving contracts with 1d
    omitted_tail fences permanently deadlocked in DEGRADED.
    """
    day_s = _et_ts(2026, 11, 9, 18, 0, 0)  # 2026-11-09T23:00Z
    day_e = _et_ts(2026, 11, 10, 17, 0, 0)  # 2026-11-10T22:00Z
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)  # 2026-11-11T02:05Z (allows full +4h padding)
    gap_s = day_s + 10 * 60
    gap_e = day_s + 13 * 60
    mid_utc = _midnight_utc_for_globex_day(day_s, day_e)

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    try:
        # Seed 1m/15m through 2026-11-10 21:00 ET (covering the closed 1d session and evening).
        await _seed_intraday_baseline(
            sqlite=sqlite,
            parquet=parquet,
            cid=CID_MYM,
            start_ts=day_s,
            end_ts=_et_ts(2026, 11, 10, 21, 0, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        await sqlite.add_startup_pending_fences(
            key_1d, [(day_s, day_e, "omitted_tail")]
        )

        rest = _Configurable1dRestStub(
            omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
            bars_1d_by_day_open={day_s: [_wire_bar(mid_utc, o=0.651, h=0.658, low=0.649, c=0.655)]},
        )
        live_signals: list[tuple[Any, str | None]] = []

        async def _on_signal(evt: Any, tag: str | None) -> None:
            live_signals.append((evt, tag))

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, parquet, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                scanner_enabled=scanner_enabled,
                rest=rest,
                on_bar_signal=_on_signal,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            await svc.run_startup_integrity_barrier(now_utc=t_now)
            await _run_recovery_mode(svc, CID_MYM, mode, t_now)

            fences_after = await sqlite.get_startup_pending_fences(key=key_1d)
            cov_1d_after = await sqlite.get_coverage_intervals(key_1d)
            bars_1d_after = await parquet.read_bars(
                key_1d, start_ts=day_s, end_ts=day_e, include_provisional=False
            )
            wm_1d_after = await sqlite.get_watermark(key_1d)
            c_state = svc._contracts[CID_MYM]

            expected_fetch_end = pad_open_1d_rest_end_ts(
                "1d", day_s, day_e, t_now, root_symbol=_ROOT_MYM
            )
            assert expected_fetch_end == day_e + 4 * 3600
            assert not fences_after, f"1d omitted_tail fence remained: {fences_after}"
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= day_s and iv.end_ts >= day_e
                for iv in cov_1d_after
            ), f"1d COMPLETE coverage missing: {cov_1d_after}"
            assert len(bars_1d_after) == 1
            assert bars_1d_after[0].time == day_s
            assert bars_1d_after[0].open == pytest.approx(0.651)
            assert bars_1d_after[0].high == pytest.approx(0.658)
            assert bars_1d_after[0].low == pytest.approx(0.649)
            assert bars_1d_after[0].close == pytest.approx(0.655)
            assert wm_1d_after is not None and wm_1d_after.last_closed_bar_time == day_s
            assert c_state.watermarks.get("1d") == day_s
            assert c_state.state == "LIVE", f"Contract stayed {c_state.state}"
            assert rest.calls_1d == [(CID_MYM, "1d", day_s, expected_fetch_end)]
            assert not any(tag in (None, "LIVE") for _, tag in live_signals)
    finally:
        sqlite.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["truncated", "provider_gap", "missing_bar", "validation_issue"],
)
async def test_1d_rest_barrier_fail_closed_on_truncated_or_missing_bar(
    tmp_path: Path,
    case: str,
) -> None:
    """Contract: Degraded 1d REST responses (truncated, provider_gap, missing bar, validation
    issue) fail closed: preserve 1d fences, write zero Parquet bars and zero COMPLETE/PROVIDER_GAP
    coverage, place the bucket on cooldown, and keep the contract DEGRADED.

    Defect caught: Fabricating PROVIDER_GAP or retiring fences on unproven 1d REST responses.
    """
    day_s = _et_ts(2026, 11, 9, 18, 0, 0)
    day_e = _et_ts(2026, 11, 10, 17, 0, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)
    gap_s = day_s + 10 * 60
    gap_e = day_s + 13 * 60
    mid_utc = _midnight_utc_for_globex_day(day_s, day_e)

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    bars_1d: dict[int, list[dict[str, Any]]] = {}
    if case in ("truncated", "provider_gap"):
        bars_1d[day_s] = [_wire_bar(mid_utc)]
    elif case == "validation_issue":
        # Invalid OHLC: high < low triggers strict validation issue.
        bars_1d[day_s] = [_wire_bar(mid_utc, o=0.650, h=0.640, low=0.660, c=0.650)]

    rest = _Configurable1dRestStub(
        omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
        bars_1d_by_day_open=bars_1d,
        truncated_1d=(case == "truncated"),
        provider_gap_1d=(case == "provider_gap"),
    )

    try:
        await _seed_intraday_baseline(
            sqlite=sqlite,
            parquet=parquet,
            cid=CID_MYM,
            start_ts=day_s,
            end_ts=_et_ts(2026, 11, 10, 21, 0, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        await sqlite.add_startup_pending_fences(key_1d, [(day_s, day_e, "omitted_tail")])

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, parquet, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            await svc.run_startup_integrity_barrier(now_utc=t_now)
            await _run_recovery_mode(svc, CID_MYM, "scoped", t_now)

            fences_after = await sqlite.get_startup_pending_fences(key=key_1d)
            cov_1d_after = await sqlite.get_coverage_intervals(key_1d)
            bars_1d_after = await parquet.read_bars(
                key_1d, start_ts=day_s, end_ts=day_e, include_provisional=False
            )
            c_state = svc._contracts[CID_MYM]

            assert len(rest.calls_1d) == 1
            assert fences_after
            assert not any(iv.status in ("COMPLETE", "PROVIDER_GAP") for iv in cov_1d_after)
            assert not bars_1d_after
            assert ("1d", day_s, day_e) in c_state.derived_15m_barrier_cooldowns
            assert c_state.state == "DEGRADED"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_1d_rest_barrier_propagates_http_429_to_circuit_breaker(tmp_path: Path) -> None:
    """Contract: HTTP 429 from 1d REST propagates cleanly out of
    _heal_fenced_1d_via_rest_for_contract and trips _rate_limit_cooldown_until_mono inside
    recovery without spinning.

    Defect caught: Swallowing UpstreamHTTPError(429) bypasses rate-limit circuit breaking.
    """
    day_s = _et_ts(2026, 11, 9, 18, 0, 0)
    day_e = _et_ts(2026, 11, 10, 17, 0, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)
    gap_s = day_s + 10 * 60
    gap_e = day_s + 13 * 60

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    rest = _Configurable1dRestStub(
        omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
        error_1d=UpstreamHTTPError("rate limited", 429),
    )

    try:
        await _seed_intraday_baseline(
            sqlite=sqlite,
            parquet=parquet,
            cid=CID_MYM,
            start_ts=day_s,
            end_ts=_et_ts(2026, 11, 10, 21, 0, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        await sqlite.add_startup_pending_fences(key_1d, [(day_s, day_e, "omitted_tail")])

        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, parquet, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            c_state = svc._contracts[CID_MYM]
            await svc.run_startup_integrity_barrier(now_utc=t_now)

            # Direct helper call propagates UpstreamHTTPError(429).
            with pytest.raises(UpstreamHTTPError) as exc_info:
                await svc._heal_fenced_1d_via_rest_for_contract(
                    c_state,
                    eff_now=t_now,
                    expected_gen=svc._generation,
                    expected_contract_gen=c_state.generation,
                )
            assert exc_info.value.status_code == 429

            # Global recovery catches 429, activates cooldown, and leaves contract DEGRADED.
            await svc._run_recovery(now_utc=t_now)
            assert svc._is_rate_limit_cooldown_active()
            assert svc._contracts[CID_MYM].state == "DEGRADED"
            assert await sqlite.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_1d_direct_journal_intent_and_r7_g2_hard_defer(tmp_path: Path) -> None:
    """Contract: Eligible overlapping 1d direct close_intent journal entries (<= 2 closed days)
    group as one connected component, heal via REST, retire journal before fence, and transition
    to LIVE. Oversized (> 2 closed days) or horizon-crossing components are hard-deferred with
    0 1d REST calls, 0 writes, and mirrored SQLite fences preserved intact (R7-G2).

    Defect caught: Overlapping 1d close_intent deadlock or R7-G2 bypass via fence-only worklist.
    """
    # Mon->Tue, Tue->Wed, Wed->Thu closed Globex days (no weekend break in between).
    d0_s, d0_e = _et_ts(2026, 11, 8, 18, 0), _et_ts(2026, 11, 9, 17, 0)
    d1_s, d1_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
    d2_s, d2_e = _et_ts(2026, 11, 10, 18, 0), _et_ts(2026, 11, 11, 17, 0)
    t_now = _et_ts(2026, 11, 11, 21, 5)
    gap_s, gap_e = d0_s + 10 * 60, d0_s + 13 * 60

    # --- Part A: Eligible 2-day overlapping component ---
    dir_a = tmp_path / "eligible"
    dir_a.mkdir()
    coord_a = _StoragePublicationCoordinator()
    sqlite_a = SqliteStore(dir_a / "meta.db", coordinator=coord_a)
    sqlite_a.initialize()
    parquet_a = ParquetStore(dir_a / "data", sqlite_store=sqlite_a, coordinator=coord_a)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    try:
        await _seed_intraday_baseline(
            sqlite=sqlite_a,
            parquet=parquet_a,
            cid=CID_MYM,
            start_ts=d0_s,
            end_ts=_et_ts(2026, 11, 11, 21, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        rest_a = _Configurable1dRestStub(
            omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
            bars_1d_by_day_open={
                d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e), o=0.650, c=0.652)],
                d1_s: [_wire_bar(_midnight_utc_for_globex_day(d1_s, d1_e), o=0.652, c=0.655)],
            },
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_a, sqlite_a, parquet_a, _ = await _make_service(
                dir_a,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_a,
                coord=coord_a,
                sqlite=sqlite_a,
                parquet=parquet_a,
            )
            g_gen = svc_a._generation
            c_gen = svc_a._contracts[CID_MYM].generation
            # Skip run_startup_integrity_barrier (which adds an unknown_floor sentinel on empty
            # 1d coverage) so this test asserts unconditional LIVE release after direct intent
            # retirement.
            await sqlite_a.add_startup_pending_fences(
                key_1d, [(d0_s, d1_e, "journal_close_intent")]
            )
            await svc_a._journal_merge_batch_entries(
                [
                    (key_1d, d0_s, d0_e + 60, _ROOT_MYM, g_gen, c_gen),
                    (key_1d, d0_s, d1_e, _ROOT_MYM, g_gen + 1, c_gen),
                ],
                kind="close_intent",
            )
            svc_a._dirty_startup_active = True
            await _run_recovery_mode(svc_a, CID_MYM, "scoped", t_now)

            assert not svc_a._journal_entries_for_stream(key_1d)
            assert not await sqlite_a.get_startup_pending_fences(key=key_1d)
            cov_a = await sqlite_a.get_coverage_intervals(key_1d)
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= d0_s and iv.end_ts >= d0_e
                for iv in cov_a
            )
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= d1_s and iv.end_ts >= d1_e
                for iv in cov_a
            )
            bars_a = await parquet_a.read_bars(
                key_1d, start_ts=d0_s, end_ts=d1_e, include_provisional=False
            )
            assert [b.time for b in bars_a] == [d0_s, d1_s]
            assert len(rest_a.calls_1d) == 2
            assert svc_a._contracts[CID_MYM].state == "LIVE"
    finally:
        sqlite_a.close()

    # --- Part B: Oversized 3-day overlapping component (hard-defer, R7-G2) ---
    dir_b = tmp_path / "oversized"
    dir_b.mkdir()
    coord_b = _StoragePublicationCoordinator()
    sqlite_b = SqliteStore(dir_b / "meta.db", coordinator=coord_b)
    sqlite_b.initialize()
    parquet_b = ParquetStore(dir_b / "data", sqlite_store=sqlite_b, coordinator=coord_b)

    try:
        await _seed_intraday_baseline(
            sqlite=sqlite_b,
            parquet=parquet_b,
            cid=CID_MYM,
            start_ts=d0_s,
            end_ts=_et_ts(2026, 11, 11, 21, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        # Mirrored SQLite fence overlapping the oversized component MUST be excluded!
        await sqlite_b.add_startup_pending_fences(key_1d, [(d0_s, d2_e, "omitted_tail")])
        rest_b = _Configurable1dRestStub(
            omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
            bars_1d_by_day_open={
                d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))],
                d1_s: [_wire_bar(_midnight_utc_for_globex_day(d1_s, d1_e))],
                d2_s: [_wire_bar(_midnight_utc_for_globex_day(d2_s, d2_e))],
            },
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_b, sqlite_b, parquet_b, _ = await _make_service(
                dir_b,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_b,
                coord=coord_b,
                sqlite=sqlite_b,
                parquet=parquet_b,
            )
            g_gen = svc_b._generation
            c_gen = svc_b._contracts[CID_MYM].generation
            await svc_b._journal_merge_batch_entries(
                [
                    (key_1d, d0_s, d1_e, _ROOT_MYM, g_gen, c_gen),
                    (key_1d, d1_s, d2_e, _ROOT_MYM, g_gen + 1, c_gen),
                ],
                kind="close_intent",
            )
            await svc_b.run_startup_integrity_barrier(now_utc=t_now)
            res_b = await svc_b._heal_fenced_1d_via_rest_for_contract(
                svc_b._contracts[CID_MYM],
                eff_now=t_now,
                expected_gen=svc_b._generation,
                expected_contract_gen=svc_b._contracts[CID_MYM].generation,
            )
            assert res_b.has_remaining_barriers is True
            assert res_b.healed_buckets == 0
            assert res_b.deferred_intents == 2
            assert not rest_b.calls_1d
            assert len(svc_b._journal_entries_for_stream(key_1d)) == 2
            assert await sqlite_b.get_startup_pending_fences(key=key_1d)
            assert not await parquet_b.read_bars(
                key_1d, start_ts=d0_s, end_ts=d2_e, include_provisional=False
            )
    finally:
        sqlite_b.close()

    # --- Part C: Horizon-crossing 1d direct intent (hard-defer) ---
    dir_c = tmp_path / "horizon"
    dir_c.mkdir()
    coord_c = _StoragePublicationCoordinator()
    sqlite_c = SqliteStore(dir_c / "meta.db", coordinator=coord_c)
    sqlite_c.initialize()
    parquet_c = ParquetStore(dir_c / "data", sqlite_store=sqlite_c, coordinator=coord_c)
    open_day_e = _et_ts(2026, 11, 12, 17, 0)

    try:
        await sqlite_c.add_startup_pending_fences(key_1d, [(d2_s, open_day_e, "omitted_tail")])
        rest_c = _Configurable1dRestStub(
            bars_1d_by_day_open={d2_s: [_wire_bar(_midnight_utc_for_globex_day(d2_s, d2_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_c, sqlite_c, parquet_c, _ = await _make_service(
                dir_c,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_c,
                coord=coord_c,
                sqlite=sqlite_c,
                parquet=parquet_c,
            )
            g_gen = svc_c._generation
            c_gen = svc_c._contracts[CID_MYM].generation
            await svc_c._journal_merge_batch_entries(
                [(key_1d, d2_s, open_day_e, _ROOT_MYM, g_gen, c_gen)],
                kind="close_intent",
            )
            res_c = await svc_c._heal_fenced_1d_via_rest_for_contract(
                svc_c._contracts[CID_MYM],
                eff_now=t_now,
                expected_gen=svc_c._generation,
                expected_contract_gen=svc_c._contracts[CID_MYM].generation,
            )
            assert res_c.has_remaining_barriers is True
            assert res_c.healed_buckets == 0
            assert res_c.deferred_intents == 1
            assert not rest_c.calls_1d
            assert len(svc_c._journal_entries_for_stream(key_1d)) == 1
            assert await sqlite_c.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_c.close()


@pytest.mark.asyncio
async def test_1d_barrier_recovery_zero_overhead_when_no_fences(tmp_path: Path) -> None:
    """Contract: Healthy contracts with zero 1d fences/intents incur zero 1d REST calls and zero
    writes; disabling 1d returns immediately; unreadable journal fails closed with 0 REST calls.

    Defect caught: Unnecessary 1d REST polling on healthy contracts or bypassing unreadable journal.
    """
    day_s = _et_ts(2026, 11, 9, 18, 0, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)
    gap_s, gap_e = day_s + 10 * 60, day_s + 13 * 60

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)

    try:
        await _seed_intraday_baseline(
            sqlite=sqlite,
            parquet=parquet,
            cid=CID_MYM,
            start_ts=day_s,
            end_ts=_et_ts(2026, 11, 10, 21, 0, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
            include_1d_complete=True,
        )
        rest = _Configurable1dRestStub(omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, _, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            c_state = svc._contracts[CID_MYM]

            res = await svc._heal_fenced_1d_via_rest_for_contract(
                c_state,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert res.has_remaining_barriers is False
            assert res.healed_buckets == 0
            assert not rest.calls_1d

            # Full recovery also issues 0 1d REST calls on healthy contract.
            await _run_recovery_mode(svc, CID_MYM, "scoped", t_now)
            assert not rest.calls_1d
            assert c_state.state == "LIVE"

            # Unreadable journal fast-path fails closed with 0 REST calls.
            svc._journal_unreadable = True
            res_uj = await svc._heal_fenced_1d_via_rest_for_contract(
                c_state,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert res_uj.has_remaining_barriers is True
            assert res_uj.healed_buckets == 0
            assert not rest.calls_1d
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_1d_barrier_recovery_preserves_existing_corrupted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Existing CORRUPTED coverage on 1d is never overwritten by omitted_tail REST
    recovery; concurrent Parquet writes or task cancellation during paired repair abort SQLite
    commit, leave active repair refcounts at 0 (zero leak), and keep 1d fences intact.

    Defect caught: Bypassing CORRUPTED defects or leaking active repair refcounts on abort/cancel.
    """
    day_s = _et_ts(2026, 11, 9, 18, 0, 0)
    day_e = _et_ts(2026, 11, 10, 17, 0, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)
    mid_utc = _midnight_utc_for_globex_day(day_s, day_e)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    # --- Part A: Existing CORRUPTED row is preserved untouched ---
    dir_a = tmp_path / "corrupted"
    dir_a.mkdir()
    coord_a = _StoragePublicationCoordinator()
    sqlite_a = SqliteStore(dir_a / "meta.db", coordinator=coord_a)
    sqlite_a.initialize()
    parquet_a = ParquetStore(dir_a / "data", sqlite_store=sqlite_a, coordinator=coord_a)

    try:
        await sqlite_a.record_coverage(
            key_1d,
            day_s,
            day_e,
            status="CORRUPTED",
            repair_reason="manual_quarantine",
        )
        await sqlite_a.add_startup_pending_fences(key_1d, [(day_s, day_e, "omitted_tail")])
        rest_a = _Configurable1dRestStub(bars_1d_by_day_open={day_s: [_wire_bar(mid_utc)]})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_a, sqlite_a, parquet_a, _ = await _make_service(
                dir_a,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_a,
                coord=coord_a,
                sqlite=sqlite_a,
                parquet=parquet_a,
            )
            c_state_a = svc_a._contracts[CID_MYM]
            res_a = await svc_a._heal_fenced_1d_via_rest_for_contract(
                c_state_a,
                eff_now=t_now,
                expected_gen=svc_a._generation,
                expected_contract_gen=c_state_a.generation,
            )
            assert res_a.has_remaining_barriers is True
            assert res_a.healed_buckets == 0
            cov_a = await sqlite_a.get_coverage_intervals(key_1d)
            assert len(cov_a) == 1 and cov_a[0].status == "CORRUPTED"
            assert cov_a[0].repair_reason == "manual_quarantine"
            assert await sqlite_a.get_startup_pending_fences(key=key_1d)
            assert sqlite_a._active_repair_keys.get(key_1d, 0) == 0
    finally:
        sqlite_a.close()

    # --- Part B: Concurrent gen bump / stamp drift aborts cleanly with zero refcount leak ---
    dir_b = tmp_path / "gen_abort"
    dir_b.mkdir()
    coord_b = _StoragePublicationCoordinator()
    sqlite_b = SqliteStore(dir_b / "meta.db", coordinator=coord_b)
    sqlite_b.initialize()
    parquet_b = ParquetStore(dir_b / "data", sqlite_store=sqlite_b, coordinator=coord_b)

    try:
        await sqlite_b.add_startup_pending_fences(key_1d, [(day_s, day_e, "omitted_tail")])
        svc_holder: list[LiveFeedService] = []

        async def _bump_gen(_cid: str, _s: int, _e: int) -> None:
            # Simulate concurrent generation takeover while REST is in flight.
            svc_holder[0]._generation += 1

        rest_b = _Configurable1dRestStub(
            bars_1d_by_day_open={day_s: [_wire_bar(mid_utc)]},
            on_1d_call=_bump_gen,
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_b, sqlite_b, parquet_b, _ = await _make_service(
                dir_b,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_b,
                coord=coord_b,
                sqlite=sqlite_b,
                parquet=parquet_b,
            )
            svc_holder.append(svc_b)
            c_state_b = svc_b._contracts[CID_MYM]
            stale_gen = svc_b._generation
            from app.services.live_feed_service import _StaleGenerationAbort

            with pytest.raises(_StaleGenerationAbort):
                await svc_b._heal_fenced_1d_via_rest_for_contract(
                    c_state_b,
                    eff_now=t_now,
                    expected_gen=stale_gen,
                    expected_contract_gen=c_state_b.generation,
                )
            assert await sqlite_b.get_startup_pending_fences(key=key_1d)
            assert sqlite_b._active_repair_keys.get(key_1d, 0) == 0

            # Also verify target Parquet stamp drift during paired repair aborts SQLite commit
            # inside _composed_commit_guard_cm_factory (single coord._lock) with zero leak.
            svc_b._generation = stale_gen
            rest_b.on_1d_call = None
            orig_upsert_b = parquet_b.upsert_bars

            async def _drift_after_upsert(*args: Any, **kwargs: Any) -> Any:
                res = await orig_upsert_b(*args, **kwargs)
                coord_b.begin_write(key_1d, min_ts=day_s)
                coord_b.end_write(key_1d, committed=True, min_ts=day_s)
                return res

            monkeypatch.setattr(parquet_b, "upsert_bars", _drift_after_upsert)
            res_drift = await svc_b._heal_fenced_1d_via_rest_for_contract(
                c_state_b,
                eff_now=t_now,
                expected_gen=stale_gen,
                expected_contract_gen=c_state_b.generation,
            )
            assert res_drift.has_remaining_barriers is True
            assert res_drift.healed_buckets == 0
            assert await sqlite_b.get_startup_pending_fences(key=key_1d)
            assert sqlite_b._active_repair_keys.get(key_1d, 0) == 0
            monkeypatch.setattr(parquet_b, "upsert_bars", orig_upsert_b)
    finally:
        sqlite_b.close()

    # --- Part C: Cancellation during paired repair releases active repair refcount cleanly ---
    dir_c = tmp_path / "cancel_abort"
    dir_c.mkdir()
    coord_c = _StoragePublicationCoordinator()
    sqlite_c = SqliteStore(dir_c / "meta.db", coordinator=coord_c)
    sqlite_c.initialize()
    parquet_c = ParquetStore(dir_c / "data", sqlite_store=sqlite_c, coordinator=coord_c)

    try:
        await sqlite_c.add_startup_pending_fences(key_1d, [(day_s, day_e, "omitted_tail")])
        rest_c = _Configurable1dRestStub(bars_1d_by_day_open={day_s: [_wire_bar(mid_utc)]})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_c, sqlite_c, parquet_c, _ = await _make_service(
                dir_c,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_c,
                coord=coord_c,
                sqlite=sqlite_c,
                parquet=parquet_c,
            )
            entered_write = asyncio.Event()
            release_write = asyncio.Event()
            orig_upsert = parquet_c.upsert_bars

            async def _blocked_upsert(*args: Any, **kwargs: Any) -> Any:
                entered_write.set()
                await release_write.wait()
                return await orig_upsert(*args, **kwargs)

            monkeypatch.setattr(parquet_c, "upsert_bars", _blocked_upsert)
            c_state_c = svc_c._contracts[CID_MYM]
            task = asyncio.create_task(
                svc_c._heal_fenced_1d_via_rest_for_contract(
                    c_state_c,
                    eff_now=t_now,
                    expected_gen=svc_c._generation,
                    expected_contract_gen=c_state_c.generation,
                )
            )
            await entered_write.wait()
            task.cancel()
            await asyncio.sleep(0)
            release_write.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert sqlite_c._active_repair_keys.get(key_1d, 0) == 0
            assert await sqlite_c.get_startup_pending_fences(key=key_1d)
            cov_c = await sqlite_c.get_coverage_intervals(key_1d)
            assert not any(iv.status == "COMPLETE" for iv in cov_c)
            assert await sqlite_c.get_watermark(key_1d) is None
    finally:
        sqlite_c.close()


@pytest.mark.asyncio
async def test_1d_excluded_from_15m_resampling_and_pure_break_retired(tmp_path: Path) -> None:
    """Contract: 1d remains excluded from _INTRADAY_15M_DERIVED_HTFS, and a pure CME closed
    daily-break fence remainder on 1d retires cleanly with 0 1d REST calls.

    Defect caught: Accidentally adding 1d to 15m resampling or failing to retire closed breaks.
    """
    assert "1d" not in _INTRADAY_15M_DERIVED_HTFS

    break_s = _et_ts(2026, 11, 10, 17, 0, 0)
    break_e = _et_ts(2026, 11, 10, 18, 0, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)

    try:
        await sqlite.add_startup_pending_fences(key_1d, [(break_s, break_e, "omitted_tail")])
        rest = _Configurable1dRestStub()
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, _, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            c_state = svc._contracts[CID_MYM]
            res = await svc._heal_fenced_1d_via_rest_for_contract(
                c_state,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=c_state.generation,
            )
            assert res.has_remaining_barriers is False
            assert res.healed_buckets == 1
            assert not rest.calls_1d
            assert not await sqlite.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_1d_multi_day_omitted_tail_fence_retires_cleanly(tmp_path: Path) -> None:
    """Contract: Multi-day 1d omitted_tail fences spanning closed Globex days and the
    intervening 17:00-18:00 ET daily breaks retire cleanly with zero stale autoincrement
    fence IDs (2-day fence in 1 pass, 3-day fence across 2 back-to-back passes), advancing
    the contract to LIVE.

    Defect caught: P1-001 — iterating fence-only 1d buckets with snapshotted fence IDs left
    newly split remainder rows (new autoincrement IDs) and enclosed daily breaks permanently
    fenced.
    """
    d0_s, d0_e = _et_ts(2026, 11, 8, 18, 0), _et_ts(2026, 11, 9, 17, 0)
    d1_s, d1_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
    d2_s, d2_e = _et_ts(2026, 11, 10, 18, 0), _et_ts(2026, 11, 11, 17, 0)
    t_now = _et_ts(2026, 11, 11, 21, 5)
    gap_s, gap_e = d0_s + 10 * 60, d0_s + 13 * 60
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    # --- Case 1: 2-day omitted_tail fence (d0_s, d1_e) ---
    dir_2 = tmp_path / "two_day"
    dir_2.mkdir()
    coord_2 = _StoragePublicationCoordinator()
    sqlite_2 = SqliteStore(dir_2 / "meta.db", coordinator=coord_2)
    sqlite_2.initialize()
    parquet_2 = ParquetStore(dir_2 / "data", sqlite_store=sqlite_2, coordinator=coord_2)
    try:
        await _seed_intraday_baseline(
            sqlite=sqlite_2,
            parquet=parquet_2,
            cid=CID_MYM,
            start_ts=d0_s,
            end_ts=_et_ts(2026, 11, 11, 21, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        await sqlite_2.add_startup_pending_fences(key_1d, [(d0_s, d1_e, "omitted_tail")])
        rest_2 = _Configurable1dRestStub(
            omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
            bars_1d_by_day_open={
                d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e), o=0.650, c=0.652)],
                d1_s: [_wire_bar(_midnight_utc_for_globex_day(d1_s, d1_e), o=0.652, c=0.655)],
            },
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_2, sqlite_2, _, _ = await _make_service(
                dir_2,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_2,
                coord=coord_2,
                sqlite=sqlite_2,
                parquet=parquet_2,
            )
            await svc_2.run_startup_integrity_barrier(now_utc=t_now)
            await _run_recovery_mode(svc_2, CID_MYM, "scoped", t_now)
            assert not await sqlite_2.get_startup_pending_fences(key=key_1d)
            assert len(rest_2.calls_1d) == 2
            assert svc_2._contracts[CID_MYM].state == "LIVE"
    finally:
        sqlite_2.close()

    # --- Case 2: 3-day omitted_tail fence (d0_s, d2_e) across 2 back-to-back passes ---
    dir_3 = tmp_path / "three_day"
    dir_3.mkdir()
    coord_3 = _StoragePublicationCoordinator()
    sqlite_3 = SqliteStore(dir_3 / "meta.db", coordinator=coord_3)
    sqlite_3.initialize()
    parquet_3 = ParquetStore(dir_3 / "data", sqlite_store=sqlite_3, coordinator=coord_3)
    try:
        await _seed_intraday_baseline(
            sqlite=sqlite_3,
            parquet=parquet_3,
            cid=CID_MYM,
            start_ts=d0_s,
            end_ts=_et_ts(2026, 11, 11, 21, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        await sqlite_3.add_startup_pending_fences(key_1d, [(d0_s, d2_e, "omitted_tail")])
        rest_3 = _Configurable1dRestStub(
            omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
            bars_1d_by_day_open={
                d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e), o=0.650, c=0.652)],
                d1_s: [_wire_bar(_midnight_utc_for_globex_day(d1_s, d1_e), o=0.652, c=0.655)],
                d2_s: [
                    _wire_bar(
                        _midnight_utc_for_globex_day(d2_s, d2_e),
                        o=0.655,
                        h=0.660,
                        low=0.650,
                        c=0.659,
                    )
                ],
            },
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_3, sqlite_3, _, _ = await _make_service(
                dir_3,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_3,
                coord=coord_3,
                sqlite=sqlite_3,
                parquet=parquet_3,
            )
            c_state_3 = svc_3._contracts[CID_MYM]
            # Pass 1 heals [d0, d1] (budget = 2) and leaves remainder with new fence id.
            r1 = await svc_3._heal_fenced_1d_via_rest_for_contract(
                c_state_3,
                eff_now=t_now,
                expected_gen=svc_3._generation,
                expected_contract_gen=c_state_3.generation,
            )
            assert r1.has_remaining_barriers is True
            assert r1.healed_buckets == 2
            assert len(rest_3.calls_1d) == 2

            # Pass 2 refreshes the remainder fence id (and leading daily break) and clears to 0.
            r2 = await svc_3._heal_fenced_1d_via_rest_for_contract(
                c_state_3,
                eff_now=t_now,
                expected_gen=svc_3._generation,
                expected_contract_gen=c_state_3.generation,
            )
            assert r2.has_remaining_barriers is False
            assert len(rest_3.calls_1d) == 3
            assert not await sqlite_3.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_3.close()


@pytest.mark.asyncio
async def test_fx_6a_utc_midnight_1d_omitted_tail_heals_to_globex_open(tmp_path: Path) -> None:
    """Contract: TopstepX sim FX 6A/6B/6E UTC-midnight (00:00Z) 1d bars normalize to canonical
    CME Globex open, persist COMPLETE coverage, retire 1d omitted_tail fences, and release LIVE.

    Defect caught: P1-001 — FX roots were excluded from _UTC_MIDNIGHT_ELIGIBLE_ROOTS.
    """
    cid_6a = "CON.F.US.DA6.H27"
    day_s = _et_ts(2026, 11, 9, 18, 0, 0)
    day_e = _et_ts(2026, 11, 10, 17, 0, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)
    gap_s, gap_e = day_s + 10 * 60, day_s + 13 * 60
    mid_utc = _midnight_utc_for_globex_day(day_s, day_e)
    key_1m = StorageDatasetKey("topstepx", False, cid_6a, "1m")
    key_15m = StorageDatasetKey("topstepx", False, cid_6a, "15m")
    key_1d = StorageDatasetKey("topstepx", False, cid_6a, "1d")

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)
    try:
        end_1m = _et_ts(2026, 11, 10, 21, 0, 0)
        bars_1m = [
            OHLCVBar(ts, 0.6500, 0.6510, 0.6495, 0.6504, 2.0, is_closed=True)
            for ts in range(day_s, end_1m, 60)
            if not (gap_s <= ts < gap_e)
        ]
        await parquet.upsert_bars(key_1m, bars_1m, root_symbol="6A", now_utc=t_now)
        await sqlite.record_coverage(key_1m, day_s, gap_s, status="COMPLETE")
        await sqlite.record_coverage(
            key_1m, gap_s, gap_e, status="PROVIDER_GAP", provider_gap=True, truncated=False
        )
        await sqlite.record_coverage(key_1m, gap_e, end_1m, status="COMPLETE")
        await sqlite.upsert_watermark(key_1m, end_1m - 60)
        await parquet.upsert_bars(
            key_15m, _make_15m_bars(day_s, end_1m), root_symbol="6A", now_utc=t_now
        )
        await sqlite.record_coverage(key_15m, day_s, end_1m, status="COMPLETE")
        await sqlite.upsert_watermark(key_15m, end_1m - 900)
        for clean_tf in ("5m", "45m", "1h", "135m", "4h", "405m"):
            k_c = StorageDatasetKey("topstepx", False, cid_6a, clean_tf)
            horizon = latest_closed_bucket_end_utc(t_now, clean_tf, root_symbol="6A")
            await sqlite.record_coverage(k_c, day_s, horizon, status="COMPLETE")
        await sqlite.add_startup_pending_fences(key_1d, [(day_s, day_e, "omitted_tail")])

        rest = _Configurable1dRestStub(
            omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
            bars_1d_by_day_open={day_s: [_wire_bar(mid_utc, o=0.651, h=0.658, low=0.649, c=0.655)]},
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, parquet, _ = await _make_service(
                tmp_path,
                client,
                contracts=[cid_6a],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            await svc.run_startup_integrity_barrier(now_utc=t_now)
            await _run_recovery_mode(svc, cid_6a, "scoped", t_now)
            assert not await sqlite.get_startup_pending_fences(key=key_1d)
            bars = await parquet.read_bars(
                key_1d, start_ts=day_s, end_ts=day_e, include_provisional=False
            )
            assert len(bars) == 1 and bars[0].time == day_s
            cov = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= day_s and iv.end_ts >= day_e
                for iv in cov
            )
            assert svc._contracts[cid_6a].state == "LIVE"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_1d_rest_failed_fetches_consume_budget_and_skip_corrupted(tmp_path: Path) -> None:
    """Contract: Hard-defect (CORRUPTED) days are excluded before budget slicing so they cannot
    starve viable newer 1d days, and every 1d REST fetch attempt consumes budget_left (capping
    failed fetches at _MAX_1D_BARRIER_REPAIRS_PER_PASS=2).

    Defect caught: P1-003/P2-001 (unbounded failed REST attempts) & P2-002 (CORRUPTED starvation).
    """
    d0_s, d0_e = _et_ts(2026, 11, 8, 18, 0), _et_ts(2026, 11, 9, 17, 0)
    d1_s, d1_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
    d2_s, d2_e = _et_ts(2026, 11, 10, 18, 0), _et_ts(2026, 11, 11, 17, 0)
    t_now = _et_ts(2026, 11, 11, 21, 5)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    # Part A: 2 older CORRUPTED days do not starve viable d2.
    dir_a = tmp_path / "skip_corrupted"
    dir_a.mkdir()
    coord_a = _StoragePublicationCoordinator()
    sqlite_a = SqliteStore(dir_a / "meta.db", coordinator=coord_a)
    sqlite_a.initialize()
    parquet_a = ParquetStore(dir_a / "data", sqlite_store=sqlite_a, coordinator=coord_a)
    try:
        await sqlite_a.record_coverage(key_1d, d0_s, d0_e, status="CORRUPTED")
        await sqlite_a.record_coverage(key_1d, d1_s, d1_e, status="CORRUPTED")
        await sqlite_a.add_startup_pending_fences(
            key_1d,
            [
                (d0_s, d0_e, "omitted_tail"),
                (d1_s, d1_e, "omitted_tail"),
                (d2_s, d2_e, "omitted_tail"),
            ],
        )
        rest_a = _Configurable1dRestStub(
            bars_1d_by_day_open={
                d2_s: [
                    _wire_bar(
                        _midnight_utc_for_globex_day(d2_s, d2_e),
                        o=0.650,
                        h=0.655,
                        low=0.649,
                        c=0.654,
                    )
                ]
            }
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_a, sqlite_a, _, _ = await _make_service(
                dir_a,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_a,
                coord=coord_a,
                sqlite=sqlite_a,
                parquet=parquet_a,
            )
            cs_a = svc_a._contracts[CID_MYM]
            res_a = await svc_a._heal_fenced_1d_via_rest_for_contract(
                cs_a,
                eff_now=t_now,
                expected_gen=svc_a._generation,
                expected_contract_gen=cs_a.generation,
            )
            assert res_a.healed_buckets == 1
            assert res_a.has_remaining_barriers is True
            assert len(rest_a.calls_1d) == 1 and rest_a.calls_1d[0][2] == d2_s
    finally:
        sqlite_a.close()

    # Part B: 3 missing/failing fence-only days issue at most 2 REST fetches in one pass.
    dir_b = tmp_path / "budget_cap"
    dir_b.mkdir()
    coord_b = _StoragePublicationCoordinator()
    sqlite_b = SqliteStore(dir_b / "meta.db", coordinator=coord_b)
    sqlite_b.initialize()
    parquet_b = ParquetStore(dir_b / "data", sqlite_store=sqlite_b, coordinator=coord_b)
    try:
        await sqlite_b.add_startup_pending_fences(
            key_1d,
            [
                (d0_s, d0_e, "omitted_tail"),
                (d1_s, d1_e, "omitted_tail"),
                (d2_s, d2_e, "omitted_tail"),
            ],
        )
        rest_b = _Configurable1dRestStub(bars_1d_by_day_open={})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_b, sqlite_b, _, _ = await _make_service(
                dir_b,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_b,
                coord=coord_b,
                sqlite=sqlite_b,
                parquet=parquet_b,
            )
            cs_b = svc_b._contracts[CID_MYM]
            res_b = await svc_b._heal_fenced_1d_via_rest_for_contract(
                cs_b,
                eff_now=t_now,
                expected_gen=svc_b._generation,
                expected_contract_gen=cs_b.generation,
            )
            assert res_b.healed_buckets == 0
            assert res_b.has_remaining_barriers is True
            assert len(rest_b.calls_1d) == 2
    finally:
        sqlite_b.close()


@pytest.mark.asyncio
async def test_1d_multi_day_fence_with_corrupted_day_retires_clean_day(tmp_path: Path) -> None:
    """Contract: In a multi-day fence row (d0_s, d1_e) where d0 is CORRUPTED, retiring clean d1
    succeeds because forbid_corrupted_overlap checks only the actually subtracted intersection.

    Defect caught: P1-005 — checking the entire fence row blocked retiring certified clean d1.
    """
    d0_s, d0_e = _et_ts(2026, 11, 8, 18, 0), _et_ts(2026, 11, 9, 17, 0)
    d1_s, d1_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)
    try:
        await sqlite.record_coverage(
            key_1d, d0_s, d0_e, status="CORRUPTED", repair_reason="manual_quarantine"
        )
        await sqlite.add_startup_pending_fences(key_1d, [(d0_s, d1_e, "omitted_tail")])
        rest = _Configurable1dRestStub(
            bars_1d_by_day_open={
                d1_s: [_wire_bar(_midnight_utc_for_globex_day(d1_s, d1_e), o=0.652, c=0.655)]
            }
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, _, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            cs = svc._contracts[CID_MYM]
            res = await svc._heal_fenced_1d_via_rest_for_contract(
                cs,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=cs.generation,
            )
            assert res.healed_buckets == 1
            assert res.has_remaining_barriers is True
            rem_fences = await sqlite.get_startup_pending_fences(key=key_1d)
            assert rem_fences and all(f.start_ts < d1_s for f in rem_fences)
            cov = await sqlite.get_coverage_intervals(key_1d)
            assert any(
                iv.status == "CORRUPTED" and iv.start_ts == d0_s and iv.end_ts == d0_e
                for iv in cov
            )
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= d1_s and iv.end_ts >= d1_e
                for iv in cov
            )
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_1d_disjoint_fence_buckets_straddling_deferred_intent_retire_independently(
    tmp_path: Path,
) -> None:
    """Contract: Disjoint fence-only 1d days (d0 and d4) straddling a hard-deferred 3-day direct
    journal intent ([d1..d3]) are retired as separate contiguous runs so retirement never spans
    across the deferred intent.

    Defect caught: P1-004/P2-004 — batching disjoint fence buckets across an excluded intent.
    """
    d0_s, d0_e = _et_ts(2026, 11, 1, 18, 0), _et_ts(2026, 11, 2, 17, 0)
    d1_s = _et_ts(2026, 11, 2, 18, 0)
    d3_e = _et_ts(2026, 11, 5, 17, 0)
    d4_s, d4_e = _et_ts(2026, 11, 5, 18, 0), _et_ts(2026, 11, 6, 17, 0)
    t_now = _et_ts(2026, 11, 6, 21, 5)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)
    try:
        await sqlite.add_startup_pending_fences(
            key_1d,
            [
                (d0_s, d0_e, "omitted_tail"),
                (d1_s, d3_e, "omitted_tail"),
                (d4_s, d4_e, "omitted_tail"),
            ],
        )
        rest = _Configurable1dRestStub(
            bars_1d_by_day_open={
                d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e), o=0.650, c=0.652)],
                d4_s: [
                    _wire_bar(
                        _midnight_utc_for_globex_day(d4_s, d4_e),
                        o=0.654,
                        h=0.660,
                        low=0.650,
                        c=0.658,
                    )
                ],
            }
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, _, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            cs = svc._contracts[CID_MYM]
            await svc._journal_merge_batch_entries(
                [(key_1d, d1_s, d3_e, _ROOT_MYM, svc._generation, cs.generation)],
                kind="close_intent",
            )
            res = await svc._heal_fenced_1d_via_rest_for_contract(
                cs,
                eff_now=t_now,
                expected_gen=svc._generation,
                expected_contract_gen=cs.generation,
            )
            assert res.healed_buckets == 2
            assert res.deferred_intents == 1
            assert res.has_remaining_barriers is True
            rem_fences = await sqlite.get_startup_pending_fences(key=key_1d)
            assert [(f.start_ts, f.end_ts) for f in rem_fences] == [(d1_s, d3_e)]
            assert len(svc._journal_entries_for_stream(key_1d)) == 1
    finally:
        sqlite.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["scoped", "global"])
async def test_1d_http_429_skips_bounded_abandoned_repairs_in_same_pass(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Contract: When _heal_fenced_1d_via_rest_for_contract trips HTTP 429 cooldown, recovery
    skips _run_bounded_abandoned_repairs_for_contract in the same pass.

    Defect caught: P1-006 — firing additional upstream REST calls after 429 in the same pass.
    """
    day_s = _et_ts(2026, 11, 9, 18, 0, 0)
    day_e = _et_ts(2026, 11, 10, 17, 0, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5, 0)
    gap_s, gap_e = day_s + 10 * 60, day_s + 13 * 60
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    coord = _StoragePublicationCoordinator()
    sqlite = SqliteStore(tmp_path / "meta.db", coordinator=coord)
    sqlite.initialize()
    parquet = ParquetStore(tmp_path / "data", sqlite_store=sqlite, coordinator=coord)
    try:
        await _seed_intraday_baseline(
            sqlite=sqlite,
            parquet=parquet,
            cid=CID_MYM,
            start_ts=day_s,
            end_ts=_et_ts(2026, 11, 10, 21, 0, 0),
            gap_start=gap_s,
            gap_end=gap_e,
            now_utc=t_now,
        )
        await sqlite.add_startup_pending_fences(key_1d, [(day_s, day_e, "omitted_tail")])
        rest = _Configurable1dRestStub(
            omit_1m_minutes={gap_s, gap_s + 60, gap_s + 120},
            error_1d=UpstreamHTTPError("rate limited", 429),
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc, sqlite, _, _ = await _make_service(
                tmp_path,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest,
                coord=coord,
                sqlite=sqlite,
                parquet=parquet,
            )
            called_abandoned = False

            async def _spy_abandoned(*_args: Any, **_kwargs: Any) -> bool:
                nonlocal called_abandoned
                called_abandoned = True
                return False

            monkeypatch.setattr(svc, "_run_bounded_abandoned_repairs_for_contract", _spy_abandoned)
            await svc.run_startup_integrity_barrier(now_utc=t_now)
            await _run_recovery_mode(svc, CID_MYM, mode, t_now)
            assert not called_abandoned
            assert svc._is_rate_limit_cooldown_active()
            assert svc._contracts[CID_MYM].state == "DEGRADED"
    finally:
        sqlite.close()


@pytest.mark.asyncio
async def test_1d_round2_guards_extreme_journal_and_defective_break(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Covers G4 Round-2 guards:
    - P1-001/P2-002: New overlapping direct close_intent or gen takeover during Parquet write
      aborts paired commit inside L3/L4 (_journal_io_lock).
    - P2-001: Failure cooldown uses fresh _mono_clock() after REST latency, not pass-start clock.
    - P1-004/P2-003: Extreme year-10000 / >14d direct journal intent hard-defers in O(1) without
      calling session_calendar.
    - P1-002: CORRUPTED in an enclosed 17:00-18:00 ET break splits clean days into separate runs
      so both clean days retire while the defective break remains fenced.
    - P1-003: Stale generation cannot retire a pure closed-session break fence.
    """
    d0_s, d0_e = _et_ts(2026, 11, 8, 18, 0), _et_ts(2026, 11, 9, 17, 0)
    d1_s, d1_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    # 1. P1-001 + P2-002: New overlapping direct close_intent injected during Parquet write.
    dir_j = tmp_path / "new_intent_race"
    dir_j.mkdir()
    coord_j = _StoragePublicationCoordinator()
    sqlite_j = SqliteStore(dir_j / "meta.db", coordinator=coord_j)
    sqlite_j.initialize()
    parquet_j = ParquetStore(dir_j / "data", sqlite_store=sqlite_j, coordinator=coord_j)
    try:
        await sqlite_j.add_startup_pending_fences(key_1d, [(d0_s, d0_e, "omitted_tail")])
        rest_j = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_j, sqlite_j, parquet_j, _ = await _make_service(
                dir_j,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_j,
                coord=coord_j,
                sqlite=sqlite_j,
                parquet=parquet_j,
            )
            cs_j = svc_j._contracts[CID_MYM]
            orig_up_j = parquet_j.upsert_bars

            async def _inject_intent(*args: Any, **kwargs: Any) -> Any:
                res = await orig_up_j(*args, **kwargs)
                with svc_j._journal_io_lock:
                    svc_j._journal_entries["race-1d"] = {
                        "provider": "topstepx",
                        "live_mode": False,
                        "contract_id": CID_MYM,
                        "timeframe": "1d",
                        "kind": "close_intent",
                        "interval_start": d0_s,
                        "interval_end": d0_e,
                        "entry_seq": 99,
                    }
                return res

            monkeypatch.setattr(parquet_j, "upsert_bars", _inject_intent)
            r_j = await svc_j._heal_fenced_1d_via_rest_for_contract(
                cs_j,
                eff_now=t_now,
                expected_gen=svc_j._generation,
                expected_contract_gen=cs_j.generation,
            )
            assert r_j.has_remaining_barriers is True
            assert r_j.healed_buckets == 0
            assert await sqlite_j.get_startup_pending_fences(key=key_1d)
            assert not any(
                iv.status == "COMPLETE" for iv in await sqlite_j.get_coverage_intervals(key_1d)
            )
            monkeypatch.setattr(parquet_j, "upsert_bars", orig_up_j)
    finally:
        sqlite_j.close()

    # 2. P2-001: Cooldown uses fresh _mono_clock() after REST latency.
    dir_cd = tmp_path / "fresh_cooldown"
    dir_cd.mkdir()
    coord_cd = _StoragePublicationCoordinator()
    sqlite_cd = SqliteStore(dir_cd / "meta.db", coordinator=coord_cd)
    sqlite_cd.initialize()
    parquet_cd = ParquetStore(dir_cd / "data", sqlite_store=sqlite_cd, coordinator=coord_cd)
    try:
        await sqlite_cd.add_startup_pending_fences(key_1d, [(d0_s, d0_e, "omitted_tail")])
        mono_val = [100.0]

        def _advance_mono(_cid: str, _s: int, _e: int) -> None:
            mono_val[0] = 140.0

        rest_cd = _Configurable1dRestStub(bars_1d_by_day_open={}, on_1d_call=_advance_mono)
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_cd, sqlite_cd, _, _ = await _make_service(
                dir_cd,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_cd,
                coord=coord_cd,
                sqlite=sqlite_cd,
                parquet=parquet_cd,
            )
            svc_cd._mono_clock = lambda: mono_val[0]
            cs_cd = svc_cd._contracts[CID_MYM]
            await svc_cd._heal_fenced_1d_via_rest_for_contract(
                cs_cd,
                eff_now=t_now,
                expected_gen=svc_cd._generation,
                expected_contract_gen=cs_cd.generation,
            )
            cd_exp = cs_cd.derived_15m_barrier_cooldowns[("1d", d0_s, d0_e)]
            assert cd_exp >= 140.0 + max(60.0, float(svc_cd._degraded_retry_interval_sec))
    finally:
        sqlite_cd.close()

    # 3. P1-004/P2-003: Extreme year-10000 timestamp hard-defers in O(1) with 0 REST calls.
    dir_ex = tmp_path / "extreme_ts"
    dir_ex.mkdir()
    coord_ex = _StoragePublicationCoordinator()
    sqlite_ex = SqliteStore(dir_ex / "meta.db", coordinator=coord_ex)
    sqlite_ex.initialize()
    parquet_ex = ParquetStore(dir_ex / "data", sqlite_store=sqlite_ex, coordinator=coord_ex)
    try:
        await sqlite_ex.add_startup_pending_fences(key_1d, [(d0_s, d0_e, "omitted_tail")])
        rest_ex = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_ex, sqlite_ex, _, _ = await _make_service(
                dir_ex,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_ex,
                coord=coord_ex,
                sqlite=sqlite_ex,
                parquet=parquet_ex,
            )
            with svc_ex._journal_io_lock:
                svc_ex._journal_entries["extreme-1d"] = {
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": CID_MYM,
                    "timeframe": "1d",
                    "kind": "close_intent",
                    "interval_start": d0_s,
                    "interval_end": 253402300800,
                    "entry_seq": 1,
                }
            cs_ex = svc_ex._contracts[CID_MYM]
            r_ex = await svc_ex._heal_fenced_1d_via_rest_for_contract(
                cs_ex,
                eff_now=t_now,
                expected_gen=svc_ex._generation,
                expected_contract_gen=cs_ex.generation,
            )
            assert r_ex.deferred_intents == 1
            assert r_ex.healed_buckets == 0
            assert not rest_ex.calls_1d
            assert await sqlite_ex.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_ex.close()

    # 4. P1-002: CORRUPTED in enclosed 17:00-18:00 ET break splits clean days into separate runs.
    dir_br = tmp_path / "corrupted_break"
    dir_br.mkdir()
    coord_br = _StoragePublicationCoordinator()
    sqlite_br = SqliteStore(dir_br / "meta.db", coordinator=coord_br)
    sqlite_br.initialize()
    parquet_br = ParquetStore(dir_br / "data", sqlite_store=sqlite_br, coordinator=coord_br)
    try:
        await sqlite_br.record_coverage(
            key_1d, d0_e, d1_s, status="CORRUPTED", repair_reason="manual_quarantine"
        )
        await sqlite_br.add_startup_pending_fences(key_1d, [(d0_s, d1_e, "omitted_tail")])
        rest_br = _Configurable1dRestStub(
            bars_1d_by_day_open={
                d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e), o=0.650, c=0.652)],
                d1_s: [_wire_bar(_midnight_utc_for_globex_day(d1_s, d1_e), o=0.652, c=0.655)],
            }
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_br, sqlite_br, _, _ = await _make_service(
                dir_br,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_br,
                coord=coord_br,
                sqlite=sqlite_br,
                parquet=parquet_br,
            )
            cs_br = svc_br._contracts[CID_MYM]
            r_br = await svc_br._heal_fenced_1d_via_rest_for_contract(
                cs_br,
                eff_now=t_now,
                expected_gen=svc_br._generation,
                expected_contract_gen=cs_br.generation,
            )
            assert r_br.healed_buckets == 2
            rem_br = await sqlite_br.get_startup_pending_fences(key=key_1d)
            assert [(f.start_ts, f.end_ts) for f in rem_br] == [(d0_e, d1_s)]
    finally:
        sqlite_br.close()

    # 5. P1-003: Stale generation cannot delete a pure closed-session break fence.
    dir_cb = tmp_path / "stale_cb"
    dir_cb.mkdir()
    coord_cb = _StoragePublicationCoordinator()
    sqlite_cb = SqliteStore(dir_cb / "meta.db", coordinator=coord_cb)
    sqlite_cb.initialize()
    parquet_cb = ParquetStore(dir_cb / "data", sqlite_store=sqlite_cb, coordinator=coord_cb)
    try:
        await sqlite_cb.add_startup_pending_fences(key_1d, [(d0_e, d1_s, "omitted_tail")])
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_cb, sqlite_cb, _, _ = await _make_service(
                dir_cb,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=_Configurable1dRestStub(),
                coord=coord_cb,
                sqlite=sqlite_cb,
                parquet=parquet_cb,
            )
            cs_cb = svc_cb._contracts[CID_MYM]
            orig_rm = sqlite_cb.remove_startup_pending_fence_intervals

            async def _bump_before_rm(*args: Any, **kwargs: Any) -> int:
                svc_cb._generation += 1
                return await orig_rm(*args, **kwargs)

            monkeypatch.setattr(
                sqlite_cb, "remove_startup_pending_fence_intervals", _bump_before_rm
            )
            r_cb = await svc_cb._heal_fenced_1d_via_rest_for_contract(
                cs_cb,
                eff_now=t_now,
                expected_gen=svc_cb._generation,
                expected_contract_gen=cs_cb.generation,
            )
            assert r_cb.healed_buckets == 0
            assert r_cb.has_remaining_barriers is True
            assert await sqlite_cb.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_cb.close()


@pytest.mark.asyncio
async def test_1d_round3_pre_deferred_overlap_and_stale_retire_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Covers G4 Round-3 guards:
    - P1-001/P2-001: Eligible direct intent overlapping a pre-deferred horizon-crossing intent
      is deferred together as one connected component (0 REST calls, 0 writes).
    - P2-002: Generation takeover between receipt minting and Step 1 / Step 2 retirement aborts
      retirement and preserves both journal entry and SQLite fence.
    - P1-003/P2-003: Extreme negative int64 SQLite fence start_ts does not raise OSError or stall.
    """
    d0_s, d0_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
    d1_s = _et_ts(2026, 11, 10, 18, 0)
    open_e = _et_ts(2026, 11, 11, 17, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    # (a) Eligible intent overlapping a horizon-crossing (pre-deferred) intent -> 0 REST, 0 writes.
    dir_a = tmp_path / "pre_def_overlap"
    dir_a.mkdir()
    coord_a = _StoragePublicationCoordinator()
    sqlite_a = SqliteStore(dir_a / "meta.db", coordinator=coord_a)
    sqlite_a.initialize()
    parquet_a = ParquetStore(dir_a / "data", sqlite_store=sqlite_a, coordinator=coord_a)
    try:
        await sqlite_a.add_startup_pending_fences(key_1d, [(d0_s, d0_e, "omitted_tail")])
        rest_a = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_a, sqlite_a, _, _ = await _make_service(
                dir_a,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_a,
                coord=coord_a,
                sqlite=sqlite_a,
                parquet=parquet_a,
            )
            with svc_a._journal_io_lock:
                svc_a._journal_entries["j-elig"] = {
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": CID_MYM,
                    "timeframe": "1d",
                    "kind": "close_intent",
                    "interval_start": d0_s,
                    "interval_end": d1_s + 60,
                    "entry_seq": 1,
                }
                svc_a._journal_entries["j-predef"] = {
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": CID_MYM,
                    "timeframe": "1d",
                    "kind": "close_intent",
                    "interval_start": d1_s,
                    "interval_end": open_e,
                    "entry_seq": 2,
                }
            cs_a = svc_a._contracts[CID_MYM]
            r_a = await svc_a._heal_fenced_1d_via_rest_for_contract(
                cs_a,
                eff_now=t_now,
                expected_gen=svc_a._generation,
                expected_contract_gen=cs_a.generation,
            )
            assert r_a.healed_buckets == 0
            assert r_a.deferred_intents == 2
            assert not rest_a.calls_1d
            assert len(svc_a._journal_entries_for_stream(key_1d)) == 2
            assert await sqlite_a.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_a.close()

    # (b) Generation takeover between receipt minting and Step 1 / Step 2 retirement.
    dir_b = tmp_path / "stale_retire"
    dir_b.mkdir()
    coord_b = _StoragePublicationCoordinator()
    sqlite_b = SqliteStore(dir_b / "meta.db", coordinator=coord_b)
    sqlite_b.initialize()
    parquet_b = ParquetStore(dir_b / "data", sqlite_store=sqlite_b, coordinator=coord_b)
    try:
        await sqlite_b.add_startup_pending_fences(key_1d, [(d0_s, d0_e, "omitted_tail")])
        rest_b = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_b, sqlite_b, _, _ = await _make_service(
                dir_b,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_b,
                coord=coord_b,
                sqlite=sqlite_b,
                parquet=parquet_b,
            )
            cs_b = svc_b._contracts[CID_MYM]
            with svc_b._journal_io_lock:
                svc_b._journal_entries["j-retire"] = {
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": CID_MYM,
                    "timeframe": "1d",
                    "kind": "close_intent",
                    "interval_start": d0_s,
                    "interval_end": d0_e,
                    "entry_seq": 5,
                }
            orig_unit = svc_b._run_certified_1d_rest_unit

            async def _bump_after_receipt(*args: Any, **kwargs: Any) -> Any:
                rc = await orig_unit(*args, **kwargs)
                svc_b._generation += 1
                return rc

            monkeypatch.setattr(svc_b, "_run_certified_1d_rest_unit", _bump_after_receipt)
            r_b = await svc_b._heal_fenced_1d_via_rest_for_contract(
                cs_b,
                eff_now=t_now,
                expected_gen=svc_b._generation,
                expected_contract_gen=cs_b.generation,
            )
            assert r_b.healed_buckets == 0
            assert r_b.has_remaining_barriers is True
            assert len(svc_b._journal_entries_for_stream(key_1d)) == 1
            assert await sqlite_b.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_b.close()

    # (c) Extreme negative int64 SQLite fence start_ts does not crash or stall.
    dir_c = tmp_path / "extreme_neg_fence"
    dir_c.mkdir()
    coord_c = _StoragePublicationCoordinator()
    sqlite_c = SqliteStore(dir_c / "meta.db", coordinator=coord_c)
    sqlite_c.initialize()
    parquet_c = ParquetStore(dir_c / "data", sqlite_store=sqlite_c, coordinator=coord_c)
    try:
        await sqlite_c.add_startup_pending_fences(key_1d, [(-(2**62), d0_e, "omitted_tail")])
        rest_c = _Configurable1dRestStub(bars_1d_by_day_open={})
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_c, sqlite_c, _, _ = await _make_service(
                dir_c,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_c,
                coord=coord_c,
                sqlite=sqlite_c,
                parquet=parquet_c,
            )
            cs_c = svc_c._contracts[CID_MYM]
            r_c = await svc_c._heal_fenced_1d_via_rest_for_contract(
                cs_c,
                eff_now=t_now,
                expected_gen=svc_c._generation,
                expected_contract_gen=cs_c.generation,
            )
            assert r_c.has_remaining_barriers is True
            assert await sqlite_c.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_c.close()


@pytest.mark.asyncio
async def test_1d_round4_extreme_coexist_sliding_window_and_double_cancel(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Covers G4 Round-4 guards:
    - P1-002/P2-001: Extreme negative int64 fence coexisting with a healable 1d fence never
      raises OSError during post-heal closed-break re-scan.
    - P1-001/P2-002: A >64-day fence with a corrupted 64-day prefix advances its sliding window
      cursor and heals a viable day beyond day 64 on the next pass.
    - P1-004: Double CancelledError during Step 0 still drains begin_task, captures fence_seq,
      releases active repair, and aborts the abandoned fence.
    """
    d0_s, d0_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
    t_now = _et_ts(2026, 11, 10, 21, 5)
    key_1d = StorageDatasetKey("topstepx", False, CID_MYM, "1d")

    # (a) Extreme -(2**62) fence coexisting with a healable 1d fence in the same pass.
    dir_a = tmp_path / "extreme_coexist"
    dir_a.mkdir()
    coord_a = _StoragePublicationCoordinator()
    sqlite_a = SqliteStore(dir_a / "meta.db", coordinator=coord_a)
    sqlite_a.initialize()
    parquet_a = ParquetStore(dir_a / "data", sqlite_store=sqlite_a, coordinator=coord_a)
    try:
        await sqlite_a.add_startup_pending_fences(
            key_1d,
            [(-(2**62), -100, "omitted_tail"), (d0_s, d0_e, "omitted_tail")],
        )
        rest_a = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_a, sqlite_a, _, _ = await _make_service(
                dir_a,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_a,
                coord=coord_a,
                sqlite=sqlite_a,
                parquet=parquet_a,
            )
            cs_a = svc_a._contracts[CID_MYM]
            r_a = await svc_a._heal_fenced_1d_via_rest_for_contract(
                cs_a,
                eff_now=t_now,
                expected_gen=svc_a._generation,
                expected_contract_gen=cs_a.generation,
            )
            assert r_a.healed_buckets == 1
            assert r_a.has_remaining_barriers is True
            rem_a = await sqlite_a.get_startup_pending_fences(key=key_1d)
            assert [(f.start_ts, f.end_ts) for f in rem_a] == [(-(2**62), -100)]
    finally:
        sqlite_a.close()

    # (b) >64-day fence with corrupted 64-day prefix advances window and heals viable day 66.
    dir_b = tmp_path / "sliding_64d"
    dir_b.mkdir()
    coord_b = _StoragePublicationCoordinator()
    sqlite_b = SqliteStore(dir_b / "meta.db", coordinator=coord_b)
    sqlite_b.initialize()
    parquet_b = ParquetStore(dir_b / "data", sqlite_store=sqlite_b, coordinator=coord_b)
    try:
        from datetime import timedelta

        base_s = _et_ts(2026, 8, 2, 18, 0)
        end_s = _et_ts(2026, 10, 15, 17, 0)
        now_b = _et_ts(2026, 10, 15, 21, 5)
        viable_dt = datetime.fromtimestamp(base_s, tz=_NY_TZ) + timedelta(days=66)
        viable_s, viable_e = bucket_bounds(int(viable_dt.timestamp()), "1d", root_symbol=_ROOT_MYM)
        await sqlite_b.record_coverage(
            key_1d,
            base_s,
            base_s + 65 * 86400,
            status="CORRUPTED",
            repair_reason="manual_quarantine",
        )
        await sqlite_b.add_startup_pending_fences(key_1d, [(base_s, end_s, "omitted_tail")])
        rest_b = _Configurable1dRestStub(
            bars_1d_by_day_open={
                viable_s: [_wire_bar(_midnight_utc_for_globex_day(viable_s, viable_e))]
            }
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_b, sqlite_b, _, _ = await _make_service(
                dir_b,
                client,
                contracts=[CID_MYM],
                now_utc=now_b,
                rest=rest_b,
                coord=coord_b,
                sqlite=sqlite_b,
                parquet=parquet_b,
            )
            cs_b = svc_b._contracts[CID_MYM]
            r1 = await svc_b._heal_fenced_1d_via_rest_for_contract(
                cs_b,
                eff_now=now_b,
                expected_gen=svc_b._generation,
                expected_contract_gen=cs_b.generation,
            )
            assert r1.healed_buckets == 0
            assert any(v > base_s for v in cs_b.barrier_1d_window_cursors.values())
            r2 = await svc_b._heal_fenced_1d_via_rest_for_contract(
                cs_b,
                eff_now=now_b,
                expected_gen=svc_b._generation,
                expected_contract_gen=cs_b.generation,
            )
            assert r2.healed_buckets >= 1
            cov_b = await sqlite_b.get_coverage_intervals(key_1d)
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= viable_s and iv.end_ts >= viable_e
                for iv in cov_b
            )
    finally:
        sqlite_b.close()

    # (c) Double CancelledError during Step 0 still drains begin_task and cleans up cleanly.
    dir_c = tmp_path / "double_cancel_begin"
    dir_c.mkdir()
    coord_c = _StoragePublicationCoordinator()
    sqlite_c = SqliteStore(dir_c / "meta.db", coordinator=coord_c)
    sqlite_c.initialize()
    parquet_c = ParquetStore(dir_c / "data", sqlite_store=sqlite_c, coordinator=coord_c)
    try:
        await sqlite_c.add_startup_pending_fences(key_1d, [(d0_s, d0_e, "omitted_tail")])
        rest_c = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_c, sqlite_c, _, _ = await _make_service(
                dir_c,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_c,
                coord=coord_c,
                sqlite=sqlite_c,
                parquet=parquet_c,
            )
            entered_begin = asyncio.Event()
            release_begin = asyncio.Event()
            orig_begin = sqlite_c.begin_paired_repair_spans
            captured_seq: list[int] = []
            aborted_seqs: list[int] = []
            orig_abort = sqlite_c.abort_abandoned_paired_repair

            async def _slow_begin(*args: Any, **kwargs: Any) -> int:
                seq = await orig_begin(*args, **kwargs)
                captured_seq.append(seq)
                entered_begin.set()
                await release_begin.wait()
                return seq

            async def _spy_abort(key: Any, fence_seq: int, *args: Any, **kwargs: Any) -> None:
                aborted_seqs.append(fence_seq)
                await orig_abort(key, fence_seq, *args, **kwargs)

            monkeypatch.setattr(sqlite_c, "begin_paired_repair_spans", _slow_begin)
            monkeypatch.setattr(sqlite_c, "abort_abandoned_paired_repair", _spy_abort)
            cs_c = svc_c._contracts[CID_MYM]
            task = asyncio.create_task(
                svc_c._heal_fenced_1d_via_rest_for_contract(
                    cs_c,
                    eff_now=t_now,
                    expected_gen=svc_c._generation,
                    expected_contract_gen=cs_c.generation,
                )
            )
            await entered_begin.wait()
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            release_begin.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert captured_seq and aborted_seqs == captured_seq
            assert sqlite_c._active_repair_keys.get(key_1d, 0) == 0
            assert await sqlite_c.get_startup_pending_fences(key=key_1d)
    finally:
        sqlite_c.close()

    # (d) First CancelledError during abort_abandoned_paired_repair cleanup still propagates.
    dir_d = tmp_path / "cancel_during_abort"
    dir_d.mkdir()
    coord_d = _StoragePublicationCoordinator()
    sqlite_d = SqliteStore(dir_d / "meta.db", coordinator=coord_d)
    sqlite_d.initialize()
    parquet_d = ParquetStore(dir_d / "data", sqlite_store=sqlite_d, coordinator=coord_d)
    try:
        await sqlite_d.add_startup_pending_fences(key_1d, [(d0_s, d0_e, "omitted_tail")])
        rest_d = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_d, sqlite_d, _, _ = await _make_service(
                dir_d,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_d,
                coord=coord_d,
                sqlite=sqlite_d,
                parquet=parquet_d,
            )
            entered_abort = asyncio.Event()
            release_abort = asyncio.Event()
            orig_commit_d = sqlite_d.commit_paired_repair
            orig_abort_d = sqlite_d.abort_abandoned_paired_repair

            async def _fail_commit(*_args: Any, **_kwargs: Any) -> bool:
                return False

            async def _slow_abort(key: Any, fence_seq: int, *args: Any, **kwargs: Any) -> None:
                entered_abort.set()
                await release_abort.wait()
                await orig_abort_d(key, fence_seq, *args, **kwargs)

            monkeypatch.setattr(sqlite_d, "commit_paired_repair", _fail_commit)
            monkeypatch.setattr(sqlite_d, "abort_abandoned_paired_repair", _slow_abort)
            cs_d = svc_d._contracts[CID_MYM]
            task_d = asyncio.create_task(
                svc_d._heal_fenced_1d_via_rest_for_contract(
                    cs_d,
                    eff_now=t_now,
                    expected_gen=svc_d._generation,
                    expected_contract_gen=cs_d.generation,
                )
            )
            await entered_abort.wait()
            task_d.cancel()
            await asyncio.sleep(0)
            release_abort.set()
            with pytest.raises(asyncio.CancelledError):
                await task_d
            assert sqlite_d._active_repair_keys.get(key_1d, 0) == 0
            monkeypatch.setattr(sqlite_d, "commit_paired_repair", orig_commit_d)
    finally:
        sqlite_d.close()

    # (e) Two disjoint >64-day fences maintain independent sliding window cursors.
    dir_e = tmp_path / "two_long_fences"
    dir_e.mkdir()
    coord_e = _StoragePublicationCoordinator()
    sqlite_e = SqliteStore(dir_e / "meta.db", coordinator=coord_e)
    sqlite_e.initialize()
    parquet_e = ParquetStore(dir_e / "data", sqlite_store=sqlite_e, coordinator=coord_e)
    try:
        f1_s, f1_e = _et_ts(2026, 2, 1, 18, 0), _et_ts(2026, 4, 20, 17, 0)
        f2_s, f2_e = _et_ts(2026, 7, 1, 18, 0), _et_ts(2026, 9, 20, 17, 0)
        now_e = _et_ts(2026, 9, 21, 21, 5)
        await sqlite_e.record_coverage(key_1d, f1_s, f1_e, status="CORRUPTED")
        await sqlite_e.record_coverage(key_1d, f2_s, f2_e, status="CORRUPTED")
        await sqlite_e.add_startup_pending_fences(
            key_1d, [(f1_s, f1_e, "omitted_tail"), (f2_s, f2_e, "omitted_tail")]
        )
        fences_e = await sqlite_e.get_startup_pending_fences(key=key_1d)
        fid1, fid2 = [f.id for f in fences_e]
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_e, sqlite_e, _, _ = await _make_service(
                dir_e,
                client,
                contracts=[CID_MYM],
                now_utc=now_e,
                rest=_Configurable1dRestStub(bars_1d_by_day_open={}),
                coord=coord_e,
                sqlite=sqlite_e,
                parquet=parquet_e,
            )
            cs_e = svc_e._contracts[CID_MYM]
            await svc_e._heal_fenced_1d_via_rest_for_contract(
                cs_e,
                eff_now=now_e,
                expected_gen=svc_e._generation,
                expected_contract_gen=cs_e.generation,
            )
            assert cs_e.barrier_1d_window_cursors[
                (fid1, f1_s, f1_e)
            ] > f1_s
            assert cs_e.barrier_1d_window_cursors[
                (fid2, f2_s, f2_e)
            ] > f2_s
    finally:
        sqlite_e.close()

    # (f) Two >64-day pieces split from the same fid by an excluded intent keep distinct cursors.
    dir_f = tmp_path / "split_same_fid"
    dir_f.mkdir()
    coord_f = _StoragePublicationCoordinator()
    sqlite_f = SqliteStore(dir_f / "meta.db", coordinator=coord_f)
    sqlite_f.initialize()
    parquet_f = ParquetStore(dir_f / "data", sqlite_store=sqlite_f, coordinator=coord_f)
    try:
        sp_s, sp_e = _et_ts(2026, 2, 1, 18, 0), _et_ts(2026, 8, 20, 17, 0)
        mid_j_s, mid_j_e = _et_ts(2026, 5, 1, 18, 0), _et_ts(2026, 5, 25, 17, 0)
        now_f = _et_ts(2026, 8, 21, 21, 5)
        await sqlite_f.record_coverage(key_1d, sp_s, sp_e, status="CORRUPTED")
        await sqlite_f.add_startup_pending_fences(key_1d, [(sp_s, sp_e, "omitted_tail")])
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_f, sqlite_f, _, _ = await _make_service(
                dir_f,
                client,
                contracts=[CID_MYM],
                now_utc=now_f,
                rest=_Configurable1dRestStub(bars_1d_by_day_open={}),
                coord=coord_f,
                sqlite=sqlite_f,
                parquet=parquet_f,
            )
            cs_f = svc_f._contracts[CID_MYM]
            with svc_f._journal_io_lock:
                svc_f._journal_entries["mid-block"] = {
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": CID_MYM,
                    "timeframe": "1d",
                    "kind": "close_intent",
                    "interval_start": mid_j_s,
                    "interval_end": mid_j_e,
                    "entry_seq": 1,
                }
            await svc_f._heal_fenced_1d_via_rest_for_contract(
                cs_f,
                eff_now=now_f,
                expected_gen=svc_f._generation,
                expected_contract_gen=cs_f.generation,
            )
            assert len(cs_f.barrier_1d_window_cursors) == 2
            vals_f = sorted(cs_f.barrier_1d_window_cursors.values())
            assert vals_f[0] > sp_s and vals_f[1] > mid_j_e
    finally:
        sqlite_f.close()

    # (g) Round-robin selection prevents 2 older failing days from starving a viable 3rd day.
    dir_g = tmp_path / "rr_starvation"
    dir_g.mkdir()
    coord_g = _StoragePublicationCoordinator()
    sqlite_g = SqliteStore(dir_g / "meta.db", coordinator=coord_g)
    sqlite_g.initialize()
    parquet_g = ParquetStore(dir_g / "data", sqlite_store=sqlite_g, coordinator=coord_g)
    try:
        r0_s, r0_e = _et_ts(2026, 11, 8, 18, 0), _et_ts(2026, 11, 9, 17, 0)
        r1_s, r1_e = _et_ts(2026, 11, 9, 18, 0), _et_ts(2026, 11, 10, 17, 0)
        r2_s, r2_e = _et_ts(2026, 11, 10, 18, 0), _et_ts(2026, 11, 11, 17, 0)
        now_g = _et_ts(2026, 11, 11, 21, 5)
        await sqlite_g.add_startup_pending_fences(
            key_1d,
            [
                (r0_s, r0_e, "omitted_tail"),
                (r1_s, r1_e, "omitted_tail"),
                (r2_s, r2_e, "omitted_tail"),
            ],
        )
        rest_g = _Configurable1dRestStub(
            bars_1d_by_day_open={r2_s: [_wire_bar(_midnight_utc_for_globex_day(r2_s, r2_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_g, sqlite_g, _, _ = await _make_service(
                dir_g,
                client,
                contracts=[CID_MYM],
                now_utc=now_g,
                rest=rest_g,
                coord=coord_g,
                sqlite=sqlite_g,
                parquet=parquet_g,
            )
            cs_g = svc_g._contracts[CID_MYM]
            # Pass 1 tries r0, r1 (both fail) and advances rr_cursor past r1.
            await svc_g._heal_fenced_1d_via_rest_for_contract(
                cs_g,
                eff_now=now_g,
                expected_gen=svc_g._generation,
                expected_contract_gen=cs_g.generation,
            )
            assert cs_g.barrier_1d_rr_cursor == r1_e
            # Simulate cooldown expiry; pass 2 starts at r2 and heals it instead of starving.
            cs_g.derived_15m_barrier_cooldowns.clear()
            res_g2 = await svc_g._heal_fenced_1d_via_rest_for_contract(
                cs_g,
                eff_now=now_g,
                expected_gen=svc_g._generation,
                expected_contract_gen=cs_g.generation,
            )
            assert res_g2.healed_buckets == 1
            cov_g = await sqlite_g.get_coverage_intervals(key_1d)
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= r2_s and iv.end_ts >= r2_e
                for iv in cov_g
            )
    finally:
        sqlite_g.close()

    # (h) _finalize_healed_1d_unit rejects stale generation before mutating c_state.
    dir_h = tmp_path / "stale_finalize"
    dir_h.mkdir()
    coord_h = _StoragePublicationCoordinator()
    sqlite_h = SqliteStore(dir_h / "meta.db", coordinator=coord_h)
    sqlite_h.initialize()
    parquet_h = ParquetStore(dir_h / "data", sqlite_store=sqlite_h, coordinator=coord_h)
    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_h, sqlite_h, _, _ = await _make_service(
                dir_h,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=_Configurable1dRestStub(),
                coord=coord_h,
                sqlite=sqlite_h,
                parquet=parquet_h,
            )
            cs_h = svc_h._contracts[CID_MYM]
            before_seq = cs_h.coverage_heal_seq
            from app.services.live_feed_service import _StaleGenerationAbort

            with pytest.raises(_StaleGenerationAbort):
                await svc_h._finalize_healed_1d_unit(
                    c_state=cs_h,
                    key_1d=key_1d,
                    unit_buckets=[(d0_s, d0_e)],
                    expected_gen=svc_h._generation - 1,
                    expected_contract_gen=cs_h.generation,
                )
            assert cs_h.coverage_heal_seq == before_seq
    finally:
        sqlite_h.close()

    # (i) _run_bounded_abandoned_repairs_for_contract skips 1d rows overlapping direct journal.
    dir_i = tmp_path / "abandoned_skip_direct"
    dir_i.mkdir()
    coord_i = _StoragePublicationCoordinator()
    sqlite_i = SqliteStore(dir_i / "meta.db", coordinator=coord_i)
    sqlite_i.initialize()
    parquet_i = ParquetStore(dir_i / "data", sqlite_store=sqlite_i, coordinator=coord_i)
    try:
        await sqlite_i.record_coverage(
            key_1d, d0_s, d0_e, status="CORRUPTED", repair_reason="quarantine"
        )
        rest_i = _Configurable1dRestStub(
            bars_1d_by_day_open={d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e))]}
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_i, sqlite_i, _, _ = await _make_service(
                dir_i,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_i,
                coord=coord_i,
                sqlite=sqlite_i,
                parquet=parquet_i,
            )
            cs_i = svc_i._contracts[CID_MYM]
            with svc_i._journal_io_lock:
                svc_i._journal_entries["defer-1d"] = {
                    "provider": "topstepx",
                    "live_mode": False,
                    "contract_id": CID_MYM,
                    "timeframe": "1d",
                    "kind": "close_intent",
                    "interval_start": d0_s,
                    "interval_end": d0_e,
                    "entry_seq": 1,
                }
            await svc_i._run_bounded_abandoned_repairs_for_contract(
                cs_i,
                eff_now=t_now,
                expected_gen=svc_i._generation,
                expected_contract_gen=cs_i.generation,
            )
            assert not rest_i.calls_1d
    finally:
        sqlite_i.close()

    # (j) Eligible direct 1d journal intent reclaims abandoned_repair_reclaimed cleanly.
    dir_j = tmp_path / "direct_reclaim"
    dir_j.mkdir()
    coord_j = _StoragePublicationCoordinator()
    sqlite_j = SqliteStore(dir_j / "meta.db", coordinator=coord_j)
    sqlite_j.initialize()
    parquet_j = ParquetStore(dir_j / "data", sqlite_store=sqlite_j, coordinator=coord_j)
    try:
        gap_s_j, gap_e_j = d0_s + 10 * 60, d0_s + 13 * 60
        await _seed_intraday_baseline(
            sqlite=sqlite_j,
            parquet=parquet_j,
            cid=CID_MYM,
            start_ts=d0_s,
            end_ts=_et_ts(2026, 11, 10, 21, 0, 0),
            gap_start=gap_s_j,
            gap_end=gap_e_j,
            now_utc=t_now,
        )
        await sqlite_j.record_coverage(
            key_1d, d0_s, d0_e, status="CORRUPTED", repair_reason="abandoned_repair_reclaimed"
        )
        await sqlite_j.add_startup_pending_fences(
            key_1d, [(d0_s, d0_e, "journal_close_intent")]
        )
        rest_j = _Configurable1dRestStub(
            omit_1m_minutes={gap_s_j, gap_s_j + 60, gap_s_j + 120},
            bars_1d_by_day_open={
                d0_s: [_wire_bar(_midnight_utc_for_globex_day(d0_s, d0_e), o=0.651, c=0.654)]
            },
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_j, sqlite_j, _, _ = await _make_service(
                dir_j,
                client,
                contracts=[CID_MYM],
                now_utc=t_now,
                rest=rest_j,
                coord=coord_j,
                sqlite=sqlite_j,
                parquet=parquet_j,
            )
            cs_j = svc_j._contracts[CID_MYM]
            await svc_j._journal_merge_batch_entries(
                [(key_1d, d0_s, d0_e, _ROOT_MYM, svc_j._generation, cs_j.generation)],
                kind="close_intent",
            )
            svc_j._dirty_startup_active = True
            await _run_recovery_mode(svc_j, CID_MYM, "scoped", t_now)
            assert not svc_j._journal_entries_for_stream(key_1d)
            assert not await sqlite_j.get_startup_pending_fences(key=key_1d)
            cov_j = await sqlite_j.get_coverage_intervals(key_1d)
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= d0_s and iv.end_ts >= d0_e
                for iv in cov_j
            )
            assert cs_j.state == "LIVE"
    finally:
        sqlite_j.close()

    # (k) Bucket 1 valid + Bucket 2 HTTP 429: commits Bucket 1 before re-raising 429.
    dir_k = tmp_path / "partial_429"
    dir_k.mkdir()
    coord_k = _StoragePublicationCoordinator()
    sqlite_k = SqliteStore(dir_k / "meta.db", coordinator=coord_k)
    sqlite_k.initialize()
    parquet_k = ParquetStore(dir_k / "data", sqlite_store=sqlite_k, coordinator=coord_k)
    try:
        k0_s, k0_e = _et_ts(2026, 11, 8, 18, 0), _et_ts(2026, 11, 9, 17, 0)
        k1_s, k1_e = _et_ts(2026, 11, 10, 18, 0), _et_ts(2026, 11, 11, 17, 0)
        now_k = _et_ts(2026, 11, 11, 21, 5)
        await sqlite_k.add_startup_pending_fences(
            key_1d, [(k0_s, k0_e, "omitted_tail"), (k1_s, k1_e, "omitted_tail")]
        )

        def _raise_429_on_second(_cid: str, s_ts: int, _e_ts: int) -> None:
            if s_ts == k1_s:
                raise UpstreamHTTPError("rate limited", 429)

        rest_k = _Configurable1dRestStub(
            bars_1d_by_day_open={
                k0_s: [_wire_bar(_midnight_utc_for_globex_day(k0_s, k0_e), o=0.650, c=0.652)]
            },
            on_1d_call=_raise_429_on_second,
        )
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            svc_k, sqlite_k, _, _ = await _make_service(
                dir_k,
                client,
                contracts=[CID_MYM],
                now_utc=now_k,
                rest=rest_k,
                coord=coord_k,
                sqlite=sqlite_k,
                parquet=parquet_k,
            )
            cs_k = svc_k._contracts[CID_MYM]
            with pytest.raises(UpstreamHTTPError) as exc_k:
                await svc_k._heal_fenced_1d_via_rest_for_contract(
                    cs_k,
                    eff_now=now_k,
                    expected_gen=svc_k._generation,
                    expected_contract_gen=cs_k.generation,
                )
            assert exc_k.value.status_code == 429
            cov_k = await sqlite_k.get_coverage_intervals(key_1d)
            assert any(
                iv.status == "COMPLETE" and iv.start_ts <= k0_s and iv.end_ts >= k0_e
                for iv in cov_k
            )
            rem_k = await sqlite_k.get_startup_pending_fences(key=key_1d)
            assert [(f.start_ts, f.end_ts) for f in rem_k] == [(k1_s, k1_e)]
    finally:
        sqlite_k.close()
