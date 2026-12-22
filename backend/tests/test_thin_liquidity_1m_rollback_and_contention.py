"""Contention budget and offline baseline rollback tests for TP-20261222-01 (T13).

Verifies:
1. Slow/blocked SQLite watermark write overlapping real scoped & global overflow routing
   terminates cleanly without deadlock or lock-order cycle within a strict responsiveness budget.
2. Copying candidate-written SQLite + Parquet state (advanced watermarks, Tier 2 PROVIDER_GAP,
   retained local Parquet bar, protected startup fence) and executing the ACTUAL baseline
   commit 1f1734e5b7e5e14c9d109910add24253d75de55d live_feed_service.py / sqlite_store.py
   recovers conservatively under the 900s rule with zero schema/data errors.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import shutil
import sys
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest

from app.config import Settings
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.publication import _StoragePublicationCoordinator
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import PaginatedBarsResult

CID_BP6 = "CON.F.US.BP6.H27"
BASE_SHA = "1f1734e5b7e5e14c9d109910add24253d75de55d"
REPO_ROOT = Path(__file__).resolve().parents[2]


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
        step = 60 if timeframe == "1m" else 300
        raw: list[dict[str, Any]] = []
        t = (start_ts // step) * step
        if t < start_ts:
            t += step
        while t < end_ts:
            if t not in self.omit_ts:
                px = 1.25
                raw.append(
                    {
                        "t": datetime.fromtimestamp(t, tz=UTC).isoformat().replace("+00:00", "Z"),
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
            truncated=False,
            provider_gap=False,
            earliest_bar_time=(start_ts if raw else None),
            latest_bar_time=(end_ts - step if raw else None),
        )


def _make_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"success": True, "token": "jwt-t13-rollback"})
    )


async def _load_module_from_git(rel_path: str, tmp_dir: Path, mod_name: str) -> Any:
    git_bin = shutil.which("git")
    assert git_bin is not None
    proc = await asyncio.create_subprocess_exec(
        git_bin,
        "-C",
        str(REPO_ROOT),
        "show",
        f"{BASE_SHA}:{rel_path}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    assert proc.returncode == 0, stderr.decode("utf-8", errors="replace")
    code = stdout.decode("utf-8")
    out_path = tmp_dir / f"{mod_name}.py"
    out_path.write_text(code, encoding="utf-8")
    spec = importlib.util.spec_from_file_location(mod_name, out_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.modules.pop(mod_name, None)
    return mod


async def _wait_contract_recovery(svc: Any, cid: str) -> None:
    c_state = svc._contracts[cid]
    if c_state.recovery_task is not None:
        await c_state.recovery_task


@pytest.mark.asyncio
async def test_contention_budget_and_offline_baseline_rollback(tmp_path: Path) -> None:
    """Contract: (1) Overlapping slow/blocked SQLite watermark write with real scoped &
    global overflow routing completes with zero deadlock and stays within responsiveness
    budget; (2) Actual baseline commit 1f1734e5b7e5e14c9d109910add24253d75de55d loaded
    via git show against copied candidate SQLite+Parquet state recovers conservatively
    under the 900s rule with zero schema/data errors and preserved Parquet/fences.

    Defect caught: Lock-order inversion/deadlock under slow SQLite I/O + overflow, or
    schema/data incompatibility preventing clean rollback to the pre-fix baseline.
    """
    t0 = int(datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC).timestamp())
    gap_ts = t0 + 10 * 60
    key_1m = StorageDatasetKey("topstepx", False, CID_BP6, "1m")
    key_5m = StorageDatasetKey("topstepx", False, CID_BP6, "5m")

    # Part 1: Contention budget under slow SQLite watermark write + real scoped/global overflow
    cand_dir = tmp_path / "candidate_state"
    wall = [t0 + 13 * 60 + 5]
    mono = [100.0]
    settings = Settings(
        data_dir=cand_dir / "data",
        signalr_enabled=True,
        per_contract_recovery_enabled=True,
    )
    sqlite = SqliteStore(cand_dir / "meta.db")
    sqlite.initialize()
    coord = _StoragePublicationCoordinator()
    parquet = ParquetStore(settings.data_dir, sqlite_store=sqlite, coordinator=coord)
    hub = _ConnectedStubHub([CID_BP6])
    rest = _FakeRestClient(t0)
    rest.omit_ts = {gap_ts}
    await parquet.upsert_bars(
        key_1m,
        [
            OHLCVBar(
                time=t0 + m * 60,
                open=1.25,
                high=1.251,
                low=1.249,
                close=1.25,
                volume=10.0,
                is_closed=True,
            )
            for m in range(10)
        ]
        + [
            OHLCVBar(
                time=gap_ts,
                open=999.0,
                high=999.5,
                low=998.5,
                close=999.0,
                volume=777.0,
                is_closed=True,
            )
        ],
    )
    await sqlite.upsert_watermark(key_1m, t0 + 9 * 60, force=True)
    await sqlite.upsert_watermark(key_5m, t0 + 5 * 60, force=True)

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-contention")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, rest),
                parquet,
                sqlite,
                broadcaster=WsBroadcaster(),
                signalr_hub=cast(Any, hub),
                coordinator=coord,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: wall[0],
                monotonic_clock=lambda: mono[0],
                degraded_retry_interval_sec=15.0,
            )
            await svc.set_active_contracts([(CID_BP6, "6B")], live_mode=False)
            c = svc._contracts[CID_BP6]

            # Pass 1 & Pass 2 -> candidate writes Tier 2 PROVIDER_GAP & advances wm to 06:12
            svc._launch_contract_recovery(c, reason="cand_p1")
            await _wait_contract_recovery(svc, CID_BP6)
            mono[0] = 115.0
            await svc.run_watchdog_tick()
            await _wait_contract_recovery(svc, CID_BP6)
            assert c.state == "LIVE"
            wm_cand = await sqlite.get_watermark(key_1m)
            assert wm_cand is not None and wm_cand.last_closed_bar_time == t0 + 12 * 60

            # Slow/blocked SQLite write contention test holding BOTH sqlite._lock AND
            # c.interior_lineage_lock via a real commit_guard_cm while real scoped & global
            # overflow routing executes concurrently.
            slow_delay_sec = 0.05
            both_locks_held = threading.Event()
            release_write = threading.Event()

            @contextlib.contextmanager
            def _slow_commit_guard_cm() -> Iterator[bool]:
                with c.interior_lineage_lock:
                    both_locks_held.set()
                    release_write.wait(timeout=0.5)
                    yield True

            t_start = time.monotonic()
            loop = asyncio.get_running_loop()
            wm_task = loop.run_in_executor(
                None,
                lambda: sqlite._upsert_watermark_sync(
                    key_1m, t0 + 12 * 60, commit_guard_cm=_slow_commit_guard_cm
                ),
            )
            assert await loop.run_in_executor(None, both_locks_held.wait, 2.0)
            assert c.interior_lineage_lock.acquire(blocking=False) is False
            ovf_threads = [
                threading.Thread(
                    target=lambda: svc._record_contract_recovery_overflow(c, eff_now=wall[0]),
                    daemon=True,
                ),
                threading.Thread(
                    target=lambda: svc._record_recovery_overflow(c, eff_now=wall[0]),
                    daemon=True,
                ),
            ]
            for th in ovf_threads:
                th.start()
            await asyncio.sleep(slow_delay_sec)
            release_write.set()
            await wm_task
            for th in ovf_threads:
                th.join(timeout=2.0)
                assert not th.is_alive()
            elapsed = time.monotonic() - t_start
            assert elapsed < 3.0
            assert c.interior_lineage_lock.acquire(blocking=False)
            c.interior_lineage_lock.release()

            # Add a protected durable fence before copying state for rollback
            await sqlite.add_startup_pending_fences(
                key_5m, [(t0 + 10 * 60, t0 + 15 * 60, "rollback_protected_fence")]
            )
            await svc.stop()
    finally:
        sqlite.close()

    # Part 2 (T13): Offline Baseline Rollback against copied candidate state
    rollback_dir = tmp_path / "rollback_copy"
    shutil.copytree(cand_dir, rollback_dir)
    mod_dir = tmp_path / "baseline_mods"
    mod_dir.mkdir()
    base_sqlite_mod = await _load_module_from_git(
        "backend/app/storage/sqlite_store.py", mod_dir, "_baseline_sqlite_store_t13"
    )
    base_feed_mod = await _load_module_from_git(
        "backend/app/services/live_feed_service.py", mod_dir, "_baseline_live_feed_service_t13"
    )

    base_sqlite = base_sqlite_mod.SqliteStore(rollback_dir / "meta.db")
    base_sqlite.initialize()
    rb_settings = Settings(
        data_dir=rollback_dir / "data",
        signalr_enabled=True,
        per_contract_recovery_enabled=True,
    )
    rb_coord = _StoragePublicationCoordinator()
    rb_parquet = ParquetStore(rb_settings.data_dir, sqlite_store=base_sqlite, coordinator=rb_coord)
    rb_hub = _ConnectedStubHub([CID_BP6])
    rb_rest = _FakeRestClient(t0)
    rb_rest.omit_ts = {gap_ts}

    try:
        async with httpx.AsyncClient(transport=_make_auth_transport()) as client:
            auth = TopstepAuthService(rb_settings, client)
            await auth.login("alice", "key-rollback")
            rb_svc = base_feed_mod.LiveFeedService(
                rb_settings,
                auth,
                cast(Any, rb_rest),
                rb_parquet,
                base_sqlite,
                broadcaster=WsBroadcaster(),
                signalr_hub=cast(Any, rb_hub),
                coordinator=rb_coord,
                recovery_timeframes=("1m", "5m"),
                scanner_enabled=False,
                clock=lambda: t0 + 13 * 60 + 5,
                monotonic_clock=lambda: 200.0,
                degraded_retry_interval_sec=15.0,
            )
            await rb_svc.set_active_contracts([(CID_BP6, "6B")], live_mode=False)
            rb_c = rb_svc._contracts[CID_BP6]

            # Under baseline 900s rule, gap_ts=06:10 is recent -> stays DEGRADED, zero errors
            rb_svc._launch_contract_recovery(rb_c, reason="rollback_recent_check")
            await _wait_contract_recovery(rb_svc, CID_BP6)
            assert rb_c.state == "DEGRADED"

            # Disk Parquet bar and durable fence are both preserved intact
            disk_rb = await rb_parquet.read_bars(
                key_1m, start_ts=gap_ts, end_ts=gap_ts, include_provisional=False
            )
            assert len(disk_rb) == 1 and disk_rb[0].close == 999.0
            fences_rb = await base_sqlite.get_startup_pending_fences(key=key_5m)
            assert len(fences_rb) == 1
            await rb_svc.stop()
    finally:
        base_sqlite.close()
