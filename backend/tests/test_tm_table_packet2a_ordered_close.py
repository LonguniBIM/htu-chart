"""Value-first tests for Checkpoint 2A: Ordered Close & Durable-Persist Outward Hold (DR-004)."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest

from app.agent.context_service import ChartContextService, DataQualityError
from app.config import Settings
from app.engine.bar_aggregator import AggregatedBarEvent, BarAggregator, NormalizedTick
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
)
from app.main import create_app
from app.services.command_service import CommandService
from app.services.live_feed_service import LiveFeedService
from app.services.ws_broadcaster import WsBroadcaster
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import SqliteStore
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import TopstepRestClient
from app.topstep.signalr_hub import (
    SIGNALR_RECORD_SEPARATOR,
    SignalRMarketHub,
    SignalRTickEvent,
)

CID_MES = "CON.F.US.MES.Z26"


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


class _StubHub:
    def __init__(self, *, connected: bool = True) -> None:
        self.is_connected = connected
        self.contracts: list[str] = []
        self.live_mode = False
        self.last_event_monotonic: float | None = 100.0
        self.has_pending_subscriptions = False
        self.cooldown_remaining_sec = 0.0
        self.hub_paused = False
        self.pause_reason: str | None = None
        self.last_disconnect_code: str | None = None
        self.transport_unverified = False
        self.connected_token_digest: str | None = None
        self._on_event: Any = None

    def set_lifecycle_callbacks(self, **_kwargs: Any) -> None:
        return None

    async def update_contracts(self, contracts: list[str], *, live_mode: bool) -> None:
        self.contracts = list(contracts)
        self.live_mode = live_mode

    def has_pending_subscription(self, _cid: str) -> bool:
        return False

    def start(self) -> None:
        self.is_connected = True

    async def stop(self) -> None:
        self.is_connected = False

    async def trigger_reconnect(self) -> None:
        return None


class _MockSignalRTransport:
    """In-memory SignalR WebSocket transport speaking 0x1e-delimited JSON frames."""

    def __init__(self) -> None:
        self.incoming: asyncio.Queue[str | Exception] = asyncio.Queue()
        self.closed = False

    async def send(self, data: str) -> None:
        for chunk in data.split(SIGNALR_RECORD_SEPARATOR):
            if chunk.strip():
                frame = json.loads(chunk)
                if frame.get("protocol") == "json":
                    await self.incoming.put("{}" + SIGNALR_RECORD_SEPARATOR)
                elif (
                    frame.get("target") in {"SubscribeContractQuotes", "SubscribeContractTrades"}
                    and frame.get("invocationId") is not None
                ):
                    comp = {"type": 3, "invocationId": frame["invocationId"]}
                    await self.incoming.put(json.dumps(comp) + SIGNALR_RECORD_SEPARATOR)

    async def recv(self) -> str:
        item = await self.incoming.get()
        if isinstance(item, Exception):
            raise item
        return item

    async def close(self) -> None:
        self.closed = True
        await self.incoming.put(ConnectionError("mock socket closed"))


def _bar_wire_payload(bars: list[OHLCVBar]) -> list[dict[str, Any]]:
    return [
        {
            "t": datetime.fromtimestamp(b.time, tz=NY_TZ).isoformat(),
            "o": b.open,
            "h": b.high,
            "l": b.low,
            "c": b.close,
            "v": b.volume,
        }
        for b in bars
    ]


def test_positive_skew_does_not_force_grace_and_late_tick_updates_cleanly() -> None:
    """Contract: Positive-skew tick (+59s <= 300s) buffers in _pending_future_bars (cap 6)
    without prematurely forcing _grace_open_bars; late ticks update grace bars with 0 stale buckets.

    Defect caught: Single-successor rollover or early force-close on positive-skew ticks,
    causing false stale_local_bucket gaps and dropped late ticks before deadline.
    """
    agg = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    t_1816 = _et_ts(2026, 11, 10, 18, 16, 0)

    r_open = agg.process_tick(
        NormalizedTick(CID_MES, False, t_1814 + 30, 5950.0, 2.0),
        now_utc=t_1814 + 30,
    )
    assert r_open.accepted is True
    assert all(not e.bar.is_closed for e in r_open.events)

    # Boundary crossing at 18:15:00 (< dl=18:15:02) stages 1m@18:14 & 15m@18:00 in grace.
    r_stage = agg.process_tick(
        NormalizedTick(CID_MES, False, t_1815, 5951.0, 3.0),
        now_utc=t_1815,
    )
    assert r_stage.accepted is True
    assert [e for e in r_stage.events if e.bar.is_closed] == []
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    assert agg.has_grace_open_bar(CID_MES, False, "15m") is True

    # Positive-skew tick at wall=18:15:01 with ts=18:16:00 (+59s <= 300s):
    # MUST NOT force-close 1m@18:14 or 15m@18:00; 1m@18:16 buffers in _pending_future_bars.
    r_skew = agg.process_tick(
        NormalizedTick(CID_MES, False, t_1816, 5953.0, 4.0),
        now_utc=t_1815 + 1,
    )
    assert r_skew.accepted is True
    assert r_skew.stale_local_buckets == ()
    assert [e for e in r_skew.events if e.bar.is_closed] == []
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    assert agg.has_grace_open_bar(CID_MES, False, "15m") is True
    m1_key = (CID_MES, False, "1m")
    assert set(agg._pending_future_bars[m1_key].keys()) == {t_1816}
    open_1m = agg.get_open_bar(CID_MES, False, "1m")
    open_15m = agg.get_open_bar(CID_MES, False, "15m")
    assert open_1m is not None and open_1m.time == t_1815
    assert open_15m is not None and open_15m.time == t_1815 and open_15m.high == 5953.0

    # Late tick ts=18:14:59 at wall=18:15:01.5 updates BOTH grace bars with 0 stale_local_buckets.
    r_late = agg.process_tick(
        NormalizedTick(CID_MES, False, t_1814 + 59.5, 5948.5, 5.0),
        now_utc=t_1815 + 1,
    )
    assert r_late.accepted is True
    assert r_late.stale_local_buckets == ()
    assert [e for e in r_late.events if e.bar.is_closed] == []
    assert agg._grace_open_bars[m1_key].bar.low == 5948.5
    assert agg._grace_open_bars[m1_key].bar.close == 5948.5
    assert agg._grace_open_bars[m1_key].bar.volume == 7.0
    m15_key = (CID_MES, False, "15m")
    assert agg._grace_open_bars[m15_key].bar.time == t_1800
    assert agg._grace_open_bars[m15_key].bar.low == 5948.5
    assert agg._grace_open_bars[m15_key].bar.volume == 7.0

    # Fill _pending_future_bars up to max depth 6 within +300s skew and verify 7th is rejected
    # without forcing early close on grace/open bars.
    agg_cap = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=240)
    agg_cap.process_tick(
        NormalizedTick(CID_MES, False, t_1814 + 10, 100.0, 1.0),
        now_utc=t_1814 + 10,
    )
    agg_cap.process_tick(
        NormalizedTick(CID_MES, False, t_1815, 101.0, 1.0),
        now_utc=t_1815 + 5,
    )
    # grace=(1m@18:14, 15m@18:00) with dl=18:15+240, open=(1m@18:15, 15m@18:15).
    # At wall=18:15+190 (< dl=18:15+240), max_ts=18:15+490; steps 1..6 cover 18:16..18:21.
    for step in range(1, 7):
        res_f = agg_cap.process_tick(
            NormalizedTick(CID_MES, False, t_1815 + (step * 60), 100.0 + step, 1.0),
            now_utc=t_1815 + 190,
        )
        assert res_f.accepted is True
    assert len(agg_cap._pending_future_bars[(CID_MES, False, "1m")]) == 6
    res_excess = agg_cap.process_tick(
        NormalizedTick(CID_MES, False, t_1815 + (7 * 60), 108.0, 1.0),
        now_utc=t_1815 + 190,
    )
    assert res_excess.accepted is False
    assert res_excess.events == ()
    assert agg_cap.has_grace_open_bar(CID_MES, False, "1m") is True
    assert agg_cap.has_grace_open_bar(CID_MES, False, "15m") is True
    assert len(agg_cap._pending_future_bars[(CID_MES, False, "1m")]) == 6


@pytest.mark.asyncio
async def test_coincident_cme_boundary_persist_ltf_signal_htf_then_release_held_opens(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Coincident closes (1m@18:14 + 15m@18:00 ending 18:15:00 ET) persist LTF-first,
    signal HTF-first, and hold successor 18:15 opens across fast paths until durable persist ack.

    Defect caught: No-close fast path leaking 18:15(open) ahead of 18:14(closed)/18:00(closed),
    or signaling LTF before HTF completes persistence.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    t_1816 = _et_ts(2026, 11, 10, 18, 16, 0)
    clock_ref = [t_1814 + 30]

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    broadcaster = WsBroadcaster()

    ws_delivered: list[tuple[str, int, bool, float]] = []
    orig_publish_bar = broadcaster.publish_bar

    def _spy_publish_bar(evt: AggregatedBarEvent) -> None:
        ws_delivered.append((evt.timeframe, evt.bar.time, evt.bar.is_closed, evt.bar.close))
        orig_publish_bar(evt)

    monkeypatch.setattr(broadcaster, "publish_bar", _spy_publish_bar)

    persist_order: list[tuple[str, int]] = []
    signal_order: list[tuple[str, int]] = []
    m1_upsert_entered = asyncio.Event()
    release_m1_upsert = asyncio.Event()
    gate_closed_upsert = [False]
    orig_upsert = parquet_store.upsert_bars

    async def _gated_upsert(
        key: StorageDatasetKey,
        bars: list[OHLCVBar],
        **kwargs: Any,
    ) -> Any:
        closed_bars = [b for b in bars if b.is_closed]
        if gate_closed_upsert[0] and closed_bars:
            if key.timeframe == "1m" and closed_bars[0].time == t_1814:
                m1_upsert_entered.set()
                await asyncio.wait_for(release_m1_upsert.wait(), timeout=3.0)
            for b in closed_bars:
                persist_order.append((key.timeframe, b.time))
        return await orig_upsert(key, bars, **kwargs)

    monkeypatch.setattr(parquet_store, "upsert_bars", _gated_upsert)

    async def _on_signal(evt: AggregatedBarEvent, _tag: str | None) -> None:
        signal_order.append((evt.timeframe, evt.bar.time))
        # Prove Parquet & SQLite watermark are already durable before signaling!
        key = StorageDatasetKey("topstepx", evt.live_mode, evt.contract_id, evt.timeframe)
        wm = await sqlite_store.get_watermark(key)
        assert wm is not None and wm.last_closed_bar_time >= evt.bar.time
        persisted = await parquet_store.read_bars(
            key, start_ts=evt.bar.time, end_ts=evt.bar.time, include_provisional=False
        )
        assert len(persisted) == 1 and persisted[0].is_closed is True

    try:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-2a-coincident"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2a")
            agg = BarAggregator(
                timeframes=("1m", "15m"),
                late_tick_grace_sec=settings.late_tick_grace_sec,
            )
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                aggregator=agg,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                on_bar_signal=_on_signal,
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                c_state = svc._contracts[CID_MES]
                c_state.state = "LIVE"
                svc._feed_state = "LIVE"

                # Open 1m@18:14 & 15m@18:00
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1814 + 30, 5950.0, 2.0, "GatewayTrade", 1.0)
                )
                await svc.flush_pending_tasks()
                ws_delivered.clear()

                # Boundary crossing at 18:15:00 + skew 18:16:00 + late 18:14:59
                clock_ref[0] = t_1815
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1815, 5952.0, 1.0, "GatewayTrade", 2.0)
                )
                clock_ref[0] = t_1815 + 1
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1816, 5954.0, 1.0, "GatewayTrade", 3.0)
                )
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1814 + 59, 5949.0, 3.0, "GatewayTrade", 4.0)
                )
                # Verify 0 stale_local_buckets and 0 18:15 open events leaked while grace holds.
                assert c_state.state == "LIVE"
                assert c_state.unresolved_gaps == 0
                assert [w for w in ws_delivered if w[1] >= t_1815] == []

                # At wall=18:15:02, watchdog flushes 1m@18:14 & 15m@18:00 while Parquet blocks.
                gate_closed_upsert[0] = True
                clock_ref[0] = t_1815 + 2
                watchdog_task = asyncio.create_task(svc.run_watchdog_tick())
                await asyncio.wait_for(m1_upsert_entered.wait(), timeout=2.0)

                # While Parquet write is held at barrier, send an open 18:15 tick (fast-path probe).
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1815 + 2, 5955.0, 2.0, "GatewayTrade", 5.0)
                )
                assert ws_delivered == [], (
                    f"Held open bars leaked ahead of pending close ack: {ws_delivered}"
                )

                # Release Parquet write barrier and wait for flush completion.
                release_m1_upsert.set()
                await asyncio.wait_for(watchdog_task, timeout=3.0)

                assert [tf for tf, _t in persist_order] == ["1m", "15m"]
                assert [tf for tf, _t in signal_order] == ["15m", "1m"]
                assert [(tf, bt, closed) for tf, bt, closed, _ in ws_delivered] == [
                    ("15m", t_1800, True),
                    ("1m", t_1814, True),
                    ("15m", t_1815, False),
                    ("1m", t_1815, False),
                ]
                assert ws_delivered[-1][3] == 5955.0
                # 15m@18:15 received ts=18:16:00 (5954.0) before ts=18:15:02 (5955.0), so its
                # latest-timestamp close is 5954.0 and its high is 5955.0.
                assert ws_delivered[-2][3] == 5954.0
                open_15m_after = agg.get_open_bar(CID_MES, False, "15m")
                assert open_15m_after is not None and open_15m_after.high == 5955.0
            finally:
                release_m1_upsert.set()
                await svc.stop()
    finally:
        sqlite_store.close()


def test_due_bars_finalize_strictly_ascending_and_promote_earliest_non_due() -> None:
    """Contract: Multi-bar due flush across grace + open + pending_future finalizes due bars in
    strictly ascending bar.time order, promotes earliest non-due bucket to _open_bars, and
    discards incomplete staged bars without advancing _last_closed_times.

    Defect caught: Out-of-order close finalization, stale watermark advancement on incomplete
    staged bars, or leaked _grace_open_bars/_pending_future_bars across recovery/reset.
    """
    agg = BarAggregator(timeframes=("1m",), late_tick_grace_sec=2)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = t_1814 + 60
    t_1816 = t_1814 + 120
    t_1817 = t_1814 + 180

    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 10, 100.0, 1.0), now_utc=t_1814 + 10)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1815 + 10, 101.0, 1.0), now_utc=t_1815)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1816 + 10, 102.0, 1.0), now_utc=t_1815 + 1)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1817 + 10, 103.0, 1.0), now_utc=t_1815 + 1)

    m1_key = (CID_MES, False, "1m")
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    assert set(agg._pending_future_bars[m1_key].keys()) == {t_1816, t_1817}

    # Flush at 18:17:02: dl(18:14)=18:15:02, dl(18:15)=18:16:02, dl(18:16)=18:17:02 are all due;
    # dl(18:17)=18:18:02 is NOT due.
    flushed = agg.flush_closed_bars(now_utc=t_1817 + 2)
    assert [e.bar.time for e in flushed] == [t_1814, t_1815, t_1816]
    assert agg.get_last_closed_time(CID_MES, False, "1m") == t_1816
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is False
    assert m1_key not in agg._pending_future_bars
    open_bar = agg.get_open_bar(CID_MES, False, "1m")
    assert open_bar is not None and open_bar.time == t_1817 and open_bar.open == 103.0

    # Verify incomplete grace/future bars discard to _discarded_incomplete_bars without advancing
    # _last_closed_times, and reset_contract/reconcile_recovery clear staged bars cleanly.
    t_1818 = t_1817 + 60
    agg.process_tick(NormalizedTick(CID_MES, False, t_1818 + 5, 104.0, 1.0), now_utc=t_1818)
    agg.mark_open_bucket_incomplete(CID_MES, False, t_1817 + 10, timeframes=("1m",))
    # At t_1818 + 62 (18:19:02), 18:17 (dl=18:18:02, incomplete) and 18:18 (dl=18:19:02) are due.
    flushed_inc = agg.flush_closed_bars(now_utc=t_1818 + 62)
    assert [e.bar.time for e in flushed_inc] == [t_1818]
    assert agg.pop_discarded_incomplete_bars(contract_id=CID_MES, live_mode=False) == [
        (CID_MES, False, "1m", t_1817)
    ]

    # Verify mark_active_open_bars_incomplete, reset_contract, reconcile_recovery, and
    # reconcile_from_1m_bars cleanly clear/update _grace_open_bars and _pending_future_bars.
    agg.process_tick(NormalizedTick(CID_MES, False, t_1818 + 70, 105.0, 1.0), now_utc=t_1818 + 65)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1818 + 130, 106.0, 1.0), now_utc=t_1818 + 120)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1818 + 190, 107.0, 1.0), now_utc=t_1818 + 121)
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    assert m1_key in agg._pending_future_bars
    agg.mark_active_open_bars_incomplete(CID_MES, False)
    assert agg._grace_open_bars[m1_key].incomplete is True
    assert all(s.incomplete for s in agg._pending_future_bars[m1_key].values())
    agg.reconcile_recovery(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="1m",
        historical_bars=[],
        buffered_ticks=[],
        now_utc=t_1818 + 121,
    )
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    assert m1_key in agg._pending_future_bars
    agg.reconcile_recovery(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="1m",
        historical_bars=[
            OHLCVBar(t_1818 + 180, 105.0, 107.0, 105.0, 107.0, 1.0, is_closed=True)
        ],
        buffered_ticks=[],
        now_utc=t_1818 + 240,
    )
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is False
    assert m1_key not in agg._pending_future_bars
    agg.pop_discarded_incomplete_bars(contract_id=CID_MES, live_mode=False)

    agg.process_tick(NormalizedTick(CID_MES, False, t_1818 + 250, 108.0, 1.0), now_utc=t_1818 + 245)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1818 + 310, 109.0, 1.0), now_utc=t_1818 + 300)
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    agg.reset_contract(CID_MES, False)
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is False
    assert m1_key not in agg._pending_future_bars


@pytest.mark.asyncio
async def test_coincident_persist_failure_marks_all_unacked_corrupted_and_triggers_global_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Persist failure (or queue overflow) on a coincident (1m, 15m) batch awaits
    durable SQLite CORRUPTED for ALL unacked bars, drops held opens, and triggers global recovery.

    Defect caught: Leaving higher-TF intervals unmarked in SQLite, emitting orphaned open bars,
    or failing to heal after restart/recovery when Parquet persist fails.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    clock_ref = [t_1800 - 5]
    db_path = tmp_path / "meta.db"

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(db_path)
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    broadcaster = WsBroadcaster()
    ws_delivered: list[tuple[str, int, bool]] = []
    resync_events: list[str] = []
    orig_pub_bar = broadcaster.publish_bar
    orig_pub_resync = broadcaster.publish_resync_required

    def _spy_pub_bar(evt: AggregatedBarEvent) -> None:
        ws_delivered.append((evt.timeframe, evt.bar.time, evt.bar.is_closed))
        orig_pub_bar(evt)

    def _spy_pub_resync(reason: str, **kwargs: Any) -> None:
        resync_events.append(reason)
        orig_pub_resync(reason, **kwargs)

    monkeypatch.setattr(broadcaster, "publish_bar", _spy_pub_bar)
    monkeypatch.setattr(broadcaster, "publish_resync_required", _spy_pub_resync)

    async def ws_factory(_url: str, _headers: dict[str, str]) -> _MockSignalRTransport:
        return _MockSignalRTransport()

    def _rest_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/Auth/loginKey":
            return httpx.Response(200, json={"success": True, "token": "jwt-2a-fail"})
        if request.url.path == "/api/History/retrieveBars":
            payload = json.loads(request.content.decode("utf-8"))
            unit = int(payload.get("unit", 2))
            unit_num = int(payload.get("unitNumber", 1))
            if unit == 2 and unit_num == 1:
                raw_start = str(payload["startTime"]).replace("Z", "+00:00")
                raw_end = str(payload["endTime"]).replace("Z", "+00:00")
                req_start = int(datetime.fromisoformat(raw_start).timestamp())
                req_end = int(datetime.fromisoformat(raw_end).timestamp())
                cursor = first_bucket_open_at_or_after(req_start, "1m")
                bars_out: list[OHLCVBar] = []
                while cursor + 60 <= req_end:
                    if has_open_session_in_range(cursor, cursor + 60):
                        bars_out.append(
                            OHLCVBar(
                                time=cursor,
                                open=5950.0,
                                high=5952.0,
                                low=5949.0,
                                close=5951.0,
                                volume=2.0,
                                is_closed=True,
                            )
                        )
                    cursor += 60
                return httpx.Response(
                    200, json={"success": True, "bars": _bar_wire_payload(bars_out)}
                )
            return httpx.Response(200, json={"success": True, "bars": []})
        return httpx.Response(404)

    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(_rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-2a-fail")
            rest = TopstepRestClient(settings, auth, client)
            hub = SignalRMarketHub(
                settings,
                auth_service=auth,
                ws_factory=ws_factory,
                contracts=[CID_MES],
            )
            agg_fail = BarAggregator(
                timeframes=("1m", "15m"),
                late_tick_grace_sec=settings.late_tick_grace_sec,
            )
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                aggregator=agg_fail,
                broadcaster=broadcaster,
                signalr_hub=hub,
                recovery_timeframes=("1m", "15m"),
                initial_backfill_bars=15,
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                await svc.start()
                for _ in range(100):
                    if svc.feed_state == "LIVE":
                        break
                    await asyncio.sleep(0.01)
                assert svc.feed_state == "LIVE"
                ws_delivered.clear()
                resync_events.clear()

                # Open 15m@18:00 cleanly at session open, then advance to 1m@18:14 and stage both.
                clock_ref[0] = t_1800 + 10
                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1800 + 10, 5950.0, 2.0, "GatewayTrade", 100.0
                    )
                )
                clock_ref[0] = t_1814 + 30
                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 30, 5951.0, 2.0, "GatewayTrade", 100.0
                    )
                )
                await svc.flush_pending_tasks()
                clock_ref[0] = t_1815
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1815, 5952.0, 1.0, "GatewayTrade", 100.0)
                )
                await svc.flush_pending_tasks()
                ws_delivered.clear()

                # Inject I/O error on live Parquet persist AND temporarily fail recovery REST so
                # we can observe the durable CORRUPTED state before recovery heals.
                orig_upsert = parquet_store.upsert_bars
                fail_live_upsert = [True]

                async def _failing_upsert(
                    key: StorageDatasetKey, bars: list[OHLCVBar], **kwargs: Any
                ) -> Any:
                    if fail_live_upsert[0]:
                        raise OSError("disk write failed on 1m@18:14")
                    return await orig_upsert(key, bars, **kwargs)

                monkeypatch.setattr(parquet_store, "upsert_bars", _failing_upsert)
                recovery_calls = [0]
                orig_start_recovery = svc._start_recovery_task

                def _spy_start_recovery(*args: Any, **kwargs: Any) -> Any:
                    recovery_calls[0] += 1
                    return orig_start_recovery(*args, **kwargs)

                monkeypatch.setattr(svc, "_start_recovery_task", _spy_start_recovery)

                clock_ref[0] = t_1815 + 2
                await svc.run_watchdog_tick()
                await svc.flush_pending_tasks()

                assert recovery_calls[0] >= 1
                assert svc._held_successor_open == {}
                assert svc._pending_close_ack == {}
                assert [w for w in ws_delivered if w[1] == t_1815] == []

                # Verify durable SQLite CORRUPTED for BOTH 1m and 15m across a fresh SqliteStore!
                fresh_sqlite = SqliteStore(db_path)
                fresh_sqlite.initialize()
                try:
                    k_1m = StorageDatasetKey("topstepx", False, CID_MES, "1m")
                    k_15m = StorageDatasetKey("topstepx", False, CID_MES, "15m")
                    iv_1m = await fresh_sqlite.get_coverage_intervals(k_1m)
                    iv_15m = await fresh_sqlite.get_coverage_intervals(k_15m)
                    assert any(
                        iv.status == "CORRUPTED"
                        and iv.start_ts <= t_1814
                        and iv.end_ts >= t_1814 + 60
                        for iv in iv_1m
                    ), f"1m CORRUPTED missing in SQLite: {iv_1m}"
                    assert any(
                        iv.status == "CORRUPTED"
                        and iv.start_ts <= t_1800
                        and iv.end_ts >= t_1815
                        for iv in iv_15m
                    ), f"15m CORRUPTED missing in SQLite: {iv_15m}"
                finally:
                    fresh_sqlite.close()

                # Restore storage and run recovery -> heals both and emits recovery_complete!
                fail_live_upsert[0] = False
                await svc.trigger_recovery(now_utc=t_1815 + 5)
                assert svc.feed_state == "LIVE"
                assert "recovery_complete" in resync_events
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()

    # Verify _live_persist_queue overflow on a coincident close batch also commits CORRUPTED
    # for every unacked bar and clears real live-held opens without publishing them on WS.
    db_ovf = tmp_path / "meta_ovf.db"
    ovf_settings = Settings(
        data_dir=tmp_path / "data_ovf",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=1,
        late_tick_grace_sec=2,
    )
    ovf_sqlite = SqliteStore(db_ovf)
    ovf_sqlite.initialize()
    try:
        ovf_parquet = ParquetStore(ovf_settings.data_dir, sqlite_store=ovf_sqlite)
        ovf_broadcaster = WsBroadcaster()
        ovf_ws_events: list[tuple[str, int, bool]] = []
        orig_ovf_pub = ovf_broadcaster.publish_bar
        monkeypatch.setattr(
            ovf_broadcaster,
            "publish_bar",
            lambda evt: (
                ovf_ws_events.append((evt.timeframe, evt.bar.time, evt.bar.is_closed)),
                orig_ovf_pub(evt),
            )[1],
        )
        ovf_clock = [t_1814 + 30]
        async with httpx.AsyncClient(transport=httpx.MockTransport(_rest_handler)) as client:
            auth = TopstepAuthService(ovf_settings, client)
            await auth.login("alice", "key-ovf")
            rest = TopstepRestClient(ovf_settings, auth, client)
            svc_ovf = LiveFeedService(
                ovf_settings,
                auth,
                rest,
                ovf_parquet,
                ovf_sqlite,
                broadcaster=ovf_broadcaster,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: ovf_clock[0],
            )
            try:
                await svc_ovf.set_active_contracts([CID_MES], live_mode=False)
                svc_ovf._contracts[CID_MES].state = "LIVE"
                svc_ovf._feed_state = "LIVE"
                svc_ovf._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 30, 100.0, 1.0, "GatewayTrade", 100.0
                    ),
                    now_utc=t_1814 + 30,
                )
                ovf_clock[0] = t_1815
                svc_ovf._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1815, 100.5, 1.0, "GatewayTrade", 101.0
                    ),
                    now_utc=t_1815,
                )
                assert (CID_MES, False, "1m") in svc_ovf._held_successor_open
                assert ("1m", t_1815, False) not in ovf_ws_events
                ovf_ws_events.clear()

                b_1m = OHLCVBar(t_1814, 100.0, 101.0, 99.0, 100.5, 5.0, is_closed=True)
                b_15m = OHLCVBar(t_1800, 100.0, 102.0, 98.0, 100.5, 25.0, is_closed=True)
                svc_ovf._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1m, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "15m", b_15m, root_symbol="MES"),
                    ],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc_ovf._generation,
                )
                await svc_ovf.flush_pending_tasks()
                assert svc_ovf.queue_overflow_count >= 1
                assert svc_ovf._held_successor_open == {}
                assert svc_ovf._pending_close_ack == {}
                assert ("1m", t_1815, False) not in ovf_ws_events
                iv_1m = await ovf_sqlite.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                iv_15m = await ovf_sqlite.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "15m")
                )
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1814 for iv in iv_1m)
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1800 for iv in iv_15m)
            finally:
                await svc_ovf.stop()
    finally:
        ovf_sqlite.close()


@pytest.mark.asyncio
async def test_sqlite_corrupt_mark_failure_latches_storage_unhealthy_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When fallback SQLite CORRUPTED write also fails during persist error handling,
    storage_unhealthy latches True, live alerts disable, and ChartContextService raises
    DataQualityError.

    Defect caught: Continuing to serve stale/unverified indicator results or live alerts after
    both Parquet persist and durable SQLite quarantine fail.
    """
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = t_1814 + 60
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        cmd_service = CommandService(sqlite_store)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-unhealthy"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-unhealthy")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                clock=lambda: t_1815 + 2,
            )
            ctx = ChartContextService(
                settings,
                parquet_store=parquet_store,
                sqlite_store=sqlite_store,
                command_service=cmd_service,
                storage_unhealthy_provider=lambda: svc.is_storage_unhealthy,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                assert svc.is_storage_unhealthy is False
                assert svc.is_contract_live_alerts_enabled(CID_MES) is True

                async def _fail_upsert(*_a: Any, **_kw: Any) -> Any:
                    raise OSError("parquet I/O error")

                async def _fail_record_coverage(*_a: Any, **_kw: Any) -> Any:
                    raise RuntimeError("sqlite read-only/corrupt")

                monkeypatch.setattr(parquet_store, "upsert_bars", _fail_upsert)
                monkeypatch.setattr(sqlite_store, "record_coverage", _fail_record_coverage)

                closed_1m = OHLCVBar(t_1814, 100.0, 101.0, 99.0, 100.5, 3.0, is_closed=True)
                await svc._safe_persist_and_signal_events(
                    [AggregatedBarEvent(CID_MES, False, "1m", closed_1m, root_symbol="MES")],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )

                assert svc.is_storage_unhealthy is True
                assert svc.is_contract_live_alerts_enabled(CID_MES) is False

                with pytest.raises(DataQualityError):
                    await ctx.list_indicators(workspace_id="default")
                with pytest.raises(DataQualityError):
                    await ctx.get_mtf_table(workspace_id="default")
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_rollback_late_tick_grace_zero_preserves_legacy_behavior(
    tmp_path: Path,
) -> None:
    """Contract: Setting late_tick_grace_sec=0 restores legacy immediate tick rollover and
    shifted (now_ts - bar_close_flush_grace_sec) watchdog flush without grace staging.

    Defect caught: Breaking instant config rollback via LATE_TICK_GRACE_SEC=0 or wiring
    settings.late_tick_grace_sec incorrectly in create_app/LiveFeedService.
    """
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = t_1814 + 60
    clock_ref = [t_1814 + 10]

    settings_rb = Settings(
        data_dir=tmp_path / "data_rb",
        signalr_enabled=True,
        late_tick_grace_sec=0,
    )
    sqlite_store = SqliteStore(tmp_path / "meta_rb.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings_rb.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-rb"})
            )
        ) as client:
            auth = TopstepAuthService(settings_rb, client)
            await auth.login("alice", "key-rb")
            svc = LiveFeedService(
                settings_rb,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                bar_close_flush_grace_sec=2,
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                assert svc._aggregator.late_tick_grace_sec == 0
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"

                # Legacy immediate rollover on tick crossing 18:15:00
                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 10, 5950.0, 1.0, "GatewayTrade", 100.0
                    )
                )
                clock_ref[0] = t_1815
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1815, 5951.0, 2.0, "GatewayTrade", 100.0)
                )
                await svc.flush_pending_tasks()
                assert svc._aggregator.has_grace_open_bar(CID_MES, False, "1m") is False
                assert svc._aggregator._grace_open_bars == {}
                assert svc._aggregator._pending_future_bars == {}
                assert svc._aggregator.get_last_closed_time(CID_MES, False, "1m") == t_1814

                # Legacy watchdog flush uses now_ts - bar_close_flush_grace_sec:
                # At t_1815 + 61 (now - 2 = t_1815 + 59 < t_1816), 18:15 does NOT flush yet.
                clock_ref[0] = t_1815 + 61
                await svc.run_watchdog_tick()
                assert svc._aggregator.get_last_closed_time(CID_MES, False, "1m") == t_1814

                # At t_1815 + 62 (now - 2 = t_1816), 18:15 flushes cleanly.
                clock_ref[0] = t_1815 + 62
                await svc.run_watchdog_tick()
                assert svc._aggregator.get_last_closed_time(CID_MES, False, "1m") == t_1815
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()

    # Verify create_app wires settings.late_tick_grace_sec (default 2) and storage_unhealthy.
    app_default = create_app(Settings(data_dir=tmp_path / "data_app", signalr_enabled=False))
    async with app_default.router.lifespan_context(app_default):
        assert app_default.state.settings.late_tick_grace_sec == 2
        assert app_default.state.bar_aggregator.late_tick_grace_sec == 2
        assert app_default.state.live_feed_service._late_tick_grace_sec == 2
        app_default.state.live_feed_service._storage_unhealthy = True
        with pytest.raises(DataQualityError):
            await app_default.state.chart_context_service.list_indicators(workspace_id="default")


def test_session_calendar_1d_deadline_and_reconcile_from_1m_bars_clears_staged() -> None:
    """Contract: 1d close deadline uses CME 17:00 ET session close + late_tick_grace_sec (R05),
    and reconcile_from_1m_bars propagates incomplete 1m grace bars and clears HTF staged bars.

    Defect caught: Hardcoding 24h width for 1d deadlines or losing incomplete 1m grace markers
    during HTF rebuild from 1m bars.
    """
    agg = BarAggregator(timeframes=("1m", "15m", "1d"), late_tick_grace_sec=2)
    t_1659 = _et_ts(2026, 11, 10, 16, 59, 0)
    t_1700 = _et_ts(2026, 11, 10, 17, 0, 0)
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)

    agg.process_tick(NormalizedTick(CID_MES, False, t_1659 + 10, 5950.0, 1.0), now_utc=t_1659 + 10)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1800 + 5, 5955.0, 1.0), now_utc=t_1800 + 5)

    # At 18:00:05 (>= 17:00:02), Nov 10 1d session (ending 17:00 ET) already closed!
    # Stage a fresh 1m@18:00 & 15m@18:00 into grace/future at 18:15:00, mark 1m@18:00 incomplete,
    # and verify reconcile_from_1m_bars clears HTF staged bars and flags open HTF incomplete.
    agg2 = BarAggregator(timeframes=("1m", "15m", "1d"), late_tick_grace_sec=2)
    agg2.process_tick(NormalizedTick(CID_MES, False, t_1659 + 10, 5950.0, 1.0), now_utc=t_1659 + 10)
    # 17:00:01 (< 17:00:02 deadline) does NOT close 1d yet.
    assert agg2.flush_closed_bars(now_utc=t_1700 + 1) == []
    # 17:00:02 (== 17:00:00 + 2s grace) closes 1d cleanly at CME 17:00 ET session end!
    flushed_1d = agg2.flush_closed_bars(now_utc=t_1700 + 2)
    assert any(e.timeframe == "1d" and e.bar.is_closed for e in flushed_1d)

    agg2.process_tick(
        NormalizedTick(CID_MES, False, t_1800 + (14 * 60) + 10, 5955.0, 1.0),
        now_utc=t_1800 + (14 * 60) + 10,
    )
    agg2.process_tick(
        NormalizedTick(CID_MES, False, t_1800 + (15 * 60), 5958.0, 1.0),
        now_utc=t_1800 + (15 * 60),
    )
    agg2.mark_open_bucket_incomplete(
        CID_MES, False, t_1800 + (14 * 60) + 10, timeframes=("1m",)
    )
    assert agg2._grace_open_bars[(CID_MES, False, "1m")].incomplete is True
    assert agg2.has_grace_open_bar(CID_MES, False, "15m") is True
    recon_15m = agg2.reconcile_from_1m_bars(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="15m",
        closed_1m_bars=[],
        open_1m_bar=None,
        now_utc=t_1800 + (15 * 60) + 2,
    )
    assert recon_15m.timeframe == "15m"
    assert agg2.has_grace_open_bar(CID_MES, False, "15m") is False
    assert (CID_MES, False, "15m") not in agg2._pending_future_bars
    assert (CID_MES, False, "15m") in agg2._incomplete_open_buckets
    assert t_1800 in agg2._incomplete_open_buckets[(CID_MES, False, "15m")]


def test_p1_01_earliest_future_bucket_second_tick_merges_without_duplicate() -> None:
    """Contract: When _grace_open_bars is empty and a tick arrives matching
    min(_pending_future_bars), that buffered bucket promotes into _open_bars and merges OHLCV
    without leaving a duplicate entry in _pending_future_bars.

    Defect caught (P1-01): Checking `min(future_map) < bucket_ts` instead of `<=`, which created
    a duplicate _open_bars bar and let the stale _pending_future_bars entry overwrite it later.
    """
    agg = BarAggregator(timeframes=("1m",), late_tick_grace_sec=2)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = t_1814 + 60
    t_1816 = t_1814 + 120
    m1_key = (CID_MES, False, "1m")

    agg.process_tick(
        NormalizedTick(CID_MES, False, t_1814 + 10, 100.0, 1.0), now_utc=t_1814 + 10
    )
    agg.process_tick(NormalizedTick(CID_MES, False, t_1815, 101.0, 2.0), now_utc=t_1815)
    agg.process_tick(
        NormalizedTick(CID_MES, False, t_1816 + 1, 102.0, 3.0), now_utc=t_1815 + 1
    )
    agg.process_tick(
        NormalizedTick(CID_MES, False, t_1816 + 2, 105.0, 1.0), now_utc=t_1815 + 1
    )
    assert agg._pending_future_bars[m1_key][t_1816].bar.high == 105.0
    assert agg._pending_future_bars[m1_key][t_1816].bar.volume == 4.0

    # Flush 18:14 at 18:15:02 -> grace empty, open=18:15, future={18:16}.
    flushed_1814 = agg.flush_closed_bars(now_utc=t_1815 + 2)
    assert [e.bar.time for e in flushed_1814] == [t_1814]
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is False

    # Tick at 18:15:03 for 18:16 (== min(future_map)): must promote & merge with prior 18:16 OHLCV.
    res_merge = agg.process_tick(
        NormalizedTick(CID_MES, False, t_1816 + 5, 99.0, 5.0),
        now_utc=t_1815 + 3,
    )
    assert res_merge.accepted is True
    assert m1_key not in agg._pending_future_bars
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    open_1816 = agg.get_open_bar(CID_MES, False, "1m")
    assert open_1816 is not None
    assert open_1816.time == t_1816
    assert open_1816.open == 102.0
    assert open_1816.high == 105.0
    assert open_1816.low == 99.0
    assert open_1816.close == 99.0
    assert open_1816.volume == 9.0

    flushed_rest = agg.flush_closed_bars(now_utc=t_1816 + 62)
    assert [e.bar.time for e in flushed_rest] == [t_1815, t_1816]
    assert flushed_rest[1].bar.volume == 9.0
    assert flushed_rest[1].bar.open == 102.0
    assert flushed_rest[1].bar.high == 105.0


class _RecordingWsTransport:
    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []

    async def send_json(self, data: Any) -> None:
        if isinstance(data, dict):
            self.messages.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        return None


@pytest.mark.asyncio
async def test_p1_02_late_watchdog_closing_two_bars_discards_stale_held_open(
    tmp_path: Path,
) -> None:
    """Contract: When a late watchdog pass closes both 18:14 and 18:15 in one flush with no new
    open bar, any held 18:15(open) in _held_successor_open is discarded and never emitted to WS
    after 18:15(closed).

    Defect caught (P1-02/P2-04): Releasing held 18:15(open) onto WsBroadcaster after 18:15(closed)
    was already published.
    """
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = t_1814 + 60
    clock_ref = [t_1814 + 10]

    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster(supported_timeframes=("1m",))
        ws_transport = _RecordingWsTransport()
        session = broadcaster.register(ws_transport, client_id="ws-p1-02")
        broadcaster.subscribe(session.client_id, CID_MES, "1m")

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-02"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-02")
            agg = BarAggregator(timeframes=("1m",), late_tick_grace_sec=2)
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                aggregator=agg,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"

                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 10, 5950.0, 1.0, "GatewayTrade", 100.0
                    )
                )
                clock_ref[0] = t_1815
                svc.handle_hub_event(
                    SignalRTickEvent(CID_MES, False, t_1815, 5951.0, 2.0, "GatewayTrade", 100.0)
                )
                await svc.flush_pending_tasks()
                await asyncio.sleep(0.02)
                assert (CID_MES, False, "1m") in svc._held_successor_open
                ws_transport.messages.clear()

                # Jump directly to 18:16:02 -> closes BOTH 18:14 and 18:15 in one watchdog pass.
                clock_ref[0] = t_1815 + 62
                await svc.run_watchdog_tick()
                await asyncio.sleep(0.05)

                bar_msgs = [
                    (m["bar"]["time"], m["bar"]["is_closed"])
                    for m in ws_transport.messages
                    if m.get("type") == "bar_update"
                ]
                assert bar_msgs == [(t_1814, True), (t_1815, True)]
                assert svc._held_successor_open == {}
            finally:
                await broadcaster.close_all()
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_p2_02_mid_corrupted_commit_cancellation_still_marks_all_tfs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Cancelling a task mid-loop during multi-TF CORRUPTED commits still durably
    marks every unacked timeframe (1m and 15m) CORRUPTED in SQLite before raising CancelledError.

    Defect caught (P2-02): Unshielded multi-TF CORRUPTED loop aborting after marking 1m and
    leaving 15m unmarked in SQLite on cancellation or generation bump.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p2-02"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p2-02")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"

                m1_sql_entered = asyncio.Event()
                release_m1_sql = asyncio.Event()
                orig_record_cov = sqlite_store.record_coverage

                async def _gated_record_cov(
                    key: StorageDatasetKey, *args: Any, **kwargs: Any
                ) -> Any:
                    if key.timeframe == "1m" and not m1_sql_entered.is_set():
                        m1_sql_entered.set()
                        await asyncio.wait_for(release_m1_sql.wait(), timeout=2.0)
                    return await orig_record_cov(key, *args, **kwargs)

                monkeypatch.setattr(sqlite_store, "record_coverage", _gated_record_cov)

                b_1m = OHLCVBar(t_1814, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True)
                b_15m = OHLCVBar(t_1800, 100.0, 102.0, 98.0, 100.5, 20.0, is_closed=True)
                task = asyncio.create_task(
                    svc._handle_closed_batch_failure_or_overflow(
                        [
                            AggregatedBarEvent(CID_MES, False, "1m", b_1m, root_symbol="MES"),
                            AggregatedBarEvent(CID_MES, False, "15m", b_15m, root_symbol="MES"),
                        ],
                        err_msg="injected failure",
                        expected_gen=svc._generation,
                        trigger_recovery=False,
                    )
                )
                await asyncio.wait_for(m1_sql_entered.wait(), timeout=2.0)
                # Cancel outer task AND bump generation while 1m SQLite commit is in flight.
                svc._generation += 1
                task.cancel()
                release_m1_sql.set()
                with pytest.raises(asyncio.CancelledError):
                    await task

                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                iv_15m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "15m")
                )
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1814 for iv in iv_1m)
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1800 for iv in iv_15m)
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_p1_03_p2_01_overflow_marks_inflight_queued_and_incoming_corrupted_and_fences_ingress(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Persist queue overflow marks in-flight + queued + incoming unacked closed bars
    CORRUPTED in SQLite, suppresses premature resync_required, and fences live tick ingress
    into _recovery_queue until durable CORRUPTED commits finish.

    Defect caught (P1-03/P2-01): Losing in-flight/queued bars on overflow, emitting premature
    resync_required, or ingesting new ticks into live aggregation before CORRUPTED commits.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1812 = t_1800 + (12 * 60)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=1,
        late_tick_grace_sec=2,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster()
        resync_reasons: list[str] = []
        orig_pub_resync = broadcaster.publish_resync_required
        monkeypatch.setattr(
            broadcaster,
            "publish_resync_required",
            lambda reason, **kw: (resync_reasons.append(reason), orig_pub_resync(reason, **kw))[1],
        )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-03"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-03")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"

                upsert_entered = asyncio.Event()
                release_upsert = asyncio.Event()
                orig_upsert = parquet_store.upsert_bars

                async def _gated_upsert(key: Any, bars: Any, **kw: Any) -> Any:
                    if not upsert_entered.is_set():
                        upsert_entered.set()
                        await asyncio.wait_for(release_upsert.wait(), timeout=2.0)
                    return await orig_upsert(key, bars, **kw)

                monkeypatch.setattr(parquet_store, "upsert_bars", _gated_upsert)

                # Batch 1 (18:12) enters worker and blocks at Parquet barrier (_in_flight).
                b_1812 = OHLCVBar(t_1812, 100.0, 101.0, 99.0, 100.5, 1.0, is_closed=True)
                svc._enqueue_live_persist_events(
                    [AggregatedBarEvent(CID_MES, False, "1m", b_1812, root_symbol="MES")],
                    now_utc=t_1813 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                await asyncio.wait_for(upsert_entered.wait(), timeout=2.0)

                # Batch 2 (18:13) occupies maxsize=1 queue slot.
                b_1813 = OHLCVBar(t_1813, 100.5, 101.5, 99.5, 101.0, 1.0, is_closed=True)
                svc._enqueue_live_persist_events(
                    [AggregatedBarEvent(CID_MES, False, "1m", b_1813, root_symbol="MES")],
                    now_utc=t_1814 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )

                # Gate SQLite CORRUPTED commit so we can test tick fencing while commit is pending.
                sql_entered = asyncio.Event()
                release_sql = asyncio.Event()
                orig_record_cov = sqlite_store.record_coverage

                async def _gated_cov(key: Any, *args: Any, **kwargs: Any) -> Any:
                    if kwargs.get("status") == "CORRUPTED" and not sql_entered.is_set():
                        sql_entered.set()
                        await asyncio.wait_for(release_sql.wait(), timeout=2.0)
                    return await orig_record_cov(key, *args, **kwargs)

                monkeypatch.setattr(sqlite_store, "record_coverage", _gated_cov)

                # Batch 3 (1m@18:14 + 15m@18:00) overflows queue!
                b_1814 = OHLCVBar(t_1814, 101.0, 102.0, 100.0, 101.5, 1.0, is_closed=True)
                b_1800 = OHLCVBar(t_1800, 100.0, 102.0, 99.0, 101.5, 15.0, is_closed=True)
                overflowed = svc._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1814, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "15m", b_1800, root_symbol="MES"),
                    ],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                assert overflowed is True
                assert svc._corrupt_commit_pending is True
                assert resync_reasons == []

                await asyncio.wait_for(sql_entered.wait(), timeout=2.0)
                # Tick arriving while CORRUPTED commit is pending MUST fence into recovery queue.
                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1815 + 5, 5999.0, 1.0, "GatewayTrade", 100.0
                    )
                )
                mes_rqueue = svc._contracts[CID_MES].recovery_queue
                assert mes_rqueue is not None and mes_rqueue.qsize() == 1
                assert svc._aggregator.get_open_bar(CID_MES, False, "1m") is None

                release_upsert.set()
                release_sql.set()
                await svc.flush_pending_tasks()
                assert svc._corrupt_commit_pending is False

                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                iv_15m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "15m")
                )
                for ts_bar in (t_1812, t_1813, t_1814):
                    assert any(
                        iv.status == "CORRUPTED"
                        and iv.start_ts <= ts_bar
                        and iv.end_ts >= ts_bar + 60
                        for iv in iv_1m
                    ), f"Missing 1m CORRUPTED for {ts_bar}: {iv_1m}"
                assert any(
                    iv.status == "CORRUPTED"
                    and iv.start_ts <= t_1800
                    and iv.end_ts >= t_1815
                    for iv in iv_15m
                )
            finally:
                release_upsert.set()
                release_sql.set()
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_p1_04_inflight_failure_also_marks_queued_batch_b_corrupted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When in-flight batch A fails persistence while batch B is queued in
    _live_persist_queue, both batch A and batch B are durably marked CORRUPTED in SQLite.

    Defect caught (P1-04): Clearing queued batch B via _bump_generation_and_cancel_live_tasks
    after batch A failed without committing CORRUPTED for batch B.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-04"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-04")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"

                batch_a_entered = asyncio.Event()
                release_batch_a = asyncio.Event()

                async def _failing_gated_upsert(*_a: Any, **_kw: Any) -> Any:
                    if not batch_a_entered.is_set():
                        batch_a_entered.set()
                        await asyncio.wait_for(release_batch_a.wait(), timeout=2.0)
                    raise OSError("disk full on batch A")

                monkeypatch.setattr(parquet_store, "upsert_bars", _failing_gated_upsert)

                # Batch A enters worker and holds before failing.
                b_1813 = OHLCVBar(t_1813, 100.0, 101.0, 99.0, 100.5, 1.0, is_closed=True)
                svc._enqueue_live_persist_events(
                    [AggregatedBarEvent(CID_MES, False, "1m", b_1813, root_symbol="MES")],
                    now_utc=t_1814 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                await asyncio.wait_for(batch_a_entered.wait(), timeout=2.0)

                # Batch B (1m@18:14 + 15m@18:00) sits in _live_persist_queue while A is in flight.
                b_1814 = OHLCVBar(t_1814, 100.5, 101.5, 99.5, 101.0, 2.0, is_closed=True)
                b_1800 = OHLCVBar(t_1800, 100.0, 102.0, 99.0, 101.0, 20.0, is_closed=True)
                svc._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1814, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "15m", b_1800, root_symbol="MES"),
                    ],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                assert len(svc._live_persist_queue) == 2

                release_batch_a.set()
                await svc.flush_pending_tasks()

                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                iv_15m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "15m")
                )
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1813 for iv in iv_1m)
                assert any(
                    iv.status == "CORRUPTED"
                    and iv.start_ts <= t_1814
                    and iv.end_ts >= t_1814 + 60
                    for iv in iv_1m
                )
                assert any(
                    iv.status == "CORRUPTED"
                    and iv.start_ts <= t_1800
                    and iv.end_ts >= t_1815
                    for iv in iv_15m
                )
            finally:
                release_batch_a.set()
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_p1_05_p2_03_rest_authoritative_missing_in_coincident_batch_fails_whole_batch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When SQLite COMPLETE exists for 1m@18:14 in a coincident (1m, 15m) batch
    but Parquet is missing the bar (_resolve_rest_authoritative_event returns None), the entire
    coincident batch fails closed: zero signals/WS broadcasts, held opens dropped, both 1m and
    15m durably marked CORRUPTED, and global recovery triggered.

    Defect caught (P1-05/P2-03): Signaling/publishing 15m and releasing held opens when 1m
    resolved to None.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster()
        ws_events: list[tuple[str, int, bool]] = []
        signals: list[tuple[str, int]] = []
        orig_pub_bar = broadcaster.publish_bar
        monkeypatch.setattr(
            broadcaster,
            "publish_bar",
            lambda evt: (
                ws_events.append((evt.timeframe, evt.bar.time, evt.bar.is_closed)),
                orig_pub_bar(evt),
            )[1],
        )

        async def _on_sig(evt: AggregatedBarEvent, _tag: str | None) -> None:
            signals.append((evt.timeframe, evt.bar.time))

        # Pre-seed SQLite COMPLETE on 1m[18:14, 18:15) WITHOUT any Parquet bar!
        await sqlite_store.record_coverage(
            StorageDatasetKey("topstepx", False, CID_MES, "1m"),
            t_1814,
            t_1815,
            status="COMPLETE",
        )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-05"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-05")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                on_bar_signal=_on_sig,
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                svc._running = True
                recovery_calls = [0]
                monkeypatch.setattr(
                    svc,
                    "_start_recovery_task",
                    lambda **_kw: (recovery_calls.__setitem__(0, recovery_calls[0] + 1), None)[1],
                )

                b_1814 = OHLCVBar(t_1814, 100.0, 101.0, 99.0, 100.5, 2.0, is_closed=True)
                b_1800 = OHLCVBar(t_1800, 100.0, 102.0, 98.0, 100.5, 20.0, is_closed=True)
                b_open = OHLCVBar(t_1815, 100.5, 100.5, 100.5, 100.5, 1.0, is_closed=False)
                svc._hold_successor_open(
                    AggregatedBarEvent(CID_MES, False, "1m", b_open, root_symbol="MES")
                )
                svc._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1814, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "15m", b_1800, root_symbol="MES"),
                    ],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                await svc.flush_pending_tasks()

                assert signals == []
                assert ws_events == []
                assert svc._held_successor_open == {}
                assert svc._pending_close_ack == {}
                assert recovery_calls[0] == 1

                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                iv_15m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "15m")
                )
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1814 for iv in iv_1m)
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1800 for iv in iv_15m)
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_p1_06_injected_aggregator_single_source_of_truth_grace(
    tmp_path: Path,
) -> None:
    """Contract: Injecting an explicit BarAggregator derives LiveFeedService._late_tick_grace_sec
    from aggregator.late_tick_grace_sec and rejects conflicting explicit late_tick_grace_sec.

    Defect caught (P1-06): Divergent grace clocks between BarAggregator and LiveFeedService
    watchdog when an explicit aggregator is injected with a conflicting late_tick_grace_sec.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient() as client:
            auth = TopstepAuthService(settings, client)
            agg = BarAggregator(timeframes=("1m",), late_tick_grace_sec=3)
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                aggregator=agg,
            )
            assert svc._late_tick_grace_sec == 3
            await svc.stop()

            with pytest.raises(ValueError, match="late_tick_grace_sec must match"):
                LiveFeedService(
                    settings,
                    auth,
                    cast(Any, object()),
                    parquet_store,
                    sqlite_store,
                    aggregator=agg,
                    late_tick_grace_sec=1,
                )
    finally:
        sqlite_store.close()


def test_r2_p1_03_exact_deadline_tick_matches_watchdog_order_without_htf_drift() -> None:
    """Contract: A 1m tick arriving AT exact deadline (now_utc >= deadline) drains due grace/open
    bars BEFORE checking the 1m closed watermark, matching watchdog-first without mutating HTF.

    Defect caught (P1-03): Draining 1m inside the TF loop allowed the late 1m tick to advance
    15m OHLCV in tick-first order when watchdog-first rejected it before touching 15m.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    seed_tick = NormalizedTick(CID_MES, False, t_1813 + 10, 5950.0, 2.0)
    late_tick = NormalizedTick(CID_MES, False, t_1813 + 59, 5960.0, 5.0)
    exact_dl = t_1814 + 2

    agg_tick_first = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    agg_wd_first = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    agg_tick_first.process_tick(seed_tick, now_utc=t_1813 + 10)
    agg_wd_first.process_tick(seed_tick, now_utc=t_1813 + 10)

    # Path A: Tick arrives first at exact deadline 18:14:02.
    res_tick_first = agg_tick_first.process_tick(late_tick, now_utc=exact_dl)
    # Path B: Watchdog flushes first at 18:14:02, then tick arrives at 18:14:02.
    flushed_wd = agg_wd_first.flush_closed_bars(now_utc=exact_dl)
    res_wd_after = agg_wd_first.process_tick(late_tick, now_utc=exact_dl)

    assert res_tick_first.accepted is True
    assert res_tick_first.stale_local_buckets == (("1m", t_1813),)
    assert res_wd_after.stale_local_buckets == (("1m", t_1813),)
    closed_tick_first = [e for e in res_tick_first.events if e.bar.is_closed]
    assert len(closed_tick_first) == 1
    assert len(flushed_wd) == 1
    assert closed_tick_first[0].bar == flushed_wd[0].bar
    assert agg_tick_first.get_open_bar(CID_MES, False, "15m") == agg_wd_first.get_open_bar(
        CID_MES, False, "15m"
    )
    open_15m = agg_tick_first.get_open_bar(CID_MES, False, "15m")
    assert open_15m is not None
    assert open_15m.high == 5950.0
    assert open_15m.volume == 2.0


def test_r2_p1_04_fresh_stream_rejects_expired_tick_at_deadline_as_stale() -> None:
    """Contract: A fresh stream receiving a tick at or past bucket deadline does NOT synthesize an
    already-expired provisional bar; it marks the expired bucket stale instead.

    Defect caught (P1-04): Opening a new provisional bar when existing is None and
    eff_now >= bucket deadline.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    expired_tick = NormalizedTick(CID_MES, False, t_1814 + 59, 5955.0, 3.0)

    agg = BarAggregator(timeframes=("1m", "5m", "15m"), late_tick_grace_sec=2)
    res = agg.process_tick(expired_tick, now_utc=t_1815 + 2)
    assert res.accepted is True
    assert res.events == ()
    assert ("1m", t_1814) in res.stale_local_buckets
    assert ("5m", t_1800 + (10 * 60)) in res.stale_local_buckets
    assert ("15m", t_1800) in res.stale_local_buckets
    for tf in ("1m", "5m", "15m"):
        assert agg.get_open_bar(CID_MES, False, tf) is None

    agg_skip = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    res_skip = agg_skip.process_tick(
        expired_tick,
        now_utc=t_1815 + 2,
        skip_timeframes=("1m",),
    )
    assert res_skip.accepted is True
    assert res_skip.events == ()
    assert ("15m", t_1800) in res_skip.stale_local_buckets
    assert agg_skip.get_open_bar(CID_MES, False, "15m") is None


@pytest.mark.asyncio
async def test_r2_p2_02_stale_tick_with_due_closes_commits_corrupted_before_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When a live tick at exact deadline produces BOTH due closed bars and
    stale_local_buckets, closed bars are NOT dropped by generation bump — they are durably
    marked CORRUPTED in SQLite before recovery takes over.

    Defect caught (P2-02): Calling _handle_stale_local_buckets (generation bump) before
    handling closed_events caused _enqueue_live_persist_events(expected_gen=old) to drop them.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    clock_ref = [t_1813 + 10]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p2-02"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p2-02")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._running = True
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                recovery_calls = [0]
                monkeypatch.setattr(
                    svc,
                    "_start_recovery_task",
                    lambda *_a, **_kw: recovery_calls.__setitem__(0, recovery_calls[0] + 1),
                )

                # Seed open 1m@18:13 bar.
                svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1813 + 10, 5950.0, 1.0, "GatewayTrade", 100.0
                    ),
                    now_utc=t_1813 + 10,
                )
                # Late tick for 18:13 arrives at exact deadline 18:14:02.
                clock_ref[0] = t_1814 + 2
                svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1813 + 59, 5952.0, 2.0, "GatewayTrade", 100.0
                    ),
                    now_utc=t_1814 + 2,
                )
                await svc.flush_pending_tasks()

                assert recovery_calls[0] == 1
                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                assert any(
                    iv.status == "CORRUPTED"
                    and iv.start_ts <= t_1813
                    and iv.end_ts >= t_1814
                    for iv in iv_1m
                )
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r2_p1_02_reverse_order_future_tick_1816_before_1815_emits_1815_first(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When future tick 18:16 arrives BEFORE 18:15 while 18:14 is in grace, the
    outward WS stream holds and releases the active open bar (18:15), NEVER 18:16 ahead of 18:15.

    Defect caught (P1-02/P2-01): _hold_successor_open keeping 18:16 via >= comparison so WS
    broadcasted 18:16(open) instead of 18:15(open) after 18:14(closed).
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    t_1816 = t_1800 + (16 * 60)
    clock_ref = [t_1814 + 30]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster()
        ws_events: list[tuple[str, int, bool]] = []
        orig_pub = broadcaster.publish_bar
        monkeypatch.setattr(
            broadcaster,
            "publish_bar",
            lambda evt: (
                ws_events.append((evt.timeframe, evt.bar.time, evt.bar.is_closed)),
                orig_pub(evt),
            )[1],
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-02"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-02")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"

                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 30, 5950.0, 1.0, "GatewayTrade", 100.0
                    )
                )
                # Enter grace at 18:15:01 (< dl=18:15:02) by receiving 18:16 BEFORE 18:15!
                clock_ref[0] = t_1815 + 1
                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1816 + 10, 5954.0, 2.0, "GatewayTrade", 101.0
                    )
                )
                # Now 18:15 arrives while 18:14 is still in grace (18:15 becomes active open, 18:16
                # demotes to _pending_future_bars).
                svc.handle_hub_event(
                    SignalRTickEvent(
                        CID_MES, False, t_1815 + 20, 5951.0, 3.0, "GatewayTrade", 102.0
                    )
                )
                await svc.flush_pending_tasks()

                # Before deadline 18:15:02, neither 18:16 nor 18:15 open bar leaked ahead of 18:14.
                assert [e for e in ws_events if e[0] == "1m" and e[1] >= t_1815] == []

                # Close 18:14 via watchdog at 18:15:02 and persist cleanly.
                clock_ref[0] = t_1815 + 2
                await svc.run_watchdog_tick()
                await svc.flush_pending_tasks()

                m1_after_close = [e for e in ws_events if e[0] == "1m" and e[1] >= t_1814]
                assert (
                    "1m",
                    t_1814,
                    True,
                ) in m1_after_close
                closed_idx = m1_after_close.index(("1m", t_1814, True))
                post_close = m1_after_close[closed_idx + 1 :]
                assert ("1m", t_1815, False) in post_close
                assert all(e[1] != t_1816 for e in post_close)
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r2_p1_01_immediate_generation_bump_after_overflow_still_commits_corrupted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Durable CORRUPTED overflow tasks live in _corrupt_commit_tasks so an
    immediate _bump_generation_and_cancel_live_tasks() never cancels CORRUPTED commits.

    Defect caught (P1-01): Storing ovf_task in _live_tick_tasks caused a following generation
    bump to cancel ovf_task before it reached asyncio.shield(_commit_all_corrupted).
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=1,
        late_tick_grace_sec=2,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p1-01"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p1-01")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                monkeypatch.setattr(svc, "_start_recovery_task", lambda: None)

                # Fill queue to capacity 1 cleanly before spawning overflow task.
                b_1813 = OHLCVBar(t_1813, 100.0, 101.0, 99.0, 100.5, 1.0, is_closed=True)
                svc._enqueue_live_persist_events(
                    [AggregatedBarEvent(CID_MES, False, "1m", b_1813, root_symbol="MES")],
                    now_utc=t_1814 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                b_1814 = OHLCVBar(t_1814, 100.5, 101.5, 99.5, 101.0, 2.0, is_closed=True)
                b_1800 = OHLCVBar(t_1800, 100.0, 102.0, 99.0, 101.0, 10.0, is_closed=True)
                overflowed = svc._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1814, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "15m", b_1800, root_symbol="MES"),
                    ],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                assert overflowed is True
                assert len(svc._corrupt_commit_tasks) == 1

                # Immediately bump generation BEFORE yielding to ovf_task!
                svc._bump_generation_and_cancel_live_tasks()
                assert len(svc._corrupt_commit_tasks) == 1
                assert not next(iter(svc._corrupt_commit_tasks)).cancelled()

                await svc.flush_pending_tasks()
                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                iv_15m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "15m")
                )
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1814 for iv in iv_1m)
                assert any(iv.status == "CORRUPTED" and iv.start_ts <= t_1800 for iv in iv_15m)
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r2_p2_03_watchdog_skips_flush_while_corrupt_commit_pending(
    tmp_path: Path,
) -> None:
    """Contract: Watchdog skips flushing live closes for healthy contracts while
    _corrupt_commit_pending is True so queued closes are not wiped by the dying generation.

    Defect caught (P2-03): run_watchdog_tick flushed LIVE contract B during contract A's
    CORRUPTED commit window.
    """
    cid_mnq = "CON.F.US.MNQ.Z26"
    t_1814 = _et_ts(2026, 11, 10, 18, 14, 0)
    t_1815 = _et_ts(2026, 11, 10, 18, 15, 0)
    clock_ref = [t_1814 + 10]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-p2-03"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-p2-03")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES, cid_mnq], live_mode=False)
                svc._contracts[CID_MES].state = "DEGRADED"
                svc._contracts[cid_mnq].state = "LIVE"
                svc._feed_state = "DEGRADED"
                svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        cid_mnq, False, t_1814 + 10, 20000.0, 1.0, "GatewayTrade", 100.0
                    ),
                    now_utc=t_1814 + 10,
                )

                clock_ref[0] = t_1815 + 2
                svc._corrupt_commit_pending = True
                await svc.run_watchdog_tick()

                still_open = svc._aggregator.get_open_bar(cid_mnq, False, "1m")
                assert still_open is not None and still_open.time == t_1814
                assert len(svc._live_persist_queue) == 0

                # Clearing _corrupt_commit_pending allows watchdog to flush cid_mnq immediately.
                svc._corrupt_commit_pending = False
                await svc.run_watchdog_tick()
                assert svc._aggregator.get_last_closed_time(cid_mnq, False, "1m") == t_1814
            finally:
                svc._corrupt_commit_pending = False
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r2_p1_06_inflight_indicators_and_mtf_fail_closed_on_mid_await_unhealthy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: In-flight list_indicators and get_mtf_table requests fail closed with
    DataQualityError if storage_unhealthy latches True mid-await before snapshot finalization.

    Defect caught (P1-06): Checking storage_unhealthy only at method entry allowed an in-flight
    request to return a 200 snapshot after SQLite CORRUPTED commit failure latched True.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False, agent_enabled=True)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        cmd_service = CommandService(sqlite_store)
        unhealthy_flag = [False]
        ctx = ChartContextService(
            settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            command_service=cmd_service,
            storage_unhealthy_provider=lambda: unhealthy_flag[0],
        )

        orig_ensure = sqlite_store.ensure_default_layout

        async def _latching_ensure(*args: Any, **kwargs: Any) -> Any:
            layout = await orig_ensure(*args, **kwargs)
            unhealthy_flag[0] = True
            return layout

        monkeypatch.setattr(sqlite_store, "ensure_default_layout", _latching_ensure)

        # Case 1: list_indicators passes entry check, then unhealthy latches during await.
        with pytest.raises(DataQualityError):
            await ctx.list_indicators(workspace_id="default")

        # Reset workspace cache + flag, then verify get_mtf_table also fails closed mid-await.
        unhealthy_flag[0] = False
        ctx._workspaces.clear()
        with pytest.raises(DataQualityError):
            await ctx.get_mtf_table(workspace_id="default")
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r2_p1_05_partial_recovery_with_unhealed_gaps_suppresses_recovery_complete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Partial recovery that persists some bars (recovered_closed non-empty) while
    leaving c_state.unhealed_gap_starts non-empty MUST NOT emit resync_required(recovery_complete).

    Defect caught (P1-05/P2-04): Emitting recovery_complete solely because recovered_closed was
    truthy even when partial recovery left unhealed gaps and the contract DEGRADED.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster()
        resync_reasons: list[str] = []
        orig_resync = broadcaster.publish_resync_required
        monkeypatch.setattr(
            broadcaster,
            "publish_resync_required",
            lambda reason, **kw: (resync_reasons.append(reason), orig_resync(reason, **kw))[1],
        )

        def _partial_rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-partial"})
            if request.url.path == "/api/History/retrieveBars":
                payload = json.loads(request.content.decode("utf-8"))
                unit = int(payload.get("unit", 2))
                unit_num = int(payload.get("unitNumber", 1))
                # Heal 1m (so recovered_closed is non-empty), fail 15m (leaves unhealed gap).
                if unit == 2 and unit_num == 1:
                    bars = [
                        OHLCVBar(t_1814, 5950.0, 5951.0, 5949.5, 5950.5, 10.0, is_closed=True)
                    ]
                    return httpx.Response(
                        200, json={"success": True, "bars": _bar_wire_payload(bars)}
                    )
                return httpx.Response(500, json={"success": False, "error": "upstream 15m error"})
            return httpx.Response(404)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(_partial_rest_handler)
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-partial")
            rest_client = TopstepRestClient(settings, auth, client)
            svc = LiveFeedService(
                settings,
                auth,
                rest_client,
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                c_state = svc._contracts[CID_MES]
                svc._record_gap_bucket(c_state, "1m", t_1814)
                svc._record_gap_bucket(c_state, "15m", t_1800)

                await svc._run_recovery_impl()

                assert c_state.state == "DEGRADED"
                assert "15m" in c_state.unhealed_gap_starts
                assert "recovery_complete" not in resync_reasons
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r3_p1_01_recovery_waits_for_corrupt_commit_tasks_before_rest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: _run_recovery_impl MUST await all _corrupt_commit_tasks before clearing
    _corrupt_commit_pending or executing REST recovery fetches.

    Defect caught (P1-01/P2-R04-02): Reconnect/recovery cleared _corrupt_commit_pending and
    started REST backfill while an overflow CORRUPTED commit was still pending at SQLite.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=1,
        late_tick_grace_sec=2,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        corrupt_entered = asyncio.Event()
        release_corrupt = asyncio.Event()
        order: list[str] = []
        orig_record = sqlite_store.record_coverage

        async def _gated_record(*args: Any, **kwargs: Any) -> Any:
            if kwargs.get("status") == "CORRUPTED" and not corrupt_entered.is_set():
                order.append("corrupt_enter")
                corrupt_entered.set()
                await asyncio.wait_for(release_corrupt.wait(), timeout=2.0)
                res = await orig_record(*args, **kwargs)
                order.append("corrupt_done")
                return res
            return await orig_record(*args, **kwargs)

        monkeypatch.setattr(sqlite_store, "record_coverage", _gated_record)

        def _rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-r3-p101"})
            if request.url.path == "/api/History/retrieveBars":
                order.append("rest_fetch")
                bars = [OHLCVBar(t_1814, 5950.0, 5951.0, 5949.0, 5950.5, 5.0, is_closed=True)]
                return httpx.Response(200, json={"success": True, "bars": _bar_wire_payload(bars)})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(_rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r3-p101")
            rest = TopstepRestClient(settings, auth, client)
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m",),
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._running = True
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                monkeypatch.setattr(svc, "_start_recovery_task", lambda *_a, **_kw: None)

                b_1814 = OHLCVBar(t_1814, 5950.0, 5951.0, 5949.0, 5950.5, 5.0, is_closed=True)
                b_1813 = OHLCVBar(
                    t_1814 - 60, 5949.0, 5950.0, 5948.0, 5949.5, 4.0, is_closed=True
                )
                svc._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1813, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "1m", b_1814, root_symbol="MES"),
                    ],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                await asyncio.wait_for(corrupt_entered.wait(), timeout=2.0)

                rec_task = asyncio.create_task(svc._run_recovery_impl())
                await asyncio.sleep(0.03)
                assert svc._corrupt_commit_pending is True
                assert "rest_fetch" not in order

                release_corrupt.set()
                await asyncio.wait_for(rec_task, timeout=2.0)
                assert order.index("corrupt_done") < order.index("rest_fetch")
            finally:
                release_corrupt.set()
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r3_p1_02_stale_trade_empty_closes_marks_inflight_batch_corrupted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When a late GatewayTrade hits stale_local_buckets with empty closed_events while
    a watchdog-closed batch is in-flight, the in-flight batch is committed as CORRUPTED before
    recovery starts.

    Defect caught (P1-02/P2-R04-03): Gating only on `closed_events` skipped CORRUPTED fallback
    and let _handle_stale_local_buckets bump generation and wipe unacked in-flight/queued bars.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    clock_ref = [t_1814 + 10]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-r3-p102"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r3-p102")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m",),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._running = True
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                recovery_calls = [0]
                monkeypatch.setattr(
                    svc,
                    "_start_recovery_task",
                    lambda *_a, **_kw: recovery_calls.__setitem__(0, recovery_calls[0] + 1),
                )

                # Seed 1m@18:14, then hold Parquet upsert in-flight when watchdog closes it.
                svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 10, 5950.0, 1.0, "GatewayTrade", 100.0
                    ),
                    now_utc=t_1814 + 10,
                )
                upsert_entered = asyncio.Event()
                release_upsert = asyncio.Event()
                orig_upsert = parquet_store.upsert_bars

                async def _gated_upsert(key: Any, bars: Any, **kw: Any) -> Any:
                    if not upsert_entered.is_set():
                        upsert_entered.set()
                        await asyncio.wait_for(release_upsert.wait(), timeout=2.0)
                    return await orig_upsert(key, bars, **kw)

                monkeypatch.setattr(parquet_store, "upsert_bars", _gated_upsert)

                clock_ref[0] = t_1815 + 2
                flushed = svc._aggregator.flush_closed_bars(
                    now_utc=t_1815 + 2, contract_id=CID_MES, live_mode=False
                )
                assert any(e.timeframe == "1m" and e.bar.time == t_1814 for e in flushed)
                svc._enqueue_live_persist_events(
                    flushed,
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                await asyncio.wait_for(upsert_entered.wait(), timeout=2.0)

                # Late GatewayTrade returns stale_local_buckets with empty res.events.
                evts = svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 59, 5952.0, 2.0, "GatewayTrade", 101.0
                    ),
                    now_utc=t_1815 + 2,
                )
                assert evts == []
                release_upsert.set()
                await svc.flush_pending_tasks()

                assert recovery_calls[0] == 1
                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                assert any(
                    iv.status == "CORRUPTED"
                    and iv.start_ts <= t_1814
                    and iv.end_ts >= t_1815
                    for iv in iv_1m
                )
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r3_p2_r04_01_flush_worker_completes_with_done_worker_and_corrupt_task(
    tmp_path: Path,
) -> None:
    """Contract: _flush_live_persist_worker completes cleanly and awaits _corrupt_commit_tasks
    even when _live_persist_worker_task holds an already-.done() Task.

    Defect caught (P2-R04-01): Checking `if self._live_persist_worker_task is not None:`
    without `not .done()` spun forever on the done task without reaching _corrupt_commit_tasks.
    """
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient() as client:
            auth = TopstepAuthService(settings, client)
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
            )
            try:
                done_worker: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(0))
                await done_worker
                svc._live_persist_worker_task = done_worker

                corrupt_finished = [False]

                async def _finish_corrupt() -> None:
                    await asyncio.sleep(0.02)
                    corrupt_finished[0] = True

                corrupt_task = asyncio.create_task(_finish_corrupt())
                svc._corrupt_commit_tasks.add(corrupt_task)
                corrupt_task.add_done_callback(svc._on_corrupt_commit_task_done)

                await asyncio.wait_for(svc._flush_live_persist_worker(), timeout=1.0)
                assert corrupt_finished[0] is True
                assert svc._corrupt_commit_tasks == set()
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r3_p1_04_reconcile_recovery_preserves_unexpired_grace_and_holds_open(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: reconcile_recovery uses self._late_tick_grace_sec, preserving unexpired grace
    bars and holding successor opens in LiveFeedService until the grace bar closes & persists.

    Defect caught (P1-04): BarAggregator.reconcile_recovery defaulted temp_agg to
    late_tick_grace_sec=0 and discarded unexpired grace bars at 18:15:01.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)

    agg = BarAggregator(timeframes=("1m",), late_tick_grace_sec=2)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 1.0), now_utc=t_1814 + 10)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1815, 5951.0, 2.0), now_utc=t_1815 + 1)
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True

    recon = agg.reconcile_recovery(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="1m",
        historical_bars=[OHLCVBar(t_1813, 5949.0, 5950.0, 5948.5, 5949.5, 4.0, is_closed=True)],
        buffered_ticks=[
            NormalizedTick(CID_MES, False, t_1814 + 55, 5950.5, 3.0),
            NormalizedTick(CID_MES, False, t_1815 + 1, 5952.0, 1.0),
        ],
        now_utc=t_1815 + 1,
        root_symbol="MES",
    )
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    m1_key = (CID_MES, False, "1m")
    assert agg._grace_open_bars[m1_key].bar.time == t_1814
    assert agg._grace_open_bars[m1_key].bar.volume == 4.0
    assert recon.open_bar is not None and recon.open_bar.bar.time == t_1815

    # End-to-end LiveFeedService recovery: 18:15 open bar stays held while 18:14 grace is active.
    clock_ref = [t_1815 + 1]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster()
        ws_events: list[tuple[str, int, bool]] = []
        orig_pub = broadcaster.publish_bar
        monkeypatch.setattr(
            broadcaster,
            "publish_bar",
            lambda evt: (
                ws_events.append((evt.timeframe, evt.bar.time, evt.bar.is_closed)),
                orig_pub(evt),
            )[1],
        )

        def _rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-r3-p104"})
            if request.url.path == "/api/History/retrieveBars":
                bars = [
                    OHLCVBar(t_1813, 5949.0, 5950.0, 5948.5, 5949.5, 4.0, is_closed=True)
                ]
                return httpx.Response(200, json={"success": True, "bars": _bar_wire_payload(bars)})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(_rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r3-p104")
            rest = TopstepRestClient(settings, auth, client)
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m",),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._last_connected_utc = t_1814
                c_state = svc._contracts[CID_MES]
                c_state.subscribed_at_utc = t_1814
                svc._record_gap_bucket(c_state, "1m", t_1813)
                svc._pending_by_contract[CID_MES] = [
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 55, 5950.5, 3.0, "GatewayTrade", 100.0
                    ),
                    SignalRTickEvent(
                        CID_MES, False, t_1815, 5951.5, 1.0, "GatewayTrade", 101.0
                    ),
                ]
                await svc._run_recovery_impl()

                assert svc._aggregator.has_grace_open_bar(CID_MES, False, "1m") is True
                assert (CID_MES, False, "1m") in svc._held_successor_open
                assert [e for e in ws_events if e[1] >= t_1815] == []

                # At 18:15:02, watchdog closes 18:14, persists, and releases 18:15 after 18:14.
                c_state.state = "LIVE"
                svc._feed_state = "LIVE"
                clock_ref[0] = t_1815 + 2
                await svc.run_watchdog_tick()
                await svc.flush_pending_tasks()
                post = [e for e in ws_events if e[1] >= t_1814]
                assert ("1m", t_1814, True) in post
                idx_closed = post.index(("1m", t_1814, True))
                assert ("1m", t_1815, False) in post[idx_closed + 1 :]
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r3_p1_03_inflight_multi_group_overflow_keeps_already_acked_group_complete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: On overflow during a multi-group in-flight batch, closed bars already persisted
    and removed from _pending_close_ack stay COMPLETE and are NOT overwritten with CORRUPTED.

    Defect caught (P1-03): _collect_unacked_closed_bars included every closed bar in
    _in_flight_persist_batch even after group 1 was durably acked.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    t_1816 = t_1800 + (16 * 60)
    t_1817 = t_1800 + (17 * 60)
    settings = Settings(
        data_dir=tmp_path / "data",
        signalr_enabled=True,
        signalr_recovery_queue_maxsize=2,
        late_tick_grace_sec=2,
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, json={"success": True, "token": "jwt-r3-p103"})
            )
        ) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r3-p103")
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub()),
                recovery_timeframes=("1m",),
                clock=lambda: t_1816 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                monkeypatch.setattr(svc, "_start_recovery_task", lambda: None)

                group2_entered = asyncio.Event()
                release_group2 = asyncio.Event()
                orig_upsert = parquet_store.upsert_bars

                async def _gated_group2_upsert(key: Any, bars: Any, **kw: Any) -> Any:
                    if any(b.time == t_1814 for b in bars) and not group2_entered.is_set():
                        group2_entered.set()
                        await asyncio.wait_for(release_group2.wait(), timeout=2.0)
                    return await orig_upsert(key, bars, **kw)

                monkeypatch.setattr(parquet_store, "upsert_bars", _gated_group2_upsert)

                # Multi-group batch: 18:13 commits COMPLETE first; 18:14 blocks mid-batch.
                b_1813 = OHLCVBar(t_1813, 100.0, 101.0, 99.0, 100.5, 1.0, is_closed=True)
                b_1814 = OHLCVBar(t_1814, 100.5, 101.5, 99.5, 101.0, 2.0, is_closed=True)
                svc._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1813, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "1m", b_1814, root_symbol="MES"),
                    ],
                    now_utc=t_1815 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                await asyncio.wait_for(group2_entered.wait(), timeout=2.0)
                # Confirm group 1 (18:13) was already acked and removed from _pending_close_ack.
                assert t_1813 not in svc._pending_close_ack.get((CID_MES, False, "1m"), set())
                assert t_1814 in svc._pending_close_ack.get((CID_MES, False, "1m"), set())

                # Trigger overflow (with maxsize=2, 3 closed events > maxsize).
                b_1815 = OHLCVBar(t_1815, 101.0, 102.0, 100.0, 101.5, 3.0, is_closed=True)
                b_1816 = OHLCVBar(t_1816, 101.5, 102.5, 100.5, 102.0, 4.0, is_closed=True)
                b_1817 = OHLCVBar(t_1817, 102.0, 103.0, 101.0, 102.5, 5.0, is_closed=True)
                overflowed = svc._enqueue_live_persist_events(
                    [
                        AggregatedBarEvent(CID_MES, False, "1m", b_1815, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "1m", b_1816, root_symbol="MES"),
                        AggregatedBarEvent(CID_MES, False, "1m", b_1817, root_symbol="MES"),
                    ],
                    now_utc=t_1817 + 2,
                    broadcast=True,
                    expected_gen=svc._generation,
                )
                assert overflowed is True

                release_group2.set()
                await svc.flush_pending_tasks()

                iv_1m = await sqlite_store.get_coverage_intervals(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                wm_1m = await sqlite_store.get_watermark(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m")
                )
                assert wm_1m is not None and wm_1m.last_closed_bar_time == t_1813
                saved_1813 = await parquet_store.read_bars(
                    StorageDatasetKey("topstepx", False, CID_MES, "1m"),
                    start_ts=t_1813,
                    end_ts=t_1814,
                    include_provisional=False,
                )
                assert any(b.time == t_1813 and b.is_closed for b in saved_1813)
                assert not any(
                    iv.status == "CORRUPTED"
                    and iv.start_ts < t_1814
                    and iv.end_ts > t_1813
                    for iv in iv_1m
                )
                assert any(
                    iv.status == "CORRUPTED"
                    and iv.start_ts <= t_1814
                    and iv.end_ts >= t_1815
                    for iv in iv_1m
                )
            finally:
                release_group2.set()
                await svc.stop()
    finally:
        sqlite_store.close()


def test_r4_p1_01_reconcile_recovery_empty_buffered_ticks_preserves_grace_and_future() -> None:
    """Contract: reconcile_recovery at 18:15:01 with empty buffered_ticks (and REST not covering
    18:14) preserves BOTH 1m@18:14 in _grace_open_bars and 1m@18:16 in _pending_future_bars, and
    flushing at 18:15:02 closes 1m@18:14 cleanly with original OHLCV.

    Defect caught (P1-01): Unconditionally popping _grace_open_bars and _pending_future_bars
    before seeding temp_agg wiped unexpired pre-reconcile grace/future bars when buffered_ticks=[].
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    t_1816 = t_1800 + (16 * 60)

    agg = BarAggregator(timeframes=("1m",), late_tick_grace_sec=2)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 2.0), now_utc=t_1814 + 10)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 30, 5952.0, 3.0), now_utc=t_1814 + 30)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1815 + 5, 5951.0, 1.0), now_utc=t_1815 + 1)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1816 + 5, 5954.0, 4.0), now_utc=t_1815 + 1)

    m1_key = (CID_MES, False, "1m")
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    assert agg._grace_open_bars[m1_key].bar.volume == 5.0
    assert set(agg._pending_future_bars[m1_key].keys()) == {t_1816}

    recon = agg.reconcile_recovery(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="1m",
        historical_bars=[OHLCVBar(t_1813, 5949.0, 5950.0, 5948.5, 5949.5, 6.0, is_closed=True)],
        buffered_ticks=[],
        now_utc=t_1815 + 1,
        root_symbol="MES",
        mark_open_incomplete=False,
    )
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is True
    assert agg._grace_open_bars[m1_key].bar.time == t_1814
    assert agg._grace_open_bars[m1_key].bar.high == 5952.0
    assert agg._grace_open_bars[m1_key].bar.volume == 5.0
    assert set(agg._pending_future_bars[m1_key].keys()) == {t_1816}
    assert recon.open_bar is not None and recon.open_bar.bar.time == t_1815

    flushed = agg.flush_closed_bars(now_utc=t_1815 + 2)
    assert [e.bar.time for e in flushed] == [t_1814]
    assert flushed[0].bar.volume == 5.0
    assert flushed[0].bar.high == 5952.0
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is False
    open_1m = agg.get_open_bar(CID_MES, False, "1m")
    assert open_1m is not None and open_1m.time == t_1815
    assert set(agg._pending_future_bars[m1_key].keys()) == {t_1816}


@pytest.mark.asyncio
async def test_r4_p2_r04_02_single_tf_recovery_preserves_other_tf_discarded_markers(
    tmp_path: Path,
) -> None:
    """Contract: Single-TF REST recovery for 1m flushes and pops discarded incomplete bars ONLY
    for timeframe="1m", leaving 15m incomplete/discarded markers untouched for 15m recovery.

    Defect caught (P2-R04-02): Calling flush_closed_bars and pop_discarded_incomplete_bars
    without timeframe=tf during 1m recovery dropped 15m discarded markers.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    clock_ref = [t_1815 + 1]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)

        def _rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-r4-p2r0402"})
            if request.url.path == "/api/History/retrieveBars":
                # Advance clock past 18:15:02 during 1m REST fetch.
                clock_ref[0] = t_1815 + 2
                payload = json.loads(request.content.decode("utf-8"))
                unit_num = int(payload.get("unitNumber", 1))
                if unit_num == 1:
                    bars = [
                        OHLCVBar(t_1813, 5949.0, 5950.0, 5948.5, 5949.5, 4.0, is_closed=True)
                    ]
                    return httpx.Response(
                        200, json={"success": True, "bars": _bar_wire_payload(bars)}
                    )
                return httpx.Response(200, json={"success": True, "bars": []})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(_rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r4-p2r0402")
            rest = TopstepRestClient(settings, auth, client)
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                c_state = svc._contracts[CID_MES]
                svc._record_gap_bucket(c_state, "1m", t_1813)

                # Seed incomplete 15m@18:00 and incomplete 1m@18:14 in grace before 1m recovery.
                svc._aggregator.process_tick(
                    NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 1.0),
                    now_utc=t_1814 + 10,
                )
                svc._aggregator.process_tick(
                    NormalizedTick(CID_MES, False, t_1815, 5951.0, 1.0),
                    now_utc=t_1815 + 1,
                )
                svc._aggregator.mark_active_open_bars_incomplete(CID_MES, False)

                # Single-TF recovery for 1m must NOT flush or pop 15m!
                await svc._recover_single_timeframe_rest(
                    cid=CID_MES,
                    c_state=c_state,
                    tf="1m",
                    eff_now=t_1815 + 1,
                    expected_gen=svc._generation,
                    pending_by_contract={},
                )

                assert svc._aggregator.has_grace_open_bar(CID_MES, False, "15m") is True
                remaining_15m = svc._aggregator.pop_discarded_incomplete_bars(
                    contract_id=CID_MES, live_mode=False, timeframe="15m"
                )
                assert remaining_15m == []

                # Subsequent 15m pass flushes 15m@18:00 at wall_now=18:15:02 and consumes its own
                # discarded marker without interference from the earlier 1m pass.
                had_15m_gap, *_ = await svc._recover_single_timeframe_rest(
                    cid=CID_MES,
                    c_state=c_state,
                    tf="15m",
                    eff_now=t_1815 + 1,
                    expected_gen=svc._generation,
                    pending_by_contract={},
                )
                assert had_15m_gap is True
                assert svc._aggregator.has_grace_open_bar(CID_MES, False, "15m") is False
                assert (
                    svc._aggregator.pop_discarded_incomplete_bars(
                        contract_id=CID_MES, live_mode=False, timeframe="15m"
                    )
                    == []
                )
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


def test_r5_p1_01_reconcile_recovery_preserves_incomplete_flag_on_promoted_future() -> None:
    """Contract: reconcile_recovery(..., mark_open_incomplete=False) preserves
    stream_key in temp_agg._incomplete_open_bars when an incomplete _pending_future_bars
    entry promotes to _open_bars during recovery.

    Defect caught (P1-01/P2-R04-02): Copying rebuilt_open back overwrote
    self._incomplete_open_bars using only mark_open_incomplete, silently promoting an
    incomplete future bar as complete.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    t_1816 = t_1800 + (16 * 60)
    t_1817 = t_1800 + (17 * 60)
    m1_key = (CID_MES, False, "1m")

    agg = BarAggregator(timeframes=("1m",), late_tick_grace_sec=2)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 10, 100.0, 1.0), now_utc=t_1814 + 10)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1815 + 10, 101.0, 1.0), now_utc=t_1815)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1816 + 10, 102.0, 1.0), now_utc=t_1815 + 1)
    agg.mark_active_open_bars_incomplete(CID_MES, False)

    recon = agg.reconcile_recovery(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="1m",
        historical_bars=[
            OHLCVBar(t_1814, 100.0, 100.0, 100.0, 100.0, 1.0, is_closed=True),
            OHLCVBar(t_1815, 101.0, 101.0, 101.0, 101.0, 1.0, is_closed=True),
        ],
        buffered_ticks=[],
        now_utc=t_1816 + 1,
        root_symbol="MES",
        mark_open_incomplete=False,
    )
    assert recon.open_bar is not None and recon.open_bar.bar.time == t_1816
    assert m1_key in agg._incomplete_open_bars

    # At deadline 18:17:02, incomplete 18:16 MUST be discarded rather than emitted as closed.
    flushed = agg.flush_closed_bars(now_utc=t_1817 + 2)
    assert flushed == []
    assert agg.pop_discarded_incomplete_bars(contract_id=CID_MES, live_mode=False) == [
        (CID_MES, False, "1m", t_1816)
    ]


def test_r5_p2_f03_01_reconcile_from_1m_bars_preserves_unexpired_htf_grace() -> None:
    """Contract: reconcile_from_1m_bars at 18:15:01 preserves an unexpired 15m@18:00 grace
    bar when not superseded by closed_events, rejected_bars, or final_last_closed.

    Defect caught (P2-F03-01): Unconditionally popping self._grace_open_bars at entry of
    reconcile_from_1m_bars wiped 15m@18:00 while its grace window was still active.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)

    agg = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 2.0), now_utc=t_1814 + 10)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1815 + 5, 5951.0, 1.0), now_utc=t_1815 + 1)
    assert agg.has_grace_open_bar(CID_MES, False, "15m") is True

    recon = agg.reconcile_from_1m_bars(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="15m",
        closed_1m_bars=[],
        open_1m_bar=OHLCVBar(t_1815, 5951.0, 5951.0, 5951.0, 5951.0, 1.0, is_closed=False),
        now_utc=t_1815 + 1,
        root_symbol="MES",
        covered_start_utc=t_1815,
    )
    assert recon.open_bar is not None and recon.open_bar.bar.time == t_1815
    assert agg.has_grace_open_bar(CID_MES, False, "15m") is True
    assert agg._grace_open_bars[(CID_MES, False, "15m")].bar.time == t_1800


def test_r5_p1_03_rest_confirmed_stale_tick_at_deadline_still_drains_due_grace() -> None:
    """Contract: When a tick belongs to a REST-confirmed 1m minute (<= m1_rest_closed) at
    deadline eff_now (18:15:02), process_tick drains due grace/open/future bars at eff_now
    before returning early so due 1m@18:14 and 15m@18:00 closes are emitted.

    Defect caught (P1-03): Early return on m1_rest_closed returned events=() before
    draining due grace bars at eff_now.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)

    agg = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    agg.set_last_closed_time(CID_MES, False, "1m", t_1813, authoritative=True)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 2.0), now_utc=t_1814 + 10)

    res = agg.process_tick(
        NormalizedTick(CID_MES, False, t_1813 + 30, 5948.0, 1.0),
        now_utc=t_1815 + 2,
    )
    assert res.accepted is True
    closed_pairs = {(e.timeframe, e.bar.time) for e in res.events if e.bar.is_closed}
    assert closed_pairs == {("1m", t_1814), ("15m", t_1800)}
    assert agg.has_grace_open_bar(CID_MES, False, "1m") is False
    assert agg.get_open_bar(CID_MES, False, "1m") is None


@pytest.mark.asyncio
async def test_r5_p1_02_post_reconcile_flushed_discarded_open_does_not_leak_stale_open(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When post-reconcile flushed_grace discards an expired incomplete open bar so
    aggregator.get_open_bar returns None, _recover_single_timeframe_rest derives
    effective_open_bar=None — never publishing stale recon.open_bar to WS or HTF rebuild.

    Defect caught (P1-02): Reusing stale recon.open_bar after flush_closed_bars discarded the
    incomplete open bar published stale open bars to WS and passed them to HTF rebuild.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    t_1816 = t_1800 + (16 * 60)
    clock_ref = [t_1815 + 1]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster()
        ws_events: list[tuple[str, int, bool]] = []
        orig_pub = broadcaster.publish_bar
        monkeypatch.setattr(
            broadcaster,
            "publish_bar",
            lambda evt: (
                ws_events.append((evt.timeframe, evt.bar.time, evt.bar.is_closed)),
                orig_pub(evt),
            )[1],
        )

        def _rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-r5-p102"})
            if request.url.path == "/api/History/retrieveBars":
                # Advance wall clock past BOTH 18:14 and 18:15 deadlines during 1m REST fetch.
                clock_ref[0] = t_1816 + 2
                bars = [
                    OHLCVBar(t_1813, 5949.0, 5950.0, 5948.5, 5949.5, 4.0, is_closed=True)
                ]
                return httpx.Response(200, json={"success": True, "bars": _bar_wire_payload(bars)})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(_rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r5-p102")
            rest = TopstepRestClient(settings, auth, client)
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                c_state = svc._contracts[CID_MES]
                svc._record_gap_bucket(c_state, "1m", t_1813)
                svc._aggregator.process_tick(
                    NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 1.0),
                    now_utc=t_1814 + 10,
                )
                svc._aggregator.process_tick(
                    NormalizedTick(CID_MES, False, t_1815 + 10, 5951.0, 1.0),
                    now_utc=t_1815 + 1,
                )
                svc._aggregator.mark_active_open_bars_incomplete(CID_MES, False)

                (
                    had_gap,
                    backfill_start_1m,
                    eff_recon_1m,
                    _,
                    non_blocking_spans,
                ) = await svc._recover_single_timeframe_rest(
                    cid=CID_MES,
                    c_state=c_state,
                    tf="1m",
                    eff_now=t_1815 + 1,
                    expected_gen=svc._generation,
                    pending_by_contract={},
                )
                assert svc._aggregator.get_open_bar(CID_MES, False, "1m") is None
                assert eff_recon_1m.open_bar is None
                assert ws_events == []

                await svc._recover_higher_timeframes_from_1m(
                    cid=CID_MES,
                    c_state=c_state,
                    higher_tfs=("15m",),
                    backfill_start_1m=backfill_start_1m,
                    recon_1m=eff_recon_1m,
                    eff_now=t_1815 + 1,
                    had_1m_gap=had_gap,
                    expected_gen=svc._generation,
                    non_blocking_1m_gap_spans=non_blocking_spans,
                )
                assert all(e[1] < t_1815 for e in ws_events)
                assert svc._aggregator.get_open_bar(CID_MES, False, "15m") is None
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


def test_r6_p1_01_reconcile_from_1m_bars_empty_inputs_preserves_unexpired_htf_grace() -> None:
    """Contract: reconcile_from_1m_bars with empty closed_1m_bars and open_1m_bar=None at
    18:15:01 preserves unexpired 15m@18:00 in _grace_open_bars.

    Defect caught (P1-01): Early return in `if not dedup_1m:` exited before restoring
    eligible unexpired pre_grace and pre_future entries.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)

    agg = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 2.0), now_utc=t_1814 + 10)
    agg.process_tick(NormalizedTick(CID_MES, False, t_1815 + 5, 5951.0, 1.0), now_utc=t_1815 + 1)
    assert agg.has_grace_open_bar(CID_MES, False, "15m") is True

    recon = agg.reconcile_from_1m_bars(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="15m",
        closed_1m_bars=[],
        open_1m_bar=None,
        now_utc=t_1815 + 1,
        root_symbol="MES",
    )
    assert agg.has_grace_open_bar(CID_MES, False, "15m") is True
    assert agg._grace_open_bars[(CID_MES, False, "15m")].bar.time == t_1800
    assert recon.open_bar is not None and recon.open_bar.bar.time == t_1815


def test_r6_p1_02_reconcile_from_1m_bars_respects_grace_for_full_and_partial_htf() -> None:
    """Contract: At 18:15:01 (grace=2s, deadline=18:15:02), reconcile_from_1m_bars neither
    finalizes 15m@18:00 early (with all 15 1m bars) nor rejects it as incomplete_htf_source_bars
    (with partial 14 or 0 1m bars).

    Defect caught (P1-02): Using raw is_bar_closed instead of grace-aware _is_bucket_due
    and raw eff_now in _collect_empty_elapsed_htf_buckets.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1815 = t_1800 + (15 * 60)
    bars_full = [
        OHLCVBar(t_1800 + (i * 60), 5950.0, 5951.0, 5949.0, 5950.5, 2.0, is_closed=True)
        for i in range(15)
    ]
    open_1815 = OHLCVBar(t_1815, 5951.0, 5951.0, 5951.0, 5951.0, 1.0, is_closed=False)

    agg_full = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    recon_full = agg_full.reconcile_from_1m_bars(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="15m",
        closed_1m_bars=bars_full,
        open_1m_bar=open_1815,
        now_utc=t_1815 + 1,
        root_symbol="MES",
        covered_start_utc=t_1800,
    )
    assert recon_full.closed_bars == ()
    assert recon_full.rejected_bars == ()

    agg_part = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    recon_part = agg_part.reconcile_from_1m_bars(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="15m",
        closed_1m_bars=bars_full[:14],
        open_1m_bar=open_1815,
        now_utc=t_1815 + 1,
        root_symbol="MES",
        covered_start_utc=t_1800,
    )
    assert recon_part.closed_bars == ()
    assert recon_part.rejected_bars == ()

    agg_empty = BarAggregator(timeframes=("1m", "15m"), late_tick_grace_sec=2)
    recon_empty_before_dl = agg_empty.reconcile_from_1m_bars(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="15m",
        closed_1m_bars=[],
        open_1m_bar=open_1815,
        now_utc=t_1815 + 1,
        root_symbol="MES",
        covered_start_utc=t_1800,
    )
    assert recon_empty_before_dl.rejected_bars == ()

    recon_empty_at_dl = agg_empty.reconcile_from_1m_bars(
        contract_id=CID_MES,
        live_mode=False,
        timeframe="15m",
        closed_1m_bars=[],
        open_1m_bar=open_1815,
        now_utc=t_1815 + 2,
        root_symbol="MES",
        covered_start_utc=t_1800,
    )
    assert len(recon_empty_at_dl.rejected_bars) == 1
    assert recon_empty_at_dl.rejected_bars[0][0] == t_1800


@pytest.mark.asyncio
async def test_r6_p1_03_recovery_across_deadline_groups_coincident_1m_and_15m_closes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: When 1m and 15m grace closes both cross 18:15:02 during recovery while HTF
    Parquet read hits a barrier, 1m@18:14 is NOT emitted before 15m@18:00 — both are enqueued
    in one coincident batch so 15m@18:00 broadcasts ahead of 1m@18:14.

    Defect caught (P1-03): Immediate _enqueue_live_persist_events(flushed_grace) inside
    _recover_single_timeframe_rest split coincident (1m, 15m) closes across separate batches.
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    clock_ref = [t_1815 + 1]
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=True, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        broadcaster = WsBroadcaster()
        ws_events: list[tuple[str, int, bool]] = []
        orig_pub = broadcaster.publish_bar
        monkeypatch.setattr(
            broadcaster,
            "publish_bar",
            lambda evt: (
                ws_events.append((evt.timeframe, evt.bar.time, evt.bar.is_closed)),
                orig_pub(evt),
            )[1],
        )

        def _rest_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-r6-p103"})
            if request.url.path == "/api/History/retrieveBars":
                clock_ref[0] = t_1815 + 2
                bars = [
                    OHLCVBar(t_1813, 5949.0, 5950.0, 5948.5, 5949.5, 4.0, is_closed=True)
                ]
                return httpx.Response(200, json={"success": True, "bars": _bar_wire_payload(bars)})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(_rest_handler)) as client:
            auth = TopstepAuthService(settings, client)
            await auth.login("alice", "key-r6-p103")
            rest = TopstepRestClient(settings, auth, client)
            svc = LiveFeedService(
                settings,
                auth,
                rest,
                parquet_store,
                sqlite_store,
                broadcaster=broadcaster,
                signalr_hub=cast(Any, _StubHub(connected=True)),
                recovery_timeframes=("1m", "15m"),
                clock=lambda: clock_ref[0],
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._last_connected_utc = t_1800
                c_state = svc._contracts[CID_MES]
                c_state.subscribed_at_utc = t_1800
                svc._record_gap_bucket(c_state, "1m", t_1813)

                # Stage complete 1m@18:14 and 15m@18:00 in _grace_open_bars before recovery.
                svc._aggregator.process_tick(
                    NormalizedTick(CID_MES, False, t_1814 + 10, 5950.0, 2.0),
                    now_utc=t_1814 + 10,
                )
                svc._aggregator.process_tick(
                    NormalizedTick(CID_MES, False, t_1815 + 5, 5951.0, 1.0),
                    now_utc=t_1815 + 1,
                )

                htf_read_entered = asyncio.Event()
                release_htf_read = asyncio.Event()
                orig_read = parquet_store.read_bars

                async def _gated_htf_read(key: Any, *args: Any, **kwargs: Any) -> Any:
                    if kwargs.get("start_ts") == t_1800 and not htf_read_entered.is_set():
                        htf_read_entered.set()
                        await asyncio.wait_for(release_htf_read.wait(), timeout=2.0)
                    return await orig_read(key, *args, **kwargs)

                monkeypatch.setattr(parquet_store, "read_bars", _gated_htf_read)

                rec_task = asyncio.create_task(svc._run_recovery_impl())
                await asyncio.wait_for(htf_read_entered.wait(), timeout=2.0)
                await asyncio.sleep(0.03)
                assert ("1m", t_1814, True) not in ws_events

                release_htf_read.set()
                await asyncio.wait_for(rec_task, timeout=2.0)
                await svc.flush_pending_tasks()

                assert ("15m", t_1800, True) in ws_events
                assert ("1m", t_1814, True) in ws_events
                assert ws_events.index(("15m", t_1800, True)) < ws_events.index(
                    ("1m", t_1814, True)
                )
            finally:
                release_htf_read.set()
                await svc.stop()
    finally:
        sqlite_store.close()


@pytest.mark.asyncio
async def test_r6_p1_04_live_tick_discarding_incomplete_open_bar_increments_forming_rev(
    tmp_path: Path,
) -> None:
    """Contract: When process_tick accepts a tick that discards an incomplete open/grace bar
    while returning events=(), both _ingest_live_tick_sync and _process_live_tick increment
    self._forming_revs[k_rev].

    Defect caught (P1-04): Guarding _forming_revs increment only on `res.events` left
    forming_rev stale when incomplete open bars were discarded with events=().
    """
    t_1800 = _et_ts(2026, 11, 10, 18, 0, 0)
    t_1813 = t_1800 + (13 * 60)
    t_1814 = t_1800 + (14 * 60)
    t_1815 = t_1800 + (15 * 60)
    settings = Settings(data_dir=tmp_path / "data", signalr_enabled=False, late_tick_grace_sec=2)
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
        async with httpx.AsyncClient() as client:
            auth = TopstepAuthService(settings, client)
            svc = LiveFeedService(
                settings,
                auth,
                cast(Any, object()),
                parquet_store,
                sqlite_store,
                recovery_timeframes=("1m",),
                clock=lambda: t_1815 + 2,
                monotonic_clock=lambda: 100.0,
            )
            try:
                await svc.set_active_contracts([CID_MES], live_mode=False)
                svc._contracts[CID_MES].state = "LIVE"
                svc._feed_state = "LIVE"
                k_rev = (CID_MES, False)

                # Case A: _ingest_live_tick_sync with events=() discarding incomplete open bar.
                svc._aggregator.set_last_closed_time(
                    CID_MES, False, "1m", t_1813, authoritative=True
                )
                svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 10, 5950.0, 1.0, "GatewayTrade", 100.0
                    ),
                    now_utc=t_1814 + 10,
                )
                svc._aggregator.mark_active_open_bars_incomplete(CID_MES, False)
                rev_before_sync = svc._forming_revs.get(k_rev, 0)
                evts_sync = svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1813 + 30, 5949.0, 1.0, "GatewayTrade", 101.0
                    ),
                    now_utc=t_1815 + 2,
                )
                assert evts_sync == []
                assert svc._forming_revs.get(k_rev, 0) == rev_before_sync + 1

                # Case B: async _process_live_tick with events=() discarding incomplete open bar.
                svc._ingest_live_tick_sync(
                    SignalRTickEvent(
                        CID_MES, False, t_1814 + 10, 5950.0, 1.0, "GatewayTrade", 102.0
                    ),
                    now_utc=t_1814 + 10,
                )
                svc._aggregator.mark_active_open_bars_incomplete(CID_MES, False)
                rev_before_async = svc._forming_revs.get(k_rev, 0)
                await svc._process_live_tick(
                    SignalRTickEvent(
                        CID_MES, False, t_1813 + 30, 5949.0, 1.0, "GatewayTrade", 103.0
                    ),
                    now_utc=t_1815 + 2,
                    expected_gen=svc._generation,
                )
                assert svc._forming_revs.get(k_rev, 0) == rev_before_async + 1
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()
