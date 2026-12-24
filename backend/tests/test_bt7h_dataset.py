"""Value-first tests for Milestone 1 WP4: BT_7H dataset, MFE/MAE, scan queue, and export."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import sqlite3
import sys
import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from argon2 import PasswordHasher

from app.config import Settings
from app.engine.alert_engine import AlertEngine
from app.engine.bar_aggregator import AggregatedBarEvent
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone, compute_bt7h_zone_id
from app.engine.bt7h_signals import (
    BT7H_STRATEGY_ID,
    BT7HCaseType,
    build_mtf_feature_snapshot,
    classify_bt7h_135m_case,
    compute_bt7h_event_id,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import DEFAULT_MIN_BAR_TIMESTAMP, OHLCVBar
from app.engine.session_calendar import (
    NY_TZ,
    bucket_bounds,
    first_bucket_open_at_or_after,
    has_open_session_in_range,
)
from app.main import create_app
from app.notify.telegram import TelegramClient
from app.services import bt7h_dataset_service as dataset_mod
from app.services.alert_service import AlertService
from app.services.bt7h_dataset_service import (
    Bt7hDatasetService,
    Bt7hScanJobNotFoundError,
    Bt7hScanQueueFullError,
    compute_forward_excursions,
    format_bt7h_events_csv,
    sanitize_csv_cell,
)
from app.services.history_service import HistoryBackfillService, HistoryQueryResult
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import (
    Bt7hHistoricalEventInput,
    Bt7hWriteAbortedError,
    SqliteStore,
)
from app.topstep.auth import TopstepAuthService
from app.topstep.rest_client import TopstepRestClient

TEST_PASSWORD = "wp4-dataset-passphrase"
TEST_PASSWORD_HASH = PasswordHasher().hash(TEST_PASSWORD)


def _et_ts(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, second, tzinfo=NY_TZ).timestamp())


def _bar(
    ts: int,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    volume: float = 100.0,
    *,
    is_closed: bool = True,
) -> OHLCVBar:
    return OHLCVBar(
        time=ts,
        open=open_p,
        high=high_p,
        low=low_p,
        close=close_p,
        volume=volume,
        is_closed=is_closed,
    )


def _sample_zone(
    *,
    kind: str = "LOW",
    mid: float = 6000.0,
    contract_id: str = "CON.F.US.MES.Z26",
    live_mode: bool = True,
    bar1_time: int | None = None,
    bar2_time: int | None = None,
) -> BT7HZone:
    b1 = bar1_time if bar1_time is not None else _et_ts(2026, 11, 9, 18, 0)
    b2 = bar2_time if bar2_time is not None else _et_ts(2026, 11, 10, 0, 45)
    _, act_close = bucket_bounds(b2, "405m", root_symbol="MES")
    zone_kind = "LOW" if kind == "LOW" else "HIGH"
    return BT7HZone(
        zone_id=compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=live_mode,
            contract_id=contract_id,
            calculation_version=BT7H_CALCULATION_VERSION,
            kind=zone_kind,
            bar1_time_utc=b1,
            bar2_time_utc=b2,
        ),
        kind=zone_kind,
        provider="topstepx",
        live_mode=live_mode,
        contract_id=contract_id,
        calculation_version=BT7H_CALCULATION_VERSION,
        bar1_time_utc=b1,
        bar2_time_utc=b2,
        activated_at_close_utc=act_close,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=mid - 10.0,
        mid=mid,
        top=mid + 10.0,
        status="ACTIVE",
    )


def _closed_series(
    *,
    start_ts: int,
    tf: str,
    count: int,
    base_price: float = 6000.0,
    root_symbol: str = "MES",
) -> list[OHLCVBar]:
    bars: list[OHLCVBar] = []
    cur = first_bucket_open_at_or_after(start_ts, tf)
    while len(bars) < count:
        b_start, b_end = bucket_bounds(cur, tf, root_symbol=root_symbol)
        if has_open_session_in_range(b_start, b_end, root_symbol=root_symbol):
            idx = len(bars)
            phase = idx % 14
            offset = (phase - 6) * 1.5
            o = base_price + offset
            c = o + (2.0 if phase >= 6 else -2.0)
            h = max(o, c) + 1.25
            low_p = min(o, c) - 1.25
            bars.append(_bar(b_start, o, h, low_p, c, volume=100.0 + idx * 5.0))
        next_cur = first_bucket_open_at_or_after(b_end, tf)
        cur = next_cur if next_cur > cur else cur + 60
    return bars


@asynccontextmanager
async def _async_client(tmp_path: Path) -> AsyncIterator[tuple[httpx.AsyncClient, Any]]:
    settings = Settings(
        app_password_hash=TEST_PASSWORD_HASH,
        data_dir=tmp_path / "data",
        signalr_enabled=False,
        alert_scanner_enabled=False,
        alert_dispatcher_enabled=False,
        topstepx_api_key="SECRET_TOPSTEP_KEY_DO_NOT_LEAK",
        telegram_bot_token="SECRET_TG_TOKEN_DO_NOT_LEAK",
        telegram_chat_id="SECRET_CHAT_ID_DO_NOT_LEAK",
    )
    upstream = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(404, json={}))
    )
    tg_client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"ok": True}))
    )
    app = create_app(
        settings=settings,
        http_client=upstream,
        telegram_http_client=tg_client,
    )
    try:
        async with app.router.lifespan_context(app):
            asgi = httpx.ASGITransport(app=app, client=("127.0.0.1", 54321))
            async with httpx.AsyncClient(
                transport=asgi,
                base_url="http://127.0.0.1:8000",
            ) as client:
                yield client, app
    finally:
        await tg_client.aclose()
        await upstream.aclose()


async def _login(client: httpx.AsyncClient) -> str:
    resp = await client.post("/api/auth/login", json={"password": TEST_PASSWORD})
    assert resp.status_code == 200
    return str(resp.json()["csrf_token"])


async def test_upsert_bt7h_historical_events_batch_non_destructive_and_atomic(
    tmp_path: Path,
) -> None:
    """Contract: Historical batch upsert enriches MFE/MAE & flags without touching live claims.

    Defect caught: Historical scan resetting observed_live/is_first_in_zone/outbox_id, creating
    spurious alert_outbox rows, or committing partial batches on validation error (F-05).
    """
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        zone = _sample_zone(kind="LOW", mid=6000.0, live_mode=True)
        bars_15m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="15m", count=180)
        bars_45m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="45m", count=60)
        bars_135m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="135m", count=30)
        bars_405m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="405m", count=10)

        prev_1 = bars_135m[20]
        t_curr_1 = prev_1.time + 8100
        curr_1 = _bar(t_curr_1, 6001.0, 6004.0, 5999.0, 6003.0, volume=250.0)
        _, close_1 = bucket_bounds(curr_1.time, "135m", root_symbol="MES")
        bars_135m_for_snap = [*bars_135m[:21], curr_1]
        snap_1_live = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": bars_15m,
                "45m": bars_45m,
                "135m": bars_135m_for_snap,
                "405m": bars_405m,
            },
            zone=zone,
            prev_135m=prev_1,
            curr_135m=curr_1,
            trigger_close_utc=close_1,
            tick_size=0.25,
            root_symbol="MES",
            extra_quality_flags={"live_captured": True},
        )
        evt_id_1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version=zone.calculation_version,
            zone_id=zone.zone_id,
            bar_135m_time_utc=curr_1.time,
        )
        res_live_1 = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id_1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=curr_1,
            bar_135m_close_utc=close_1,
            snapshot=snap_1_live,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=zone.calculation_version,
            direction="LONG",
            payload_text=f"BT7H test alert {evt_id_1}",
            created_at_utc=close_1,
            expires_at_utc=close_1 + 90,
        )
        assert res_live_1.claimed_first_in_zone is True
        assert res_live_1.outbox_result is not None
        outbox_id_1 = res_live_1.outbox_result.record.id
        await sqlite_store.mark_outbox_delivered(outbox_id_1, now_utc=close_1 + 2)

        # Second live event in same zone (is_first_in_zone=False, outbox_id=None).
        t_curr_2 = curr_1.time + 8100
        curr_2 = _bar(t_curr_2, 6002.0, 6003.0, 5999.5, 6001.5, volume=210.0)
        _, close_2 = bucket_bounds(curr_2.time, "135m", root_symbol="MES")
        snap_2_live = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": bars_15m,
                "45m": bars_45m,
                "135m": [*bars_135m_for_snap, curr_2],
                "405m": bars_405m,
            },
            zone=zone,
            prev_135m=curr_1,
            curr_135m=curr_2,
            trigger_close_utc=close_2,
            tick_size=0.25,
            root_symbol="MES",
        )
        evt_id_2 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version=zone.calculation_version,
            zone_id=zone.zone_id,
            bar_135m_time_utc=curr_2.time,
        )
        res_live_2 = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id_2,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_2_STRONG_REVERSE",
            curr_135m=curr_2,
            bar_135m_close_utc=close_2,
            snapshot=snap_2_live,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=zone.calculation_version,
            direction="LONG",
            payload_text=f"BT7H test alert {evt_id_2}",
            created_at_utc=close_2,
            expires_at_utc=close_2 + 90,
        )
        assert res_live_2.claimed_first_in_zone is False
        assert res_live_2.event.is_first_in_zone is False
        assert res_live_2.event.outbox_id is None

        # Historical batch with evt_1 (conflict), evt_2 (conflict), and evt_3 (new historical-only).
        snap_1_hist = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": bars_15m,
                "45m": bars_45m,
                "135m": bars_135m_for_snap,
                "405m": bars_405m,
            },
            zone=zone,
            prev_135m=prev_1,
            curr_135m=curr_1,
            trigger_close_utc=close_1,
            tick_size=0.25,
            root_symbol="MES",
            extra_quality_flags={"historical_backfill": True},
        )
        t_curr_3 = curr_2.time + 8100
        curr_3 = _bar(t_curr_3, 6001.0, 6003.5, 5998.5, 6002.5, volume=190.0)
        _, close_3 = bucket_bounds(curr_3.time, "135m", root_symbol="MES")
        evt_id_3 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version=zone.calculation_version,
            zone_id=zone.zone_id,
            bar_135m_time_utc=curr_3.time,
        )
        batch_res = await sqlite_store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_id_1,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone.contract_id,
                    zone=zone,
                    case_type="CASE_1_SUPER_REVERSE",
                    curr_135m=curr_1,
                    bar_135m_close_utc=close_1,
                    snapshot=snap_1_hist,
                    updated_at_utc=close_3 + 100,
                    mfe_1bar_ticks=12.0,
                    mae_1bar_ticks=4.0,
                    horizon_1bar_complete=True,
                    mfe_3bar_ticks=20.0,
                    mae_3bar_ticks=8.0,
                    horizon_3bar_complete=True,
                    mfe_6bar_ticks=None,
                    mae_6bar_ticks=None,
                    horizon_6bar_complete=False,
                ),
                Bt7hHistoricalEventInput(
                    event_id=evt_id_2,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone.contract_id,
                    zone=zone,
                    case_type="CASE_2_STRONG_REVERSE",
                    curr_135m=curr_2,
                    bar_135m_close_utc=close_2,
                    snapshot=snap_2_live,
                    updated_at_utc=close_3 + 100,
                    mfe_1bar_ticks=6.0,
                    mae_1bar_ticks=2.0,
                    horizon_1bar_complete=True,
                ),
                Bt7hHistoricalEventInput(
                    event_id=evt_id_3,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone.contract_id,
                    zone=zone,
                    case_type="CASE_1_SUPER_REVERSE",
                    curr_135m=curr_3,
                    bar_135m_close_utc=close_3,
                    snapshot=snap_1_hist,
                    updated_at_utc=close_3 + 100,
                    mfe_1bar_ticks=4.0,
                    mae_1bar_ticks=0.0,
                    horizon_1bar_complete=True,
                ),
            ]
        )
        assert batch_res.inserted == 1
        assert batch_res.updated == 2
        assert batch_res.total == 3

        ev1 = await sqlite_store.get_bt7h_signal_event(evt_id_1)
        assert ev1 is not None
        assert ev1.observed_live is True
        assert ev1.observed_historical is True
        assert ev1.is_first_in_zone is True
        assert ev1.outbox_id == outbox_id_1
        assert ev1.telegram_status == "DELIVERED"
        assert ev1.telegram_sent is True
        assert ev1.mfe_1bar_ticks == 12.0
        assert ev1.mae_1bar_ticks == 4.0
        assert ev1.horizon_1bar_complete is True
        assert ev1.mfe_3bar_ticks == 20.0
        assert ev1.mae_3bar_ticks == 8.0
        assert ev1.horizon_3bar_complete is True
        assert ev1.mfe_6bar_ticks is None
        assert ev1.mae_6bar_ticks is None
        assert ev1.horizon_6bar_complete is False
        merged_flags = json.loads(ev1.quality_flags_json)
        assert merged_flags["live_captured"] is True
        assert merged_flags["historical_backfill"] is True

        ev2 = await sqlite_store.get_bt7h_signal_event(evt_id_2)
        assert ev2 is not None
        assert ev2.observed_live is True
        assert ev2.observed_historical is True
        assert ev2.is_first_in_zone is False
        assert ev2.outbox_id is None
        assert ev2.telegram_sent is False
        assert ev2.mfe_1bar_ticks == 6.0

        ev3 = await sqlite_store.get_bt7h_signal_event(evt_id_3)
        assert ev3 is not None
        assert ev3.observed_live is False
        assert ev3.observed_historical is True
        assert ev3.is_first_in_zone is False
        assert ev3.outbox_id is None
        assert ev3.telegram_status is None
        assert ev3.telegram_sent is False

        # Verify zero extra rows in alert_outbox or bt7h_zone_alert_claims.
        with sqlite3.connect(tmp_path / "meta.db") as raw_conn:
            outbox_cnt = raw_conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0]
            claims_cnt = raw_conn.execute(
                "SELECT COUNT(*) FROM bt7h_zone_alert_claims"
            ).fetchone()[0]
            assert outbox_cnt == 1
            assert claims_cnt == 1

        # Verify batch rollback when an invalid item (negative MFE) appears after a valid item.
        t_curr_4 = curr_3.time + 8100
        curr_4 = _bar(t_curr_4, 6001.0, 6003.5, 5998.5, 6002.5, volume=190.0)
        t_curr_5 = curr_4.time + 8100
        curr_5 = _bar(t_curr_5, 6001.0, 6003.5, 5998.5, 6002.5, volume=190.0)
        evt_id_4 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version=zone.calculation_version,
            zone_id=zone.zone_id,
            bar_135m_time_utc=curr_4.time,
        )
        evt_id_5 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version=zone.calculation_version,
            zone_id=zone.zone_id,
            bar_135m_time_utc=curr_5.time,
        )
        with pytest.raises(ValueError, match=">= 0"):
            await sqlite_store.upsert_bt7h_historical_events_batch(
                [
                    Bt7hHistoricalEventInput(
                        event_id=evt_id_4,
                        provider="topstepx",
                        live_mode=True,
                        symbol="MES",
                        contract_id=zone.contract_id,
                        zone=zone,
                        case_type="CASE_1_SUPER_REVERSE",
                        curr_135m=curr_4,
                        bar_135m_close_utc=curr_4.time + 8100,
                        snapshot=snap_1_hist,
                        updated_at_utc=curr_5.time + 8100,
                    ),
                    Bt7hHistoricalEventInput(
                        event_id=evt_id_5,
                        provider="topstepx",
                        live_mode=True,
                        symbol="MES",
                        contract_id=zone.contract_id,
                        zone=zone,
                        case_type="CASE_1_SUPER_REVERSE",
                        curr_135m=curr_5,
                        bar_135m_close_utc=curr_5.time + 8100,
                        snapshot=snap_1_hist,
                        updated_at_utc=curr_5.time + 8100,
                        mfe_1bar_ticks=-1.0,
                        horizon_1bar_complete=True,
                    ),
                ]
            )
        assert await sqlite_store.get_bt7h_signal_event(evt_id_4) is None
        assert await sqlite_store.get_bt7h_signal_event(evt_id_5) is None
    finally:
        sqlite_store.close()


def test_compute_forward_excursions_hand_derived_low_and_high_and_gaps() -> None:
    """Contract: +1/+3/+6 MFE/MAE are direction-aware, >= 0 from trigger close, and NULL on gaps.

    Defect caught: Including trigger bar in horizon, fabricating 0.0 on missing/defective bars,
    inverting HIGH/LOW signs, or breaking contiguity across weekend closed sessions (D-02, F-08).
    """
    # Friday Nov 13, 2026 16:30 ET -> closes 17:00 ET; next open bar is Sunday Nov 15 18:00 ET!
    t_trig = _et_ts(2026, 11, 13, 16, 30)
    # ref_price = 6000.0 (extreme trigger wick excluded from horizon)
    curr = _bar(t_trig, 5998.0, 6008.0, 5990.0, 6000.0)

    # Generate 6 contiguous open-session 135m slots starting Sunday 18:00 ET (across weekend).
    slots: list[int] = []
    cur = first_bucket_open_at_or_after(_et_ts(2026, 11, 15, 18, 0), "135m")
    for _ in range(6):
        _, b_end = bucket_bounds(cur, "135m", root_symbol="MES")
        slots.append(cur)
        cur = b_end

    # Hand-derived bars for LOW (long bias), tick_size=0.25:
    # +1: high=6002.50 (+10 ticks), low=5999.00 (-4 ticks) -> MFE=10, MAE=4
    # +3: max_high=6005.00 (+20 ticks), min_low=5998.50 (-6 ticks) -> MFE=20, MAE=6
    # +6: max_high=6006.25 (+25 ticks), min_low=5997.00 (-12 ticks) -> MFE=25, MAE=12
    future_bars = [
        _bar(slots[0], 6000.0, 6002.50, 5999.00, 6001.50),
        _bar(slots[1], 6001.5, 6005.00, 6000.00, 6003.00),
        _bar(slots[2], 6003.0, 6004.00, 5998.50, 5999.50),
        _bar(slots[3], 5999.5, 6001.00, 5997.00, 5998.00),
        _bar(slots[4], 5998.0, 6006.25, 5998.00, 6005.00),
        _bar(slots[5], 6005.0, 6005.50, 6001.00, 6004.00),
    ]

    low_res = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=curr,
        subsequent_bars_135m=future_bars,
        tick_size=0.25,
        root_symbol="MES",
    )
    assert low_res.horizon_1bar_complete is True
    assert low_res.mfe_1bar_ticks == pytest.approx(10.0)
    assert low_res.mae_1bar_ticks == pytest.approx(4.0)
    assert low_res.horizon_3bar_complete is True
    assert low_res.mfe_3bar_ticks == pytest.approx(20.0)
    assert low_res.mae_3bar_ticks == pytest.approx(6.0)
    assert low_res.horizon_6bar_complete is True
    assert low_res.mfe_6bar_ticks == pytest.approx(25.0)
    assert low_res.mae_6bar_ticks == pytest.approx(12.0)
    assert low_res.quality_flags == {}

    # HIGH (short bias) on MGC (tick_size=0.10), ref_price=2600.0:
    # All bars strictly below 2600.0 in bar 1 -> MAE clamped to 0.0!
    t_mgc = _et_ts(2026, 11, 10, 0, 45)
    curr_mgc = _bar(t_mgc, 2602.0, 2605.0, 2599.5, 2600.0)
    mgc_slots: list[int] = []
    cur_m = t_mgc + 8100
    for _ in range(6):
        _, b_end = bucket_bounds(cur_m, "135m", root_symbol="MGC")
        mgc_slots.append(cur_m)
        cur_m = b_end
    mgc_future = [
        _bar(mgc_slots[0], 2599.8, 2599.9, 2598.5, 2599.0),  # MFE=(2600-2598.5)/0.1=15, MAE=0
        _bar(mgc_slots[1], 2599.0, 2601.2, 2598.8, 2600.5),
        _bar(mgc_slots[2], 2600.5, 2601.5, 2597.0, 2598.0),  # +3: MFE=30, MAE=15
        _bar(mgc_slots[3], 2598.0, 2599.0, 2597.5, 2598.5),
        _bar(mgc_slots[4], 2598.5, 2602.0, 2598.0, 2601.0),
        _bar(mgc_slots[5], 2601.0, 2602.5, 2596.5, 2597.0),  # +6: MFE=35, MAE=25
    ]
    high_res = compute_forward_excursions(
        zone_kind="HIGH",
        curr_135m=curr_mgc,
        subsequent_bars_135m=mgc_future,
        tick_size=0.10,
        root_symbol="MGC",
    )
    assert high_res.horizon_1bar_complete is True
    assert high_res.mfe_1bar_ticks == pytest.approx(15.0)
    assert high_res.mae_1bar_ticks == pytest.approx(0.0)
    assert high_res.horizon_3bar_complete is True
    assert high_res.mfe_3bar_ticks == pytest.approx(30.0)
    assert high_res.mae_3bar_ticks == pytest.approx(15.0)
    assert high_res.horizon_6bar_complete is True
    assert high_res.mfe_6bar_ticks == pytest.approx(35.0)
    assert high_res.mae_6bar_ticks == pytest.approx(25.0)

    # Gap scenario 1: +1 complete, slot[1] missing (open-session gap) -> +3/+6 NULL.
    gap_res = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=curr,
        subsequent_bars_135m=[future_bars[0], *future_bars[2:]],
        tick_size=0.25,
        root_symbol="MES",
    )
    assert gap_res.horizon_1bar_complete is True
    assert gap_res.mfe_1bar_ticks == pytest.approx(10.0)
    assert gap_res.mae_1bar_ticks == pytest.approx(4.0)
    assert gap_res.horizon_3bar_complete is False
    assert gap_res.mfe_3bar_ticks is None
    assert gap_res.mae_3bar_ticks is None
    assert gap_res.horizon_6bar_complete is False
    assert gap_res.mfe_6bar_ticks is None
    assert gap_res.mae_6bar_ticks is None
    assert gap_res.quality_flags["horizon_3bar_incomplete"] is True
    assert gap_res.quality_flags["horizon_3bar_incomplete_reason"] == "open_session_gap"

    # Gap scenario 2: +1 complete, slot[2] intersects defective coverage -> +3/+6 NULL.
    _, slot2_end = bucket_bounds(slots[2], "135m", root_symbol="MES")
    def_res = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=curr,
        subsequent_bars_135m=future_bars,
        tick_size=0.25,
        root_symbol="MES",
        defective_ranges=[(slots[2], slot2_end)],
    )
    assert def_res.horizon_1bar_complete is True
    assert def_res.horizon_3bar_complete is False
    assert def_res.mfe_3bar_ticks is None
    assert def_res.horizon_6bar_complete is False
    assert def_res.mfe_6bar_ticks is None
    assert def_res.quality_flags["horizon_3bar_incomplete_reason"] == "defective_coverage"

    # Dataset end truncation: 4 bars available -> +1 & +3 complete, +6 NULL.
    trunc_res = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=curr,
        subsequent_bars_135m=future_bars[:4],
        tick_size=0.25,
        root_symbol="MES",
    )
    assert trunc_res.horizon_1bar_complete is True
    assert trunc_res.horizon_3bar_complete is True
    assert trunc_res.horizon_6bar_complete is False
    assert trunc_res.mfe_6bar_ticks is None
    assert trunc_res.mae_6bar_ticks is None
    assert trunc_res.quality_flags["horizon_6bar_incomplete_reason"] == "insufficient_bars"


async def test_historical_scan_causal_evaluation_parity_gap_clearing_and_idempotency(
    tmp_path: Path,
) -> None:
    """Contract: Historical scan matches live MTF math, clears across 405m gaps, and is idempotent.

    Defect caught: MTF look-ahead, mismatch vs build_mtf_feature_snapshot, failure to expire
    zones at 405m defective gaps, duplicate rows on rescan, or writing Telegram outbox (F-02..F-08).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        # Build clean 405m, 135m, 45m, 15m bars starting Nov 8, 2026 18:00 ET.
        # Ensure 20+ warmup bars on all timeframes before trigger.
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=1200, base_price=6000.0)
        bars_45m = _closed_series(start_ts=t0, tf="45m", count=400, base_price=6000.0)
        bars_135m = _closed_series(start_ts=t0, tf="135m", count=140, base_price=6000.0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=32, base_price=6000.0)

        # Force bars_405m[20] Red and bars_405m[21] Green with huge range so zone stays ACTIVE.
        # Keep subsequent 405m bars closing >= mid until bar 25 is marked CORRUPTED.
        b20_t = bars_405m[20].time
        b21_t = bars_405m[21].time
        bars_405m[20] = _bar(b20_t, 6010.0, 6012.0, 5995.0, 5998.0, volume=1000.0)
        bars_405m[21] = _bar(b21_t, 5998.0, 6022.0, 5997.0, 6020.0, volume=1200.0)
        # Zone LOW: bot = 5998.0, top = 6020.0, mid = 6009.0.
        for idx in range(22, 32):
            bars_405m[idx] = _bar(
                bars_405m[idx].time, 6012.0, 6018.0, 6010.0, 6015.0, volume=900.0
            )

        _, b21_end = bucket_bounds(b21_t, "405m", root_symbol="MES")
        # Find 135m bars after b21_end (while zone is ACTIVE) and before bars_405m[25].
        b25_t = bars_405m[25].time
        _, b25_end = bucket_bounds(b25_t, "405m", root_symbol="MES")

        # Mark bars_405m[25] CORRUPTED so any zone active before b25 is expired at b25_end!
        await sqlite_store.record_coverage(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            b25_t,
            b25_end,
            status="CORRUPTED",
            quarantined_count=1,
        )

        # Pick trigger 135m bar strictly inside [b21_end, b25_t) with contiguous prev and +6 future.
        trig_idx = next(
            i for i, b in enumerate(bars_135m) if b.time >= b21_end + 8100 and b.time < b25_t - 8100
        )
        bars_135m[trig_idx - 1] = _bar(
            bars_135m[trig_idx - 1].time, 6013.0, 6015.0, 6010.0, 6011.0, volume=400.0
        )
        # Trigger bar sweeps mid=6009.0 and closes bullish at 6012.0 (CASE_1_SUPER_REVERSE).
        bars_135m[trig_idx] = _bar(
            bars_135m[trig_idx].time, 6010.0, 6014.0, 6007.5, 6012.0, volume=550.0
        )
        # Subsequent 6 bars with hand-verifiable highs/lows relative to ref=6012.0:
        bars_135m[trig_idx + 1] = _bar(
            bars_135m[trig_idx + 1].time, 6012.0, 6015.0, 6011.0, 6014.0, volume=300.0
        )  # +1: MFE=(6015-6012)/0.25=12, MAE=(6012-6011)/0.25=4
        bars_135m[trig_idx + 2] = _bar(
            bars_135m[trig_idx + 2].time, 6014.0, 6016.0, 6011.5, 6013.0, volume=300.0
        )
        bars_135m[trig_idx + 3] = _bar(
            bars_135m[trig_idx + 3].time, 6013.0, 6014.0, 6010.0, 6011.0, volume=300.0
        )  # +3: MFE=16, MAE=8
        bars_135m[trig_idx + 4] = _bar(
            bars_135m[trig_idx + 4].time, 6011.0, 6013.0, 6009.5, 6010.5, volume=300.0
        )
        bars_135m[trig_idx + 5] = _bar(
            bars_135m[trig_idx + 5].time, 6010.5, 6017.5, 6010.0, 6016.5, volume=300.0
        )
        bars_135m[trig_idx + 6] = _bar(
            bars_135m[trig_idx + 6].time, 6016.5, 6017.0, 6013.0, 6015.0, volume=300.0
        )  # +6: MFE=22, MAE=10

        # Construct a post-gap 135m bar after b25_end that would sweep mid=6009.0 if the pre-gap
        # zone had NOT been cleared by the CORRUPTED 405m gap!
        post_gap_idx = next(
            i for i, b in enumerate(bars_135m) if b.time >= b25_end + 8100 and i > trig_idx + 6
        )
        bars_135m[post_gap_idx] = _bar(
            bars_135m[post_gap_idx].time, 6010.0, 6013.0, 6007.0, 6012.0, volume=500.0
        )

        # Keep remaining bars_135m above mid to avoid accidental triggers elsewhere in scan range.
        for idx in range(len(bars_135m)):
            if idx not in {
                trig_idx - 1,
                trig_idx,
                trig_idx + 1,
                trig_idx + 2,
                trig_idx + 3,
                trig_idx + 4,
                trig_idx + 5,
                trig_idx + 6,
                post_gap_idx,
            }:
                bars_135m[idx] = _bar(
                    bars_135m[idx].time, 6013.0, 6015.0, 6012.0, 6014.0, volume=250.0
                )

        now_ts = bars_135m[-1].time + 9000
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, tf),
                seq,
                root_symbol="MES",
                now_utc=now_ts,
            )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )

        scan_start = bars_135m[trig_idx - 1].time
        scan_end = bars_135m[post_gap_idx].time
        res1 = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=scan_start,
            end_ts=scan_end,
        )
        assert res1["events_detected"] == 1
        assert res1["events_inserted"] == 1
        assert res1["events_updated"] == 0

        # Verify only the pre-gap trigger fired, and post_gap_idx did NOT fire.
        page = await svc.query_events(contract_id=cid, live_mode=False)
        assert page.total_count == 1
        ev = page.items[0]
        assert ev.bar_135m_time_utc == bars_135m[trig_idx].time
        assert ev.case_type == "CASE_1_SUPER_REVERSE"
        assert ev.observed_live is False
        assert ev.observed_historical is True
        assert ev.is_first_in_zone is False
        assert ev.outbox_id is None
        assert ev.telegram_sent is False
        assert ev.mfe_1bar_ticks == pytest.approx(12.0)
        assert ev.mae_1bar_ticks == pytest.approx(4.0)
        assert ev.horizon_1bar_complete is True
        assert ev.mfe_3bar_ticks == pytest.approx(16.0)
        assert ev.mae_3bar_ticks == pytest.approx(8.0)
        assert ev.horizon_3bar_complete is True
        assert ev.mfe_6bar_ticks == pytest.approx(22.0)
        assert ev.mae_6bar_ticks == pytest.approx(10.0)
        assert ev.horizon_6bar_complete is True

        # Causal parity check against pure build_mtf_feature_snapshot on bars <= trigger_close_utc.
        _, trig_close = bucket_bounds(bars_135m[trig_idx].time, "135m", root_symbol="MES")
        expected_zone = compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            kind="LOW",
            bar1_time_utc=b21_t,
            bar2_time_utc=b21_t,
        )
        assert ev.zone_id == expected_zone
        zone_obj = BT7HZone(
            zone_id=expected_zone,
            kind="LOW",
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            bar1_time_utc=b21_t,
            bar2_time_utc=b21_t,
            activated_at_close_utc=b21_end,
            invalidated_at_close_utc=b25_end,
            closed_by_bar_time_utc=None,
            bot=5998.0,
            mid=6009.0,
            top=6020.0,
            status="CLOSED",
        )
        assert (
            classify_bt7h_135m_case(zone_obj, bars_135m[trig_idx - 1], bars_135m[trig_idx])
            == "CASE_1_SUPER_REVERSE"
        )
        ref_snap = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": bars_15m,
                "45m": bars_45m,
                "135m": bars_135m,
                "405m": [b for b in bars_405m if b.time < b25_t],
            },
            zone=zone_obj,
            prev_135m=bars_135m[trig_idx - 1],
            curr_135m=bars_135m[trig_idx],
            trigger_close_utc=trig_close,
            tick_size=0.25,
            root_symbol="MES",
        )
        assert ev.tm_15m_value == pytest.approx(ref_snap.by_timeframe["15m"].tm_value)
        assert ev.tm_15m_dir == ref_snap.by_timeframe["15m"].tm_dir
        assert ev.tm_45m_value == pytest.approx(ref_snap.by_timeframe["45m"].tm_value)
        assert ev.tm_135m_value == pytest.approx(ref_snap.by_timeframe["135m"].tm_value)
        assert ev.tm_405m_value == pytest.approx(ref_snap.by_timeframe["405m"].tm_value)
        assert ev.cci_135m == pytest.approx(ref_snap.by_timeframe["135m"].cci_20)
        assert ev.atr_135m == pytest.approx(ref_snap.by_timeframe["135m"].atr_5)
        assert ev.vol_sma20_15m == pytest.approx(ref_snap.by_timeframe["15m"].vol_sma20)
        assert ev.source_15m_bar_close_utc == ref_snap.by_timeframe["15m"].source_bar_close_utc
        assert ev.source_405m_bar_close_utc == ref_snap.by_timeframe["405m"].source_bar_close_utc

        # Re-running scan is strictly idempotent and writes zero claims/outbox rows.
        res2 = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=scan_start,
            end_ts=scan_end,
        )
        assert res2["events_detected"] == 1
        assert res2["events_inserted"] == 0
        assert res2["events_updated"] == 1
        assert (await svc.query_events(contract_id=cid)).total_count == 1

        with sqlite3.connect(tmp_path / "meta.db") as raw_conn:
            assert raw_conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0] == 0
            assert (
                raw_conn.execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims").fetchone()[0] == 0
            )

        # Verify get_zones reports ACTIVE before CORRUPTED b25_end and CLOSED at/after b25_end.
        zones_before = await svc.get_zones(contract_id=cid, live_mode=False, as_of_ts=b25_t - 1)
        matching_before = [z for z in zones_before["zones"] if z["zone_id"] == expected_zone]
        assert len(matching_before) == 1
        assert matching_before[0]["status"] == "ACTIVE"

        zones_after = await svc.get_zones(contract_id=cid, live_mode=False, as_of_ts=b25_end)
        matching_after = [z for z in zones_after["zones"] if z["zone_id"] == expected_zone]
        assert len(matching_after) == 1
        assert matching_after[0]["status"] == "CLOSED"
        assert matching_after[0]["invalidated_at_close_utc"] == b25_end
        assert zones_after["gap_detected"] is True
    finally:
        sqlite_store.close()


async def test_query_pagination_filters_and_csv_formula_neutralization(tmp_path: Path) -> None:
    """Contract: Query filters, pagination metadata, and CSV formula neutralization are accurate.

    Defect caught: Off-by-one pagination, ignoring filters, or leaving Excel formulas unescaped
    while corrupting genuine negative floats in CSV export (F-06, F-07).
    """
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        zone_low = _sample_zone(kind="LOW", mid=6000.0, live_mode=False)
        bars_15m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="15m", count=180)
        bars_45m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="45m", count=60)
        bars_135m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="135m", count=30)
        bars_405m = _closed_series(start_ts=_et_ts(2026, 11, 8, 18, 0), tf="405m", count=10)

        case_types: tuple[BT7HCaseType, ...] = (
            "CASE_1_SUPER_REVERSE",
            "CASE_2_STRONG_REVERSE",
            "CASE_3_MEDIUM_REVERSE",
        )
        items: list[Bt7hHistoricalEventInput] = []
        for idx, case_type in enumerate(case_types):
            t_bar = bars_135m[20 + idx].time
            curr = _bar(t_bar, 6001.0, 6003.0, 5999.0, 6002.0)
            _, b_end = bucket_bounds(t_bar, "135m", root_symbol="MES")
            snap = build_mtf_feature_snapshot(
                bars_by_tf={
                    "15m": bars_15m,
                    "45m": bars_45m,
                    "135m": [*bars_135m[: 20 + idx], curr],
                    "405m": bars_405m,
                },
                zone=zone_low,
                prev_135m=bars_135m[19 + idx],
                curr_135m=curr,
                trigger_close_utc=b_end,
                tick_size=0.25,
                root_symbol="MES",
            )
            items.append(
                Bt7hHistoricalEventInput(
                    event_id=f"=HYPERLINK(\"http://evil\", \"evt_{idx}\")",
                    provider="topstepx",
                    live_mode=False,
                    symbol="MES",
                    contract_id=zone_low.contract_id,
                    zone=BT7HZone(
                        **{
                            **zone_low.__dict__,
                            "zone_id": f"+cmd_{idx}" if idx == 1 else zone_low.zone_id,
                        }
                    ),
                    case_type=case_type,
                    curr_135m=curr,
                    bar_135m_close_utc=b_end,
                    snapshot=snap,
                    updated_at_utc=b_end + 10,
                )
            )

        await sqlite_store.upsert_bt7h_historical_events_batch(items)

        # Seed a distinct live-only MNQ row (live_mode=True, observed_live=True, hist=False).
        mnq_cid = "CON.F.US.MNQ.Z26"
        mnq_zone = _sample_zone(
            kind="HIGH",
            mid=21000.0,
            contract_id=mnq_cid,
            live_mode=True,
            bar1_time=bars_405m[0].time,
            bar2_time=bars_405m[1].time,
        )
        mnq_curr = _bar(bars_135m[25].time, 21001.0, 21004.0, 20998.0, 20999.0)
        _, mnq_end = bucket_bounds(mnq_curr.time, "135m", root_symbol="MNQ")
        mnq_snap = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": bars_15m,
                "45m": bars_45m,
                "135m": [*bars_135m[:25], mnq_curr],
                "405m": bars_405m,
            },
            zone=mnq_zone,
            prev_135m=bars_135m[24],
            curr_135m=mnq_curr,
            trigger_close_utc=mnq_end,
            tick_size=0.25,
            root_symbol="MNQ",
        )
        await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id="bt7h-mnq-live-only",
            provider="topstepx",
            live_mode=True,
            symbol="MNQ",
            contract_id=mnq_cid,
            zone=mnq_zone,
            case_type="CASE_4_WEAK_REVERSE",
            curr_135m=mnq_curr,
            bar_135m_close_utc=mnq_end,
            snapshot=mnq_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="SHORT",
            payload_text="mnq live alert",
            created_at_utc=mnq_end,
            expires_at_utc=mnq_end + 90,
        )

        page1 = await sqlite_store.query_bt7h_signal_events(
            symbol="MES",
            live_mode=False,
            observed_historical=True,
            limit=2,
            offset=0,
        )
        assert page1.total_count == 3
        assert len(page1.items) == 2
        assert page1.has_more is True

        page2 = await sqlite_store.query_bt7h_signal_events(
            symbol="MES",
            live_mode=False,
            observed_historical=True,
            limit=2,
            offset=2,
        )
        assert page2.total_count == 3
        assert len(page2.items) == 1
        assert page2.has_more is False
        ids1 = {row.event_id for row in page1.items}
        ids2 = {row.event_id for row in page2.items}
        assert ids1.isdisjoint(ids2)
        assert len(ids1 | ids2) == 3

        assert (await sqlite_store.query_bt7h_signal_events(symbol="MNQ")).total_count == 1
        assert (await sqlite_store.query_bt7h_signal_events(live_mode=True)).total_count == 1
        assert (await sqlite_store.query_bt7h_signal_events(live_mode=False)).total_count == 3
        assert (await sqlite_store.query_bt7h_signal_events(observed_live=True)).total_count == 1
        assert (await sqlite_store.query_bt7h_signal_events(observed_live=False)).total_count == 3
        assert (
            await sqlite_store.query_bt7h_signal_events(observed_historical=False)
        ).total_count == 1

        # Inclusive start_ts / end_ts boundaries
        ts_21 = bars_135m[21].time
        ts_22 = bars_135m[22].time
        bounded_page = await sqlite_store.query_bt7h_signal_events(
            start_ts=ts_21,
            end_ts=ts_22,
        )
        assert bounded_page.total_count == 2
        assert [row.bar_135m_time_utc for row in bounded_page.items] == [ts_21, ts_22]
        assert (
            await sqlite_store.query_bt7h_signal_events(
                start_ts=ts_21 + 1,
                end_ts=ts_22 - 1,
            )
        ).total_count == 0

        filtered = await sqlite_store.query_bt7h_signal_events(
            case_type="CASE_2_STRONG_REVERSE",
            zone_kind="LOW",
        )
        assert filtered.total_count == 1
        assert filtered.items[0].case_type == "CASE_2_STRONG_REVERSE"

        # Formula neutralization unit checks + CSV round-trip
        assert sanitize_csv_cell("=1+1") == "'=1+1"
        assert sanitize_csv_cell("+cmd") == "'+cmd"
        assert sanitize_csv_cell("-2+3") == "'-2+3"
        assert sanitize_csv_cell("@SUM(A1)") == "'@SUM(A1)"
        assert sanitize_csv_cell("\tcmd") == "'\tcmd"
        assert sanitize_csv_cell("\rcmd") == "'\rcmd"
        assert sanitize_csv_cell(-14.5) == "-14.5"

        expected_csv_columns = (
            "id",
            "event_id",
            "provider",
            "live_mode",
            "symbol",
            "contract_id",
            "calculation_version",
            "zone_id",
            "zone_kind",
            "zone_start_time_utc",
            "zone_activated_at_close_utc",
            "zone_bot",
            "zone_mid",
            "zone_top",
            "zone_width_ticks",
            "bar_135m_time_utc",
            "bar_135m_close_utc",
            "session_bucket_version",
            "ny_session_bucket",
            "case_type",
            "is_first_in_zone",
            "observed_live",
            "observed_historical",
            "outbox_id",
            "telegram_status",
            "telegram_sent",
            "quality_flags_json",
            "bar_open",
            "bar_high",
            "bar_low",
            "bar_close",
            "bar_volume",
            "sweep_depth_ticks",
            "wick_ratio",
            "body_ratio",
            "tm_15m_value",
            "tm_15m_dir",
            "tm_15m_dist_ticks",
            "tm_15m_bars_since_flip",
            "cci_15m",
            "atr_15m",
            "vol_15m",
            "vol_sma20_15m",
            "vol_ratio_15m",
            "bar_15m_dir",
            "source_15m_bar_close_utc",
            "tm_45m_value",
            "tm_45m_dir",
            "tm_45m_dist_ticks",
            "tm_45m_bars_since_flip",
            "cci_45m",
            "atr_45m",
            "vol_45m",
            "vol_sma20_45m",
            "vol_ratio_45m",
            "bar_45m_dir",
            "source_45m_bar_close_utc",
            "tm_135m_value",
            "tm_135m_dir",
            "tm_135m_dist_ticks",
            "tm_135m_bars_since_flip",
            "cci_135m",
            "atr_135m",
            "vol_135m",
            "vol_sma20_135m",
            "vol_ratio_135m",
            "bar_135m_dir",
            "source_135m_bar_close_utc",
            "tm_405m_value",
            "tm_405m_dir",
            "tm_405m_dist_ticks",
            "tm_405m_bars_since_flip",
            "cci_405m",
            "atr_405m",
            "vol_405m",
            "vol_sma20_405m",
            "vol_ratio_405m",
            "bar_405m_dir",
            "source_405m_bar_close_utc",
            "mfe_1bar_ticks",
            "mae_1bar_ticks",
            "horizon_1bar_complete",
            "mfe_3bar_ticks",
            "mae_3bar_ticks",
            "horizon_3bar_complete",
            "mfe_6bar_ticks",
            "mae_6bar_ticks",
            "horizon_6bar_complete",
            "created_at_utc",
            "updated_at_utc",
        )
        csv_text = format_bt7h_events_csv(page1.items)
        reader = csv.DictReader(io.StringIO(csv_text))
        assert tuple(reader.fieldnames or ()) == expected_csv_columns
        rows = list(reader)
        assert len(rows) == 2
        assert rows[0]["event_id"].startswith("'=")
        assert rows[1]["zone_id"].startswith("'+")
    finally:
        sqlite_store.close()


async def test_bt7h_api_auth_csrf_scan_coalescing_bounds_and_export(tmp_path: Path) -> None:
    """Contract: /api/bt7h/* enforces auth/CSRF, coalescing, bounds, and CSV/JSON export.

    Defect caught: Unauthenticated/CSRF-less bypass, duplicate active scan spawning extra jobs,
    unbounded queue/span bypass, or leaked secrets in JSON/CSV outputs (F01, F-06, F-07, SEC-002).
    """
    cid = "CON.F.US.MES.Z26"
    async with _async_client(tmp_path) as (client, app):
        # 1. Auth & CSRF enforcement
        assert (await client.get(f"/api/bt7h/zones?contract_id={cid}")).status_code == 401
        assert (await client.get("/api/bt7h/events")).status_code == 401
        assert (await client.get("/api/bt7h/scan/missing")).status_code == 401
        assert (
            await client.post(
                "/api/bt7h/scan",
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": 1_760_000_000,
                    "end_ts": 1_760_010_000,
                },
            )
        ).status_code == 401

        csrf = await _login(client)
        assert (
            await client.post(
                "/api/bt7h/scan",
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": 1_760_000_000,
                    "end_ts": 1_760_010_000,
                },
            )
        ).status_code == 403

        # 2. Input bounds -> 400 & unknown job -> 404
        assert (
            await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": 1_760_010_000,
                    "end_ts": 1_760_010_000,
                },
            )
        ).status_code == 400
        assert (
            await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": 1_760_000_000,
                    "end_ts": 1_760_000_000 + 366 * 86400,
                },
            )
        ).status_code == 400
        assert (
            await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": "CON.F.US.UNKNOWN.Z26",
                    "live_mode": False,
                    "start_ts": 1_760_000_000,
                    "end_ts": 1_760_010_000,
                },
            )
        ).status_code == 400
        assert (await client.get("/api/bt7h/scan/does-not-exist")).status_code == 404
        assert (await client.get("/api/bt7h/events?format=xml")).status_code == 400
        assert (await client.get("/api/bt7h/events?format=json&limit=1001")).status_code == 400

        # 3. Populate Parquet bars and seed one live-delivered event for REST scan & export check.
        parquet_store: ParquetStore = app.state.parquet_store
        sqlite_store: SqliteStore = app.state.sqlite_store
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=1200, base_price=6000.0)
        bars_45m = _closed_series(start_ts=t0, tf="45m", count=400, base_price=6000.0)
        bars_135m = _closed_series(start_ts=t0, tf="135m", count=140, base_price=6000.0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=32, base_price=6000.0)

        b20_t = bars_405m[20].time
        b21_t = bars_405m[21].time
        bars_405m[20] = _bar(b20_t, 6010.0, 6012.0, 5995.0, 5998.0, volume=1000.0)
        bars_405m[21] = _bar(b21_t, 5999.0, 6022.0, 5998.0, 6020.0, volume=1200.0)
        for idx in range(22, 32):
            bars_405m[idx] = _bar(
                bars_405m[idx].time, 6012.0, 6018.0, 6010.0, 6015.0, volume=900.0
            )
        _, b21_end = bucket_bounds(b21_t, "405m", root_symbol="MES")
        trig_idx = next(i for i, b in enumerate(bars_135m) if b.time >= b21_end + 8100)
        bars_135m[trig_idx - 1] = _bar(
            bars_135m[trig_idx - 1].time, 6013.0, 6015.0, 6010.0, 6011.0, volume=400.0
        )
        bars_135m[trig_idx] = _bar(
            bars_135m[trig_idx].time, 6010.0, 6014.0, 6007.5, 6012.0, volume=550.0
        )
        for offset in range(1, 7):
            bars_135m[trig_idx + offset] = _bar(
                bars_135m[trig_idx + offset].time, 6012.0, 6014.0, 6011.0, 6013.0, volume=300.0
            )
        for idx in range(len(bars_135m)):
            if not (trig_idx - 1 <= idx <= trig_idx + 6):
                bars_135m[idx] = _bar(
                    bars_135m[idx].time, 6013.0, 6015.0, 6012.0, 6014.0, volume=250.0
                )

        now_ts = bars_135m[-1].time + 9000
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, tf),
                seq,
                root_symbol="MES",
                now_utc=now_ts,
            )

        # Record the same trigger live first so outbox DELIVERED status shows up in export.
        live_zone = _sample_zone(
            kind="LOW",
            mid=6009.0,
            contract_id=cid,
            live_mode=False,
            bar1_time=b21_t,
            bar2_time=b21_t,
        )
        _, trig_close = bucket_bounds(bars_135m[trig_idx].time, "135m", root_symbol="MES")
        live_snap = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": bars_15m,
                "45m": bars_45m,
                "135m": bars_135m[: trig_idx + 1],
                "405m": bars_405m,
            },
            zone=live_zone,
            prev_135m=bars_135m[trig_idx - 1],
            curr_135m=bars_135m[trig_idx],
            trigger_close_utc=trig_close,
            tick_size=0.25,
            root_symbol="MES",
        )
        live_evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            zone_id=live_zone.zone_id,
            bar_135m_time_utc=bars_135m[trig_idx].time,
        )
        claim = await sqlite_store.record_bt7h_live_event_and_claim_outbox(
            event_id=live_evt_id,
            provider="topstepx",
            live_mode=False,
            symbol="MES",
            contract_id=cid,
            zone=live_zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=bars_135m[trig_idx],
            bar_135m_close_utc=trig_close,
            snapshot=live_snap,
            strategy_id=BT7H_STRATEGY_ID,
            strategy_version=BT7H_CALCULATION_VERSION,
            direction="LONG",
            payload_text="live test alert",
            created_at_utc=trig_close,
            expires_at_utc=trig_close + 90,
        )
        assert claim.outbox_result is not None
        await sqlite_store.mark_outbox_delivered(
            claim.outbox_result.record.id,
            now_utc=trig_close + 3,
        )

        # 4. Coalescing & queue capacity tests on Bt7hDatasetService directly + via HTTP
        dataset_svc: Bt7hDatasetService = app.state.bt7h_dataset_service
        # Submit duplicate active requests before worker drains -> coalesces to same job_id.
        req_body = {
            "contract_id": cid,
            "live_mode": False,
            "start_ts": bars_135m[trig_idx - 1].time,
            "end_ts": bars_135m[trig_idx + 1].time,
            "backfill": False,
        }
        r1 = await client.post("/api/bt7h/scan", headers={"X-CSRF-Token": csrf}, json=req_body)
        r2 = await client.post("/api/bt7h/scan", headers={"X-CSRF-Token": csrf}, json=req_body)
        assert r1.status_code == 202
        assert r2.status_code == 202
        j1 = r1.json()
        j2 = r2.json()
        assert j2["job_id"] == j1["job_id"]

        # Wait for job completion via polling endpoint.
        final_job: dict[str, Any] = {}
        for _ in range(100):
            poll = await client.get(f"/api/bt7h/scan/{j1['job_id']}")
            assert poll.status_code == 200
            final_job = poll.json()
            if final_job["status"] in {"COMPLETED", "FAILED"}:
                break
            await asyncio.sleep(0.05)
        assert final_job["status"] == "COMPLETED"
        assert final_job["events_detected"] == 1
        assert final_job["events_updated"] == 1
        assert final_job["events_inserted"] == 0

        # Test queue-full 429 on bounded queue.
        bounded_svc = Bt7hDatasetService(
            app.state.settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            max_queued_jobs=2,
        )
        # Do not start dispatcher so queue fills deterministically.
        app.state.bt7h_dataset_service = bounded_svc
        try:
            q_a = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": 1_760_000_000,
                    "end_ts": 1_760_010_000,
                },
            )
            q_b = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": 1_760_020_000,
                    "end_ts": 1_760_030_000,
                },
            )
            q_full = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": 1_760_040_000,
                    "end_ts": 1_760_050_000,
                },
            )
            assert q_a.status_code == 202
            assert q_b.status_code == 202
            assert q_full.status_code == 429
            with pytest.raises(Bt7hScanQueueFullError):
                bounded_svc.submit_scan_job(
                    contract_id=cid,
                    live_mode=False,
                    start_ts=1_760_060_000,
                    end_ts=1_760_070_000,
                )
            with pytest.raises(Bt7hScanJobNotFoundError):
                bounded_svc.get_scan_job("nonexistent")
        finally:
            app.state.bt7h_dataset_service = dataset_svc

        # 5. GET /api/bt7h/zones
        zones_resp = await client.get(
            f"/api/bt7h/zones?contract_id={cid}&live_mode=false&as_of_ts={now_ts}"
        )
        assert zones_resp.status_code == 200
        zones_json = zones_resp.json()
        assert zones_json["count"] >= 1
        assert any(z["zone_id"] == live_zone.zone_id for z in zones_json["zones"])

        # 6. GET /api/bt7h/events (JSON & CSV)
        json_resp = await client.get(f"/api/bt7h/events?contract_id={cid}&format=json&limit=10")
        assert json_resp.status_code == 200
        body = json_resp.json()
        assert body["total_count"] == 1
        assert body["has_more"] is False
        item = body["items"][0]
        assert item["observed_live"] is True
        assert item["observed_historical"] is True
        assert item["telegram_status"] == "DELIVERED"
        assert item["telegram_sent"] is True
        assert item["mfe_1bar_ticks"] == pytest.approx(8.0)
        assert item["mae_1bar_ticks"] == pytest.approx(4.0)

        csv_resp = await client.get(f"/api/bt7h/events?contract_id={cid}&format=csv")
        assert csv_resp.status_code == 200
        assert "attachment" in csv_resp.headers.get("content-disposition", "").lower()
        assert "bt7h_signal_events.csv" in csv_resp.headers.get("content-disposition", "")
        csv_text = csv_resp.text
        assert "SECRET_TOPSTEP_KEY_DO_NOT_LEAK" not in csv_text
        assert "SECRET_TG_TOKEN_DO_NOT_LEAK" not in csv_text
        assert "SECRET_CHAT_ID_DO_NOT_LEAK" not in csv_text
        parsed_csv = list(csv.DictReader(io.StringIO(csv_text)))
        assert len(parsed_csv) == 1
        assert parsed_csv[0]["event_id"] == live_evt_id
        assert parsed_csv[0]["telegram_status"] == "DELIVERED"
        assert parsed_csv[0]["telegram_sent"] == "true"
        assert parsed_csv[0]["observed_live"] == "true"
        assert parsed_csv[0]["observed_historical"] == "true"


async def test_backfill_empty_cache_bootstraps_canonical_prefix_and_matches_live(
    tmp_path: Path,
) -> None:
    """Contract: backfill=True fetches prefix history before start_ts for 405m BT_7H & TM warmup.

    Defect caught: Empty-cache backfill starting at start_ts, missing pre-window 405m zones and
    producing un-warmed 405m Trend Magic state (F-03).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        # Generate 32 open-session 405m bars, then build exact 15m bars inside each 405m bucket.
        template_405m = _closed_series(start_ts=t0, tf="405m", count=32, base_price=6000.0)
        b21_t = template_405m[21].time
        _, b21_end = bucket_bounds(b21_t, "405m", root_symbol="MES")

        # Identify the second 135m bucket after b21_end as the trigger bar (so prev_135m exists).
        trig_135_open = first_bucket_open_at_or_after(b21_end, "135m")
        _, trig_prev_end = bucket_bounds(trig_135_open, "135m", root_symbol="MES")
        trig_135_open = first_bucket_open_at_or_after(trig_prev_end, "135m")
        _, trig_135_end = bucket_bounds(trig_135_open, "135m", root_symbol="MES")

        # Build 15m bars covering all 32 405m buckets cleanly.
        bars_15m: list[OHLCVBar] = []
        for idx, b405 in enumerate(template_405m):
            _, b405_end = bucket_bounds(b405.time, "405m", root_symbol="MES")
            if idx == 20:
                o_val, h_val, l_val, c_val = 6010.0, 6012.0, 5995.0, 5998.0
            elif idx == 21:
                o_val, h_val, l_val, c_val = 5999.0, 6022.0, 5998.0, 6020.0
            else:
                # Oscillate gently >= 6012 so zone stays ACTIVE and CCI warms up.
                delta = 2.0 if idx % 2 == 0 else -1.5
                o_val = 6014.0
                c_val = 6014.0 + delta
                h_val = max(o_val, c_val) + 1.5
                l_val = min(o_val, c_val) - 1.0

            cur_15 = b405.time
            sub_opens: list[int] = []
            while cur_15 < b405_end:
                s_open, s_end = bucket_bounds(cur_15, "15m", root_symbol="MES")
                if has_open_session_in_range(s_open, s_end, root_symbol="MES"):
                    sub_opens.append(s_open)
                cur_15 = s_end

            for s_idx, s_open in enumerate(sub_opens):
                if trig_135_open <= s_open < trig_135_end:
                    # Trigger 135m bar sweeps mid=6009.0 and closes bullish at 6012.0 (Case 1).
                    sub_o = 6010.0 if s_idx % len(sub_opens) == 0 else 6011.0
                    sub_c = 6012.0 if s_open + 900 >= trig_135_end else 6010.5
                    sub_l = 6007.5 if s_open == trig_135_open else 6010.0
                    sub_h = 6014.0
                else:
                    sub_o = o_val if s_idx == 0 else (o_val + c_val) / 2.0
                    sub_c = c_val if s_idx == len(sub_opens) - 1 else (o_val + c_val) / 2.0
                    sub_h = h_val
                    sub_l = l_val
                bars_15m.append(_bar(s_open, sub_o, sub_h, sub_l, sub_c, volume=100.0))

        now_ts = bars_15m[-1].time + 1800
        sync_calls: list[dict[str, Any]] = []

        class _StubHistoryService:
            async def sync_and_read_bars(
                self,
                *,
                contract_id: str,
                live: bool,
                timeframe: str,
                start_ts: int,
                end_ts: int,
                include_partial: bool = False,
                root_symbol: str | None = None,
                now_utc: int | None = None,
                allow_upstream: bool = True,
            ) -> Any:
                sync_calls.append(
                    {
                        "contract_id": contract_id,
                        "live": live,
                        "timeframe": timeframe,
                        "start_ts": start_ts,
                        "end_ts": end_ts,
                        "allow_upstream": allow_upstream,
                    }
                )
                in_slice = [b for b in bars_15m if start_ts <= b.time <= end_ts]
                await parquet_store.upsert_bars(
                    StorageDatasetKey("topstepx", live, contract_id, "15m"),
                    in_slice,
                    root_symbol=root_symbol,
                    now_utc=now_utc,
                )
                return None

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            history_service=cast(Any, _StubHistoryService()),
            clock=lambda: now_ts,
        )
        # Verify scan_start is strictly AFTER b21_end (zone formed in canonical prefix).
        scan_start = trig_135_open
        scan_end = trig_135_end
        res = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=scan_start,
            end_ts=scan_end,
            backfill=True,
        )
        assert len(sync_calls) == 1
        assert sync_calls[0]["start_ts"] == DEFAULT_MIN_BAR_TIMESTAMP
        assert res["events_detected"] == 1
        assert res["events_inserted"] == 1

        page = await svc.query_events(contract_id=cid, live_mode=False)
        assert page.total_count == 1
        ev = page.items[0]
        expected_zone_id = compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            kind="LOW",
            bar1_time_utc=b21_t,
            bar2_time_utc=b21_t,
        )
        assert ev.zone_id == expected_zone_id
        assert ev.tm_405m_value is not None
        flags = json.loads(ev.quality_flags_json)
        assert "prefix_truncated" not in flags
    finally:
        sqlite_store.close()


async def test_end_to_end_scan_incomplete_horizons_and_prefix_truncated(tmp_path: Path) -> None:
    """Contract: Scan marks prefix_truncated on missing prior history and NULLs partial horizons.

    Defect caught: Omitting prefix_truncated flag on truncated prefix or writing 0.0 instead of
    NULL for +3 defective gap and +6 end-of-dataset horizons (F-03, F-08, D-02).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        # Only 8 405m bars (< 20), starting right at scan_start -> prefix_truncated=True!
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=8, base_price=6000.0)
        bars_405m[0] = _bar(bars_405m[0].time, 6010.0, 6012.0, 5995.0, 5998.0, volume=1000.0)
        bars_405m[1] = _bar(bars_405m[1].time, 5999.0, 6022.0, 5998.0, 6020.0, volume=1200.0)
        for idx in range(2, 8):
            bars_405m[idx] = _bar(
                bars_405m[idx].time, 6012.0, 6018.0, 6010.0, 6015.0, volume=900.0
            )
        _, b1_end = bucket_bounds(bars_405m[1].time, "405m", root_symbol="MES")

        bars_135m = _closed_series(start_ts=t0, tf="135m", count=18, base_price=6014.0)
        bars_45m = _closed_series(start_ts=t0, tf="45m", count=54, base_price=6014.0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=162, base_price=6014.0)

        for idx in range(len(bars_135m)):
            bars_135m[idx] = _bar(
                bars_135m[idx].time, 6013.0, 6015.0, 6012.0, 6014.0, volume=200.0
            )

        # Trigger A: at idx where time >= b1_end + 8100; +1 clean, +2 marked CORRUPTED -> +3 NULL!
        trig_a = next(i for i, b in enumerate(bars_135m) if b.time >= b1_end + 8100)
        bars_135m[trig_a] = _bar(
            bars_135m[trig_a].time, 6010.0, 6014.0, 6007.5, 6012.0, volume=450.0
        )
        bars_135m[trig_a + 1] = _bar(
            bars_135m[trig_a + 1].time, 6012.0, 6014.0, 6011.0, 6013.0, volume=300.0
        )
        gap_bar = bars_135m[trig_a + 2]
        _, gap_bar_end = bucket_bounds(gap_bar.time, "135m", root_symbol="MES")
        await sqlite_store.record_coverage(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            gap_bar.time,
            gap_bar_end,
            status="CORRUPTED",
            quarantined_count=1,
        )

        # Trigger B: 4 bars from end (after gap_bar) -> +1 & +3 complete, +6 runs off dataset end!
        trig_b = len(bars_135m) - 5
        assert trig_b > trig_a + 2
        bars_135m[trig_b] = _bar(
            bars_135m[trig_b].time, 6010.0, 6014.0, 6007.0, 6012.0, volume=500.0
        )

        now_ts = bars_135m[-1].time + 9000
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, tf),
                seq,
                root_symbol="MES",
                now_utc=now_ts,
            )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        res = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=t0,
            end_ts=bars_135m[-1].time,
        )
        assert res["events_detected"] == 2
        page = await svc.query_events(contract_id=cid, live_mode=False)
        assert page.total_count == 2

        ev_a, ev_b = page.items[0], page.items[1]
        assert ev_a.horizon_1bar_complete is True
        assert ev_a.mfe_1bar_ticks == pytest.approx(8.0)
        assert ev_a.horizon_3bar_complete is False
        assert ev_a.mfe_3bar_ticks is None
        assert ev_a.mae_3bar_ticks is None
        assert ev_a.horizon_6bar_complete is False
        assert ev_a.mfe_6bar_ticks is None
        flags_a = json.loads(ev_a.quality_flags_json)
        assert flags_a["prefix_truncated"] is True
        assert flags_a["horizon_3bar_incomplete"] is True

        assert ev_b.horizon_1bar_complete is True
        assert ev_b.horizon_3bar_complete is True
        assert ev_b.horizon_6bar_complete is False
        assert ev_b.mfe_6bar_ticks is None
        assert ev_b.mae_6bar_ticks is None
        flags_b = json.loads(ev_b.quality_flags_json)
        assert flags_b["prefix_truncated"] is True
        assert flags_b["horizon_6bar_incomplete"] is True
    finally:
        sqlite_store.close()


async def test_bounded_parquet_reads_and_pre_resample_limit_enforcement(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Parquet reads pass bounded start_ts/limit and oversized scans fail pre-resample.

    Defect caught: Unbounded read_bars(limit=None) or resampling huge windows before enforcing
    max_15m_bars (F-06).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=60, base_price=6000.0)
        now_ts = bars_15m[-1].time + 1800
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=now_ts,
        )

        read_calls: list[dict[str, Any]] = []
        orig_read = parquet_store.read_bars

        async def _spy_read_bars(key: StorageDatasetKey, **kwargs: Any) -> list[OHLCVBar]:
            read_calls.append({"tf": key.timeframe, **kwargs})
            return await orig_read(key, **kwargs)

        resample_calls = 0
        orig_resample = dataset_mod.resample_complete_buckets

        def _spy_resample(*args: Any, **kwargs: Any) -> list[OHLCVBar]:
            nonlocal resample_calls
            resample_calls += 1
            return orig_resample(*args, **kwargs)

        monkeypatch.setattr(parquet_store, "read_bars", _spy_read_bars)
        monkeypatch.setattr(dataset_mod, "resample_complete_buckets", _spy_resample)

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
            max_15m_bars=30,
        )
        with pytest.raises(ValueError, match="exceeding max_15m_bars=30"):
            await svc.scan_historical(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_15m[0].time,
                end_ts=bars_15m[-1].time,
            )

        assert resample_calls == 0
        assert len(read_calls) == 1
        assert read_calls[0]["tf"] == "15m"
        assert isinstance(read_calls[0]["start_ts"], int)
        assert isinstance(read_calls[0]["end_ts"], int)
        assert isinstance(read_calls[0]["limit"], int) and read_calls[0]["limit"] > 0

        # Also verify a valid scan passes bounded start_ts/end_ts/limit on every TF read.
        read_calls.clear()
        svc_ok = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
            max_15m_bars=100,
        )
        await svc_ok.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_15m[0].time,
            end_ts=bars_15m[-1].time,
        )
        assert len(read_calls) >= 6
        for call in read_calls:
            assert isinstance(call["start_ts"], int)
            assert isinstance(call["end_ts"], int)
            assert isinstance(call["limit"], int) and call["limit"] > 0
    finally:
        sqlite_store.close()


async def test_timeout_and_shutdown_join_worker_thread_no_overlap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Timed-out or cancelled scan threads abort and join before next job or stop() exits.

    Defect caught: asyncio.wait_for leaving orphan compute threads running concurrently with the
    next queued scan job or after service stop() returns (F-06).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=4, base_price=6000.0)
        bars_135m = _closed_series(start_ts=t0, tf="135m", count=10, base_price=6000.0)
        now_ts = bars_135m[-1].time + 9000
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            bars_405m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            bars_135m,
            root_symbol="MES",
            now_utc=now_ts,
        )

        lock = threading.Lock()
        active_threads = 0
        max_concurrent = 0
        slow_entered = threading.Event()
        slow_start_ts = bars_135m[0].time

        def _controlled_eval(**kwargs: Any) -> tuple[list[Bt7hHistoricalEventInput], int]:
            nonlocal active_threads, max_concurrent
            with lock:
                active_threads += 1
                max_concurrent = max(max_concurrent, active_threads)
            try:
                stop_ev: threading.Event | None = kwargs.get("stop_event")
                if kwargs["start_ts"] == slow_start_ts:
                    slow_entered.set()
                    if stop_ev is not None:
                        stop_ev.wait(timeout=5.0)
                    time.sleep(0.05)
                    raise dataset_mod._ScanAbortedError("aborted")
                return [], 1
            finally:
                with lock:
                    active_threads -= 1

        monkeypatch.setattr(dataset_mod, "_evaluate_historical_scan_sync", _controlled_eval)

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
            job_timeout_sec=0.12,
        )
        await svc.start()
        try:
            j_slow = svc.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=slow_start_ts,
                end_ts=bars_135m[2].time,
            )
            j_fast = svc.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[3].time,
                end_ts=bars_135m[5].time,
            )
            for _ in range(100):
                if j_slow.status == "FAILED" and j_fast.status == "COMPLETED":
                    break
                await asyncio.sleep(0.03)
            assert j_slow.status == "FAILED"
            assert "timed out" in (j_slow.error or "").lower()
            assert j_fast.status == "COMPLETED"
            assert max_concurrent == 1
            assert active_threads == 0

            # Now verify stop() waits for an active thread to join before returning.
            slow_entered.clear()
            svc._job_timeout_sec = 10.0
            _ = svc.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=slow_start_ts,
                end_ts=bars_135m[2].time,
            )
            for _ in range(100):
                if slow_entered.is_set():
                    break
                await asyncio.sleep(0.01)
            assert slow_entered.is_set()
            await svc.stop()
            assert active_threads == 0
        finally:
            await svc.stop()
    finally:
        sqlite_store.close()


async def test_get_zones_bounded_deadline_returns_504_and_runs_off_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: GET /api/bt7h/zones runs off-loop under a deadline and returns 504 on timeout.

    Defect caught: Synchronous zone computation blocking event loop or hanging (P2-001).
    """
    cid = "CON.F.US.MES.Z26"
    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        assert csrf
        parquet_store: ParquetStore = app.state.parquet_store
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=4, base_price=6000.0)
        now_ts = bars_405m[-1].time + 30000
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            bars_405m,
            root_symbol="MES",
            now_utc=now_ts,
        )

        entered = threading.Event()
        exited = threading.Event()

        def _slow_zones(*args: Any, **kwargs: Any) -> tuple[list[BT7HZone], bool]:
            entered.set()
            stop_ev: threading.Event | None = kwargs.get("stop_event")
            if stop_ev is not None:
                stop_ev.wait(timeout=3.0)
            exited.set()
            raise dataset_mod._ScanAbortedError("aborted")

        monkeypatch.setattr(dataset_mod, "compute_bt7h_zones_with_gaps", _slow_zones)
        svc: Bt7hDatasetService = app.state.bt7h_dataset_service
        svc._zones_timeout_sec = 0.15

        zones_task = asyncio.create_task(
            client.get(f"/api/bt7h/zones?contract_id={cid}&live_mode=false&as_of_ts={now_ts}")
        )
        for _ in range(50):
            if entered.is_set():
                break
            await asyncio.sleep(0.01)
        assert entered.is_set()

        # Event loop remains responsive while compute_bt7h_zones_with_gaps is blocked in thread.
        health_resp = await client.get("/api/health")
        assert health_resp.status_code == 200

        zones_resp = await zones_task
        assert zones_resp.status_code == 504
        assert exited.is_set()


async def test_start_ts_invariance_with_105_day_old_active_405m_zone(tmp_path: Path) -> None:
    """Contract: Cached 405m zones formed > 90d before start_ts stay active & start_ts-invariant.

    Defect caught: Hard 90-day cutoff dropping an active 405m BT_7H zone created ~105 days prior
    to start_ts or mutating telemetry across different start_ts anchors (F-03, P1-001).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        # ~115 calendar days of 405m bars (~360 open-session bars), zone formed at bar 20-21.
        t0 = _et_ts(2026, 7, 1, 18, 0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=360, base_price=6000.0)
        b20_t = bars_405m[20].time
        b21_t = bars_405m[21].time
        bars_405m[20] = _bar(b20_t, 6010.0, 6012.0, 5995.0, 5998.0, volume=1000.0)
        bars_405m[21] = _bar(b21_t, 5999.0, 6022.0, 5998.0, 6020.0, volume=1200.0)
        # Keep every later 405m bar closing >= mid=6009.0 so the zone remains ACTIVE > 105 days.
        for idx in range(22, len(bars_405m)):
            bars_405m[idx] = _bar(
                bars_405m[idx].time, 6012.0, 6018.0, 6010.0, 6015.0, volume=900.0
            )

        # Build matching 135m/45m/15m bars around the end (> 105 days after b21_t).
        assert (bars_405m[-1].time - b21_t) > 105 * 86400
        late_start = bars_405m[-12].time
        bars_135m = _closed_series(start_ts=late_start, tf="135m", count=40, base_price=6014.0)
        bars_45m = _closed_series(start_ts=late_start, tf="45m", count=120, base_price=6014.0)
        bars_15m = _closed_series(start_ts=late_start, tf="15m", count=360, base_price=6014.0)

        for idx in range(len(bars_135m)):
            bars_135m[idx] = _bar(
                bars_135m[idx].time, 6013.0, 6015.0, 6012.0, 6014.0, volume=250.0
            )

        trig_idx = 24
        bars_135m[trig_idx] = _bar(
            bars_135m[trig_idx].time, 6010.0, 6014.0, 6007.5, 6012.0, volume=500.0
        )

        now_ts = bars_135m[-1].time + 9000
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, tf),
                seq,
                root_symbol="MES",
                now_utc=now_ts,
            )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )

        expected_zone_id = compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            kind="LOW",
            bar1_time_utc=b21_t,
            bar2_time_utc=b21_t,
        )

        # Scan with start_ts_a (earlier) then start_ts_b (right at prev_135m).
        res_a = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_135m[20].time,
            end_ts=bars_135m[trig_idx + 1].time,
        )
        assert res_a["events_detected"] == 1
        ev_a = (await svc.query_events(contract_id=cid)).items[0]
        assert ev_a.zone_id == expected_zone_id
        assert ev_a.tm_405m_value is not None
        assert "prefix_truncated" not in json.loads(ev_a.quality_flags_json)

        # Delete and re-scan with a different start_ts anchor -> identical zone & telemetry!
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            conn.execute("DELETE FROM bt7h_signal_events")
            conn.commit()

        res_b = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_135m[trig_idx - 1].time,
            end_ts=bars_135m[trig_idx].time,
        )
        assert res_b["events_detected"] == 1
        ev_b = (await svc.query_events(contract_id=cid)).items[0]
        assert ev_b.zone_id == ev_a.zone_id
        assert ev_b.tm_405m_value == pytest.approx(ev_a.tm_405m_value)
        assert ev_b.tm_135m_value == pytest.approx(ev_a.tm_135m_value)
        assert ev_b.cci_135m == pytest.approx(ev_a.cci_135m)
    finally:
        sqlite_store.close()


async def test_target_window_excess_not_masked_by_large_forward_horizon(
    tmp_path: Path,
) -> None:
    """Contract: Target-window max_15m_bars limit is enforced before horizon tail truncation.

    Defect caught: df.tail(max_15m_bars + 1) across [start, horizon_end] dropping target-window
    bars when the forward horizon is also large, masking oversized target windows (P1-003).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        # 35 bars in [start_ts, end_ts] (cap=30 -> excess) + 35 bars in forward horizon!
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=70, base_price=6000.0)
        now_ts = bars_15m[-1].time + 1800
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "15m"),
            bars_15m,
            root_symbol="MES",
            now_utc=now_ts,
        )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
            max_15m_bars=30,
        )
        with pytest.raises(ValueError, match="exceeding max_15m_bars=30"):
            await svc.scan_historical(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_15m[0].time,
                end_ts=bars_15m[34].time,
            )
    finally:
        sqlite_store.close()


async def test_sqlite_batch_write_abort_and_join_on_timeout_and_stop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Timed-out or stopped SQLite batch writes roll back and join before next job/stop.

    Defect caught: wait_for cancelling wrapper while SQLite write thread commits after timeout or
    runs concurrently with the next scan job or after stop() returns (P1-002, P2-002).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=6, base_price=6000.0)
        bars_405m[0] = _bar(bars_405m[0].time, 6010.0, 6012.0, 5995.0, 5998.0, volume=1000.0)
        bars_405m[1] = _bar(bars_405m[1].time, 5999.0, 6022.0, 5998.0, 6020.0, volume=1200.0)
        for idx in range(2, 6):
            bars_405m[idx] = _bar(
                bars_405m[idx].time, 6012.0, 6018.0, 6010.0, 6015.0, volume=900.0
            )
        _, b1_end = bucket_bounds(bars_405m[1].time, "405m", root_symbol="MES")

        bars_135m = _closed_series(start_ts=t0, tf="135m", count=16, base_price=6014.0)
        for idx in range(len(bars_135m)):
            bars_135m[idx] = _bar(
                bars_135m[idx].time, 6013.0, 6015.0, 6012.0, 6014.0, volume=200.0
            )
        trig_idx = next(i for i, b in enumerate(bars_135m) if b.time >= b1_end + 8100)
        bars_135m[trig_idx] = _bar(
            bars_135m[trig_idx].time, 6010.0, 6014.0, 6007.5, 6012.0, volume=500.0
        )

        now_ts = bars_135m[-1].time + 9000
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "405m"),
            bars_405m,
            root_symbol="MES",
            now_utc=now_ts,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            bars_135m,
            root_symbol="MES",
            now_utc=now_ts,
        )

        orig_sync = sqlite_store._upsert_bt7h_historical_events_batch_sync
        write_entered = threading.Event()
        write_active = 0
        max_concurrent_writes = 0
        write_lock = threading.Lock()
        stall_next_write = True
        aborted_caught = 0

        def _guarded_sync(
            items: Any,
            *,
            stop_event: threading.Event | None = None,
        ) -> Any:
            nonlocal write_active, max_concurrent_writes, aborted_caught, stall_next_write
            with write_lock:
                write_active += 1
                max_concurrent_writes = max(max_concurrent_writes, write_active)
                should_stall = stall_next_write
                if should_stall:
                    stall_next_write = False
            try:
                if should_stall:
                    write_entered.set()
                    if stop_event is not None:
                        stop_event.wait(timeout=5.0)
                    time.sleep(0.05)
                return orig_sync(items, stop_event=stop_event)
            except Bt7hWriteAbortedError:
                aborted_caught += 1
                raise
            finally:
                with write_lock:
                    write_active -= 1

        monkeypatch.setattr(
            sqlite_store, "_upsert_bt7h_historical_events_batch_sync", _guarded_sync
        )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
            job_timeout_sec=0.12,
        )
        await svc.start()
        try:
            j_timeout = svc.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[trig_idx - 1].time,
                end_ts=bars_135m[trig_idx].time,
            )
            j_after = svc.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[trig_idx].time,
                end_ts=bars_135m[trig_idx + 1].time,
            )
            for _ in range(100):
                if j_timeout.status == "FAILED" and j_after.status == "COMPLETED":
                    break
                await asyncio.sleep(0.03)
            assert j_timeout.status == "FAILED"
            assert j_after.status == "COMPLETED"
            assert max_concurrent_writes == 1
            assert write_active == 0
            assert aborted_caught == 1

            # Clear DB, then stall a write and call svc.stop() -> must join & roll back!
            with sqlite3.connect(tmp_path / "meta.db") as conn:
                conn.execute("DELETE FROM bt7h_signal_events")
                conn.commit()
            write_entered.clear()
            stall_next_write = True
            svc._job_timeout_sec = 10.0
            _ = svc.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[trig_idx - 1].time,
                end_ts=bars_135m[trig_idx].time,
            )
            for _ in range(100):
                if write_entered.is_set():
                    break
                await asyncio.sleep(0.01)
            assert write_entered.is_set()
            await svc.stop()
            assert write_active == 0
            assert aborted_caught == 2
            assert (await sqlite_store.query_bt7h_signal_events(contract_id=cid)).total_count == 0
        finally:
            await svc.stop()
    finally:
        sqlite_store.close()


async def test_backfill_two_empty_caches_start_ts_invariance_and_truncated_propagation(
    tmp_path: Path,
) -> None:
    """Contract: Empty-cache backfill=True starts at earliest cache epoch & propagates truncated.

    Defect caught: Any sliding day cutoff in backfill=True causing two empty caches scanned at
    different start_ts anchors to miss a >90d active 405m zone or silently drop truncated=True
    from HistoryBackfillService (P1-001).
    """
    cid = "CON.F.US.MES.Z26"
    t0 = _et_ts(2026, 7, 1, 18, 0)
    template_405m = _closed_series(start_ts=t0, tf="405m", count=360, base_price=6000.0)
    b21_t = template_405m[21].time
    assert (template_405m[-1].time - b21_t) > 105 * 86400

    # Trigger bar sits near the tail (>105 days after the 405m LOW zone was formed).
    trig_135_open = first_bucket_open_at_or_after(template_405m[-4].time, "135m")
    _, trig_135_end = bucket_bounds(trig_135_open, "135m", root_symbol="MES")
    late_resamp_start = template_405m[-6].time

    bars_15m: list[OHLCVBar] = []
    # Keep prior 405m bars pre-aggregated for speed on 354 prefix buckets, while late buckets have
    # full 15m data for 135m/45m/15m MTF warmup and trigger formation via backfill=True.
    # For backfill=True via HistoryService(timeframe="15m"), populate full 15m source bars!
    for idx, b405 in enumerate(template_405m):
        _, b405_end = bucket_bounds(b405.time, "405m", root_symbol="MES")
        if idx == 20:
            o_val, h_val, l_val, c_val = 6010.0, 6012.0, 5995.0, 5998.0
        elif idx == 21:
            o_val, h_val, l_val, c_val = 5999.0, 6022.0, 5998.0, 6020.0
        else:
            o_val = 6015.0
            c_val = 6017.0 + (idx % 3) * 0.5
            h_val = c_val + 1.5
            l_val = o_val - 1.0

        cur_15 = b405.time
        sub_opens: list[int] = []
        while cur_15 < b405_end:
            s_open, s_end = bucket_bounds(cur_15, "15m", root_symbol="MES")
            if has_open_session_in_range(s_open, s_end, root_symbol="MES"):
                sub_opens.append(s_open)
            cur_15 = s_end

        for s_idx, s_open in enumerate(sub_opens):
            if trig_135_open <= s_open < trig_135_end:
                sub_o = 6010.0 if s_idx % len(sub_opens) == 0 else 6011.0
                sub_c = 6012.0 if s_open + 900 >= trig_135_end else 6010.5
                sub_l = 6007.5 if s_open == trig_135_open else 6010.0
                sub_h = 6014.0
            else:
                sub_o = o_val if s_idx == 0 else (o_val + c_val) / 2.0
                sub_c = c_val if s_idx == len(sub_opens) - 1 else (o_val + c_val) / 2.0
                sub_h = h_val
                sub_l = l_val
            bars_15m.append(_bar(s_open, sub_o, sub_h, sub_l, sub_c, volume=100.0))

    now_ts = bars_15m[-1].time + 1800
    expected_zone_id = compute_bt7h_zone_id(
        provider="topstepx",
        live_mode=False,
        contract_id=cid,
        calculation_version=BT7H_CALCULATION_VERSION,
        kind="LOW",
        bar1_time_utc=b21_t,
        bar2_time_utc=b21_t,
    )

    async def _run_on_empty_cache(
        subdir: str, *, start_ts: int, upstream_truncated: bool
    ) -> tuple[Any, list[dict[str, Any]]]:
        cache_dir = tmp_path / subdir
        cache_dir.mkdir(parents=True, exist_ok=True)
        sq = SqliteStore(cache_dir / "meta.db")
        sq.initialize()
        pq = ParquetStore(cache_dir, sqlite_store=sq)
        calls: list[dict[str, Any]] = []

        class _StubHistory:
            async def sync_and_read_bars(
                self,
                *,
                contract_id: str,
                live: bool,
                timeframe: str,
                start_ts: int,
                end_ts: int,
                include_partial: bool = False,
                root_symbol: str | None = None,
                now_utc: int | None = None,
                allow_upstream: bool = True,
            ) -> HistoryQueryResult:
                calls.append({"start_ts": start_ts, "end_ts": end_ts, "timeframe": timeframe})
                in_slice = [b for b in bars_15m if start_ts <= b.time <= end_ts]
                key = StorageDatasetKey("topstepx", live, contract_id, "15m")
                await pq.upsert_bars(key, in_slice, root_symbol=root_symbol, now_utc=now_utc)
                return HistoryQueryResult(
                    key=key,
                    timeframe="15m",
                    root_symbol=root_symbol or "MES",
                    bars=in_slice,
                    is_complete=not upstream_truncated,
                    truncated=upstream_truncated,
                    provider_gap=False,
                    quarantined_count=0,
                    upstream_requests=1,
                )

        try:
            svc = Bt7hDatasetService(
                Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=cache_dir),
                parquet_store=pq,
                sqlite_store=sq,
                history_service=cast(Any, _StubHistory()),
                clock=lambda: now_ts,
            )
            res = await svc.scan_historical(
                contract_id=cid,
                live_mode=False,
                start_ts=start_ts,
                end_ts=trig_135_end,
                backfill=True,
            )
            assert res["events_detected"] == 1
            page = await svc.query_events(contract_id=cid, live_mode=False)
            assert page.total_count == 1
            return page.items[0], calls
        finally:
            sq.close()

    ev_early, calls_early = await _run_on_empty_cache(
        "cache_early",
        start_ts=trig_135_open - 30 * 86400,
        upstream_truncated=False,
    )
    ev_late, calls_late = await _run_on_empty_cache(
        "cache_late",
        start_ts=trig_135_open,
        upstream_truncated=False,
    )
    assert calls_early[0]["start_ts"] == DEFAULT_MIN_BAR_TIMESTAMP
    assert calls_late[0]["start_ts"] == DEFAULT_MIN_BAR_TIMESTAMP
    assert late_resamp_start < trig_135_open
    assert ev_early.zone_id == expected_zone_id
    assert ev_late.zone_id == ev_early.zone_id
    assert ev_early.tm_405m_value is not None
    assert ev_late.tm_405m_value == pytest.approx(ev_early.tm_405m_value)
    assert ev_late.tm_135m_value == pytest.approx(ev_early.tm_135m_value)
    assert ev_late.cci_135m == pytest.approx(ev_early.cci_135m)
    assert "prefix_truncated" not in json.loads(ev_early.quality_flags_json)
    assert "prefix_truncated" not in json.loads(ev_late.quality_flags_json)

    ev_trunc, calls_trunc = await _run_on_empty_cache(
        "cache_trunc",
        start_ts=trig_135_open,
        upstream_truncated=True,
    )
    assert calls_trunc[0]["start_ts"] == DEFAULT_MIN_BAR_TIMESTAMP
    assert json.loads(ev_trunc.quality_flags_json).get("prefix_truncated") is True


async def test_stop_waits_for_native_compute_thread_join_before_return_and_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: stop() joins active compute threads before returning and before restart.

    Defect caught: asyncio.wait_for timeout or double-cancel letting stop() return while native
    worker thread is still running or overlapping a restarted worker (P1-002).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_135m = _closed_series(start_ts=t0, tf="135m", count=16, base_price=6014.0)
        now_ts = bars_135m[-1].time + 9000
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            bars_135m,
            root_symbol="MES",
            now_utc=now_ts,
        )

        orig_eval = dataset_mod._evaluate_historical_scan_sync
        eval_entered = threading.Event()
        thread_exited = threading.Event()
        active_evals = 0
        max_concurrent_evals = 0
        eval_lock = threading.Lock()
        stall_first_eval = True

        def _guarded_eval(*args: Any, **kwargs: Any) -> Any:
            nonlocal active_evals, max_concurrent_evals, stall_first_eval
            with eval_lock:
                active_evals += 1
                max_concurrent_evals = max(max_concurrent_evals, active_evals)
                should_stall = stall_first_eval
                if should_stall:
                    stall_first_eval = False
            try:
                if should_stall:
                    eval_entered.set()
                    stop_ev: threading.Event | None = kwargs.get("stop_event")
                    if stop_ev is not None:
                        stop_ev.wait(timeout=3.0)
                    time.sleep(0.08)
                return orig_eval(*args, **kwargs)
            finally:
                with eval_lock:
                    active_evals -= 1
                if should_stall:
                    thread_exited.set()

        monkeypatch.setattr(dataset_mod, "_evaluate_historical_scan_sync", _guarded_eval)

        svc1 = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        await svc1.start()
        job1 = svc1.submit_scan_job(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_135m[0].time,
            end_ts=bars_135m[-1].time,
        )
        for _ in range(100):
            if eval_entered.is_set():
                break
            await asyncio.sleep(0.01)
        assert eval_entered.is_set()
        assert not thread_exited.is_set()

        # stop() must NOT return until the native compute thread has completely exited.
        await svc1.stop()
        assert thread_exited.is_set()
        assert active_evals == 0
        assert job1.status == "FAILED"
        assert job1.error == "Cancelled on service shutdown"

        # Restarting a fresh service afterwards runs serially without any lingering overlap.
        svc2 = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        await svc2.start()
        try:
            job2 = svc2.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[0].time,
                end_ts=bars_135m[-1].time,
            )
            for _ in range(100):
                if job2.status == "COMPLETED":
                    break
                await asyncio.sleep(0.02)
            assert job2.status == "COMPLETED"
            assert max_concurrent_evals == 1
            assert active_evals == 0
        finally:
            await svc2.stop()
    finally:
        sqlite_store.close()


async def test_sqlite_batch_rollback_mid_transaction_before_commit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Mid-transaction stop_event aborts before commit and rolls back partial writes.

    Defect caught: Batch upsert committing partial rows when stop_event triggers between SQL
    statements and conn.commit() inside a single transaction.
    """
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        cid = "CON.F.US.MES.Z26"
        t0 = _et_ts(2026, 11, 2, 18, 0)
        z = _sample_zone(
            contract_id=cid,
            live_mode=False,
            bar1_time=t0,
            bar2_time=t0 + 24300,
        )
        b1 = _bar(t0 + 48600, 6010.0, 6014.0, 6007.5, 6012.0, volume=300.0)
        b2 = _bar(t0 + 56700, 6011.0, 6015.0, 6008.0, 6013.0, volume=320.0)
        _, b2_end = bucket_bounds(b2.time, "135m", root_symbol="MES")
        snap = build_mtf_feature_snapshot(
            bars_by_tf={
                "15m": [b1, b2],
                "45m": [b1, b2],
                "135m": [b1, b2],
                "405m": [b1],
            },
            zone=z,
            prev_135m=b1,
            curr_135m=b2,
            trigger_close_utc=b2_end,
            tick_size=0.25,
            root_symbol="MES",
        )

        _, b1_end = bucket_bounds(b1.time, "135m", root_symbol="MES")
        items = [
            Bt7hHistoricalEventInput(
                event_id=compute_bt7h_event_id(
                    provider="topstepx",
                    live_mode=False,
                    contract_id=cid,
                    calculation_version=BT7H_CALCULATION_VERSION,
                    zone_id=z.zone_id,
                    bar_135m_time_utc=bar.time,
                ),
                provider="topstepx",
                live_mode=False,
                symbol="MES",
                contract_id=cid,
                zone=z,
                case_type="CASE_1_SUPER_REVERSE",
                curr_135m=bar,
                bar_135m_close_utc=bar_end,
                snapshot=snap,
                updated_at_utc=b2_end + 8100,
            )
            for bar, bar_end in ((b1, b1_end), (b2, b2_end))
        ]

        stop_event = threading.Event()
        orig_validate = sqlite_store._validate_historical_bt7h_item
        calls = 0

        def _validate_then_abort(*args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            res = orig_validate(*args, **kwargs)
            if calls == 2:
                # Fires AFTER row 1 INSERT executed in the open transaction, BEFORE conn.commit().
                stop_event.set()
            return res

        monkeypatch.setattr(sqlite_store, "_validate_historical_bt7h_item", _validate_then_abort)

        with pytest.raises(Bt7hWriteAbortedError, match="aborted before commit"):
            await sqlite_store.upsert_bt7h_historical_events_batch(
                items,
                stop_event=stop_event,
            )

        assert calls == 2
        page = await sqlite_store.query_bt7h_signal_events(contract_id=cid)
        assert page.total_count == 0
    finally:
        sqlite_store.close()


def _build_mes_backfill_trigger_bars_15m() -> tuple[list[OHLCVBar], int, int, int]:
    """Build 10 405m-equivalent MES 15m bars with a LOW zone at 2-3 and 135m Case 1 trigger."""
    t0 = _et_ts(2026, 11, 2, 18, 0)
    template_405m = _closed_series(start_ts=t0, tf="405m", count=10, base_price=6000.0)
    b3_t = template_405m[3].time
    _, b3_end = bucket_bounds(b3_t, "405m", root_symbol="MES")
    trig_135_open = first_bucket_open_at_or_after(b3_end, "135m")
    _, trig_135_end = bucket_bounds(trig_135_open, "135m", root_symbol="MES")

    bars_15m: list[OHLCVBar] = []
    for idx, b405 in enumerate(template_405m):
        _, b405_end = bucket_bounds(b405.time, "405m", root_symbol="MES")
        if idx == 2:
            o_val, h_val, l_val, c_val = 6010.0, 6012.0, 5995.0, 5998.0
        elif idx == 3:
            o_val, h_val, l_val, c_val = 5999.0, 6022.0, 5998.0, 6020.0
        else:
            o_val, c_val = 6015.0, 6017.0 + (idx % 3) * 0.5
            h_val, l_val = c_val + 1.5, o_val - 1.0

        cur_15 = b405.time
        sub_opens: list[int] = []
        while cur_15 < b405_end:
            s_open, s_end = bucket_bounds(cur_15, "15m", root_symbol="MES")
            if has_open_session_in_range(s_open, s_end, root_symbol="MES"):
                sub_opens.append(s_open)
            cur_15 = s_end

        for s_idx, s_open in enumerate(sub_opens):
            if trig_135_open <= s_open < trig_135_end:
                sub_o = 6010.0 if s_idx == 0 else 6011.0
                sub_c = 6012.0 if s_open + 900 >= trig_135_end else 6010.5
                sub_l = 6007.5 if s_open == trig_135_open else 6010.0
                sub_h = 6014.0
            else:
                sub_o = o_val if s_idx == 0 else (o_val + c_val) / 2.0
                sub_c = c_val if s_idx == len(sub_opens) - 1 else (o_val + c_val) / 2.0
                sub_h, sub_l = h_val, l_val
            bars_15m.append(_bar(s_open, sub_o, sub_h, sub_l, sub_c, volume=100.0))

    now_ts = bars_15m[-1].time + 1800
    return bars_15m, trig_135_open, trig_135_end, now_ts


async def test_coalesce_upgrades_queued_backfill_false_to_true_even_when_queue_full(
    tmp_path: Path,
) -> None:
    """Contract: 4-field coalescing upgrades QUEUED backfill=False->True even at max_queued_jobs.

    Defect caught: Including backfill in the coalescing key or blocking backfill=True behind a
    QUEUED backfill=False request with 429 when max_queued_jobs=1 (P1-002).
    """
    cid = "CON.F.US.MES.Z26"
    bars_15m, trig_135_open, trig_135_end, now_ts = _build_mes_backfill_trigger_bars_15m()

    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store: ParquetStore = app.state.parquet_store
        sqlite_store: SqliteStore = app.state.sqlite_store
        orig_svc: Bt7hDatasetService = app.state.bt7h_dataset_service
        await orig_svc.stop()

        sync_calls: list[int] = []

        class _StubHistory:
            async def sync_and_read_bars(
                self,
                *,
                contract_id: str,
                live: bool,
                timeframe: str,
                start_ts: int,
                end_ts: int,
                include_partial: bool = False,
                root_symbol: str | None = None,
                now_utc: int | None = None,
                allow_upstream: bool = True,
            ) -> HistoryQueryResult:
                sync_calls.append(start_ts)
                in_slice = [b for b in bars_15m if start_ts <= b.time <= end_ts]
                key = StorageDatasetKey("topstepx", live, contract_id, "15m")
                await parquet_store.upsert_bars(
                    key, in_slice, root_symbol=root_symbol, now_utc=now_utc
                )
                return HistoryQueryResult(
                    key=key,
                    timeframe="15m",
                    root_symbol=root_symbol or "MES",
                    bars=in_slice,
                    is_complete=True,
                    truncated=False,
                    provider_gap=False,
                    quarantined_count=0,
                    upstream_requests=1,
                )

        bounded_svc = Bt7hDatasetService(
            app.state.settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            history_service=cast(Any, _StubHistory()),
            clock=lambda: now_ts,
            max_queued_jobs=1,
        )
        # Leave dispatcher stopped initially so job stays QUEUED and queue is full (1/1).
        app.state.bt7h_dataset_service = bounded_svc
        try:
            r1 = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": trig_135_open,
                    "end_ts": trig_135_end,
                    "backfill": False,
                },
            )
            assert r1.status_code == 202
            j1 = r1.json()
            assert j1["status"] == "QUEUED"
            assert j1["backfill"] is False
            assert j1["coalesced_count"] == 0

            # A distinct window hits 429, proving queue is genuinely at capacity.
            r_other = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": trig_135_open - 8100,
                    "end_ts": trig_135_end,
                    "backfill": False,
                },
            )
            assert r_other.status_code == 429

            # Same 4-field key with backfill=True coalesces to job_id and upgrades backfill=True!
            r2 = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": trig_135_open,
                    "end_ts": trig_135_end,
                    "backfill": True,
                },
            )
            assert r2.status_code == 202
            j2 = r2.json()
            assert j2["job_id"] == j1["job_id"]
            assert j2["status"] == "QUEUED"
            assert j2["backfill"] is True
            assert j2["coalesced_count"] == 1

            # Start dispatcher and verify the upgraded backfill=True executes on empty cache.
            await bounded_svc.start()
            final_job: dict[str, Any] = {}
            for _ in range(100):
                poll = await client.get(f"/api/bt7h/scan/{j1['job_id']}")
                assert poll.status_code == 200
                final_job = poll.json()
                if final_job["status"] in {"COMPLETED", "FAILED"}:
                    break
                await asyncio.sleep(0.02)

            assert final_job["status"] == "COMPLETED"
            assert final_job["backfill"] is True
            assert len(sync_calls) == 1
            assert sync_calls[0] == DEFAULT_MIN_BAR_TIMESTAMP
            assert final_job["events_detected"] == 2
            assert final_job["events_inserted"] == 2
        finally:
            await bounded_svc.stop()
            app.state.bt7h_dataset_service = orig_svc


async def test_timeout_and_stop_join_stalled_sqlite_coverage_and_history_backfill_threads(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Deadline timeout & stop() join in-flight coverage and backfill to_thread readers.

    Defect caught: Raw asyncio.wait_for returning while sqlite_store.get_coverage_intervals or
    history_service.sync_and_read_bars threads are still active or holding SQLite locks (P1-001).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_135m = _closed_series(start_ts=t0, tf="135m", count=10, base_price=6014.0)
        now_ts = bars_135m[-1].time + 9000
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", False, cid, "135m"),
            bars_135m,
            root_symbol="MES",
            now_utc=now_ts,
        )

        # Part A: Stall SqliteStore._get_coverage_intervals_sync inside asyncio.to_thread.
        orig_cov_sync = sqlite_store._get_coverage_intervals_sync
        cov_entered = threading.Event()
        cov_exited = threading.Event()
        stall_cov = True

        def _slow_cov_sync(key: StorageDatasetKey) -> Any:
            nonlocal stall_cov
            if stall_cov:
                stall_cov = False
                cov_entered.set()
                try:
                    time.sleep(0.14)
                    return orig_cov_sync(key)
                finally:
                    cov_exited.set()
            return orig_cov_sync(key)

        monkeypatch.setattr(sqlite_store, "_get_coverage_intervals_sync", _slow_cov_sync)

        svc_timeout = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
            job_timeout_sec=0.05,
        )
        await svc_timeout.start()
        try:
            j_cov_to = svc_timeout.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[0].time,
                end_ts=bars_135m[-1].time,
            )
            for _ in range(100):
                if j_cov_to.status in {"COMPLETED", "FAILED"}:
                    break
                await asyncio.sleep(0.01)
            assert j_cov_to.status == "FAILED"
            assert cov_entered.is_set()
            assert cov_exited.is_set()

            # Stall coverage read again, then stop() before it finishes -> must join thread.
            cov_entered.clear()
            cov_exited.clear()
            stall_cov = True
            svc_timeout._job_timeout_sec = 5.0
            j_cov_stop = svc_timeout.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[0].time,
                end_ts=bars_135m[-1].time,
            )
            for _ in range(100):
                if cov_entered.is_set():
                    break
                await asyncio.sleep(0.01)
            assert cov_entered.is_set()
            assert not cov_exited.is_set()
            await svc_timeout.stop()
            assert cov_exited.is_set()
            assert j_cov_stop.status == "FAILED"
        finally:
            await svc_timeout.stop()

        # Part B: Multi-step async HistoryService.sync_and_read_bars cancels before extra pages.
        hist_entered = threading.Event()
        cleanup_done = threading.Event()
        cancelled_seen = False
        rest_calls = 0

        class _MultiStepAsyncHistory:
            async def sync_and_read_bars(
                self,
                *,
                contract_id: str,
                live: bool,
                timeframe: str,
                start_ts: int,
                end_ts: int,
                include_partial: bool = False,
                root_symbol: str | None = None,
                now_utc: int | None = None,
                allow_upstream: bool = True,
            ) -> HistoryQueryResult:
                nonlocal cancelled_seen, rest_calls
                key = StorageDatasetKey("topstepx", live, contract_id, timeframe)
                try:
                    for page_idx in range(5):
                        rest_calls += 1
                        if page_idx == 0:
                            hist_entered.set()
                        await asyncio.sleep(0.08)
                except asyncio.CancelledError:
                    cancelled_seen = True
                    await asyncio.sleep(0.04)
                    cleanup_done.set()
                    raise
                return HistoryQueryResult(
                    key=key,
                    timeframe=timeframe,
                    root_symbol=root_symbol or "MES",
                    bars=[],
                    is_complete=True,
                    truncated=False,
                    provider_gap=False,
                    quarantined_count=0,
                    upstream_requests=rest_calls,
                )

        svc_hist = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            history_service=cast(Any, _MultiStepAsyncHistory()),
            clock=lambda: now_ts,
            job_timeout_sec=0.04,
        )
        await svc_hist.start()
        try:
            j_hist_to = svc_hist.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[0].time,
                end_ts=bars_135m[-1].time,
                backfill=True,
            )
            for _ in range(100):
                if j_hist_to.status in {"COMPLETED", "FAILED"}:
                    break
                await asyncio.sleep(0.01)
            assert j_hist_to.status == "FAILED"
            assert hist_entered.is_set()
            assert cancelled_seen is True
            assert cleanup_done.is_set()
            assert rest_calls == 1

            hist_entered.clear()
            cleanup_done.clear()
            cancelled_seen = False
            rest_calls = 0
            svc_hist._job_timeout_sec = 5.0
            j_hist_stop = svc_hist.submit_scan_job(
                contract_id=cid,
                live_mode=False,
                start_ts=bars_135m[0].time,
                end_ts=bars_135m[-1].time,
                backfill=True,
            )
            for _ in range(100):
                if hist_entered.is_set():
                    break
                await asyncio.sleep(0.01)
            assert hist_entered.is_set()
            assert not cleanup_done.is_set()
            await svc_hist.stop()
            assert cancelled_seen is True
            assert cleanup_done.is_set()
            assert rest_calls == 1
            assert j_hist_stop.status == "FAILED"
        finally:
            await svc_hist.stop()
    finally:
        sqlite_store.close()


async def test_coalesce_upgrades_already_running_backfill_false_to_true(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Coalescing backfill=True into a RUNNING backfill=False job upgrades & executes.

    Defect caught: Dropping backfill=True intent when coalescing into an in-flight RUNNING
    backfill=False job on the same (contract_id, live_mode, start_ts, end_ts) key (P1-002).
    """
    cid = "CON.F.US.MES.Z26"
    bars_15m, trig_135_open, trig_135_end, now_ts = _build_mes_backfill_trigger_bars_15m()

    async with _async_client(tmp_path) as (client, app):
        csrf = await _login(client)
        parquet_store: ParquetStore = app.state.parquet_store
        sqlite_store: SqliteStore = app.state.sqlite_store
        orig_svc: Bt7hDatasetService = app.state.bt7h_dataset_service
        await orig_svc.stop()

        sync_calls: list[int] = []
        pass1_entered = asyncio.Event()
        release_pass1 = asyncio.Event()
        orig_read_bars = parquet_store.read_bars
        paused_once = False

        async def _paused_first_read(*args: Any, **kwargs: Any) -> list[OHLCVBar]:
            nonlocal paused_once
            if not paused_once:
                paused_once = True
                pass1_entered.set()
                await release_pass1.wait()
            return await orig_read_bars(*args, **kwargs)

        monkeypatch.setattr(parquet_store, "read_bars", _paused_first_read)

        class _StubHistory:
            async def sync_and_read_bars(
                self,
                *,
                contract_id: str,
                live: bool,
                timeframe: str,
                start_ts: int,
                end_ts: int,
                include_partial: bool = False,
                root_symbol: str | None = None,
                now_utc: int | None = None,
                allow_upstream: bool = True,
            ) -> HistoryQueryResult:
                sync_calls.append(start_ts)
                in_slice = [b for b in bars_15m if start_ts <= b.time <= end_ts]
                key = StorageDatasetKey("topstepx", live, contract_id, "15m")
                await parquet_store.upsert_bars(
                    key, in_slice, root_symbol=root_symbol, now_utc=now_utc
                )
                return HistoryQueryResult(
                    key=key,
                    timeframe="15m",
                    root_symbol=root_symbol or "MES",
                    bars=in_slice,
                    is_complete=True,
                    truncated=False,
                    provider_gap=False,
                    quarantined_count=0,
                    upstream_requests=1,
                )

        svc = Bt7hDatasetService(
            app.state.settings,
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            history_service=cast(Any, _StubHistory()),
            clock=lambda: now_ts,
        )
        await svc.start()
        app.state.bt7h_dataset_service = svc
        try:
            r1 = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": trig_135_open,
                    "end_ts": trig_135_end,
                    "backfill": False,
                },
            )
            assert r1.status_code == 202
            job_id = r1.json()["job_id"]

            await asyncio.wait_for(pass1_entered.wait(), timeout=2.0)
            running_view = (await client.get(f"/api/bt7h/scan/{job_id}")).json()
            assert running_view["status"] == "RUNNING"
            assert running_view["backfill"] is False

            # Coalesce backfill=True while pass 1 (backfill=False) is mid-execution.
            r2 = await client.post(
                "/api/bt7h/scan",
                headers={"X-CSRF-Token": csrf},
                json={
                    "contract_id": cid,
                    "live_mode": False,
                    "start_ts": trig_135_open,
                    "end_ts": trig_135_end,
                    "backfill": True,
                },
            )
            assert r2.status_code == 202
            j2 = r2.json()
            assert j2["job_id"] == job_id
            assert j2["status"] == "RUNNING"
            assert j2["backfill"] is True
            assert j2["coalesced_count"] == 1

            release_pass1.set()
            final_job: dict[str, Any] = {}
            for _ in range(100):
                poll = await client.get(f"/api/bt7h/scan/{job_id}")
                assert poll.status_code == 200
                final_job = poll.json()
                if final_job["status"] in {"COMPLETED", "FAILED"}:
                    break
                await asyncio.sleep(0.02)

            assert final_job["status"] == "COMPLETED"
            assert final_job["backfill"] is True
            assert len(sync_calls) == 1
            assert sync_calls[0] == DEFAULT_MIN_BAR_TIMESTAMP
            assert final_job["events_detected"] == 2
            assert final_job["events_inserted"] == 2
        finally:
            release_pass1.set()
            await svc.stop()
            app.state.bt7h_dataset_service = orig_svc


async def test_real_history_service_cancellation_and_stop_joins_sqlite_thread(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Real HistoryBackfillService joins SQLite to_thread calls & halts REST on cancel.

    Defect caught: Unjoined SqliteStore to_thread calls inside HistoryBackfillService continuing
    after timeout/stop() or firing subsequent missing_closed REST calls (BT7H-P1-001, P2-001).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=16, base_price=6000.0)
        now_ts = bars_15m[-1].time + 1800
        # Pre-seed middle interval COMPLETE so compute_missing_ranges yields 2 separate gaps.
        key_15 = StorageDatasetKey("topstepx", False, cid, "15m")
        await sqlite_store.record_coverage(
            key_15,
            bars_15m[4].time,
            bars_15m[8].time,
            status="COMPLETE",
        )

        rest_requests = 0

        async def _handler(request: httpx.Request) -> httpx.Response:
            nonlocal rest_requests
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-ok"})
            if request.url.path == "/api/History/retrieveBars":
                rest_requests += 1
                payload = json.loads(request.content.decode("utf-8"))
                req_start = int(datetime.fromisoformat(str(payload["startTime"])).timestamp())
                req_end = int(datetime.fromisoformat(str(payload["endTime"])).timestamp())
                wire = [
                    {
                        "t": b.time,
                        "o": b.open,
                        "h": b.high,
                        "l": b.low,
                        "c": b.close,
                        "v": b.volume,
                    }
                    for b in bars_15m
                    if req_start <= b.time <= req_end
                ]
                return httpx.Response(200, json={"success": True, "bars": wire})
            return httpx.Response(404)

        settings = Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path)
        async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
            auth = TopstepAuthService(settings, http_client)
            await auth.login("alice", "key-1")
            rest_client = TopstepRestClient(settings, auth, http_client)
            history_svc = HistoryBackfillService(settings, rest_client, parquet_store, sqlite_store)

            orig_rec_cov = sqlite_store._record_coverage_sync
            cov_entered = threading.Event()
            cov_exited = threading.Event()
            stall_rec = True

            def _slow_rec_cov(*args: Any, **kwargs: Any) -> Any:
                nonlocal stall_rec
                # Stall only on Step 2 post-REST COMPLETE commit (not Step 0 repair_in_progress).
                if stall_rec and kwargs.get("status") == "COMPLETE":
                    stall_rec = False
                    cov_entered.set()
                    try:
                        time.sleep(0.14)
                        return orig_rec_cov(*args, **kwargs)
                    finally:
                        cov_exited.set()
                return orig_rec_cov(*args, **kwargs)

            monkeypatch.setattr(sqlite_store, "_record_coverage_sync", _slow_rec_cov)

            svc = Bt7hDatasetService(
                settings,
                parquet_store=parquet_store,
                sqlite_store=sqlite_store,
                history_service=history_svc,
                clock=lambda: now_ts,
                job_timeout_sec=0.05,
            )
            await svc.start()
            try:
                j_to = svc.submit_scan_job(
                    contract_id=cid,
                    live_mode=False,
                    start_ts=bars_15m[0].time,
                    end_ts=bars_15m[-1].time,
                    backfill=True,
                )
                for _ in range(100):
                    if j_to.status in {"COMPLETED", "FAILED"}:
                        break
                    await asyncio.sleep(0.01)
                assert j_to.status == "FAILED"
                assert cov_entered.is_set()
                assert cov_exited.is_set()
                # Only 1st missing interval ran; 2nd missing interval REST call was cancelled.
                assert rest_requests == 1

                # Repeat under svc.stop(): stop() must wait until SQLite thread finishes exiting.
                cov_entered.clear()
                cov_exited.clear()
                stall_rec = True
                rest_requests = 0
                svc._job_timeout_sec = 5.0
                j_stop = svc.submit_scan_job(
                    contract_id=cid,
                    live_mode=False,
                    start_ts=bars_15m[0].time,
                    end_ts=bars_15m[-1].time,
                    backfill=True,
                )
                for _ in range(100):
                    if cov_entered.is_set():
                        break
                    await asyncio.sleep(0.01)
                assert cov_entered.is_set()
                assert not cov_exited.is_set()
                await svc.stop()
                assert cov_exited.is_set()
                assert j_stop.status == "FAILED"
                assert rest_requests == 1
            finally:
                await svc.stop()
    finally:
        sqlite_store.close()


async def test_real_history_service_large_batch_validation_off_event_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract: Validating 20_000 raw bars in real HistoryBackfillService stays off-event-loop.

    Defect caught: Synchronous _validate_and_quarantine starving concurrent asyncio tasks when
    backfilling large bar histories, or ignoring stop_event during validation (P2-002).
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        raw_bars = [
            {
                "t": t0 + i * 60,
                "o": 6000.0 + (i % 5) * 0.25,
                "h": 6002.0 + (i % 5) * 0.25,
                "l": 5999.0 + (i % 5) * 0.25,
                "c": 6001.0 + (i % 5) * 0.25,
                "v": 25.0,
            }
            for i in range(20_000)
        ]
        start_ts = t0
        end_ts = t0 + 20_000 * 60
        now_ts = end_ts + 300

        async def _handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/Auth/loginKey":
                return httpx.Response(200, json={"success": True, "token": "jwt-ok"})
            if request.url.path == "/api/History/retrieveBars":
                payload = json.loads(request.content.decode("utf-8"))
                req_start = int(datetime.fromisoformat(str(payload["startTime"])).timestamp())
                req_end = int(datetime.fromisoformat(str(payload["endTime"])).timestamp())
                limit = int(payload["limit"])
                page = [b for b in raw_bars if req_start <= int(b["t"]) <= req_end][-limit:]
                return httpx.Response(200, json={"success": True, "bars": page})
            return httpx.Response(404)

        settings = Settings(
            app_password_hash=TEST_PASSWORD_HASH,
            data_dir=tmp_path,
            history_page_limit=20_000,
            history_max_pages=3,
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
            auth = TopstepAuthService(settings, http_client)
            await auth.login("alice", "key-1")
            rest_client = TopstepRestClient(settings, auth, http_client)
            history_svc = HistoryBackfillService(settings, rest_client, parquet_store, sqlite_store)

            event_loop_thread_id = threading.get_ident()
            validation_threads: list[int] = []
            validation_started = threading.Event()
            validation_allow_finish = threading.Event()
            heartbeat_during_validation = 0
            orig_validate = history_svc._validate_and_quarantine

            def _wrapped_validate(*args: Any, **kwargs: Any) -> Any:
                validation_threads.append(threading.get_ident())
                validation_started.set()
                # Bound wait so a broken synchronous path fails cleanly instead of hanging.
                validation_allow_finish.wait(timeout=5.0)
                return orig_validate(*args, **kwargs)

            done = asyncio.Event()
            tick_times: list[float] = []

            async def _heartbeat() -> None:
                nonlocal heartbeat_during_validation
                loop = asyncio.get_running_loop()
                while not done.is_set():
                    tick_times.append(loop.time())
                    if validation_started.is_set() and not validation_allow_finish.is_set():
                        heartbeat_during_validation += 1
                        if heartbeat_during_validation >= 3:
                            validation_allow_finish.set()
                    await asyncio.sleep(0.005)

            monkeypatch.setattr(history_svc, "_validate_and_quarantine", _wrapped_validate)
            hb_task = asyncio.create_task(_heartbeat())
            try:
                res = await history_svc.sync_and_read_bars(
                    contract_id=cid,
                    live=False,
                    timeframe="1m",
                    start_ts=start_ts,
                    end_ts=end_ts,
                    root_symbol="MES",
                    now_utc=now_ts,
                    allow_upstream=True,
                )
            finally:
                validation_allow_finish.set()
                monkeypatch.setattr(history_svc, "_validate_and_quarantine", orig_validate)
                done.set()
                await hb_task

            assert len(res.bars) > 10_000
            assert validation_threads, "Expected _validate_and_quarantine to execute"
            assert all(tid != event_loop_thread_id for tid in validation_threads)
            assert heartbeat_during_validation >= 3
            assert len(tick_times) >= 5
            max_gap_limit = 1.0 if sys.platform == "win32" else 0.25
            max_gap = max(b - a for a, b in zip(tick_times[:-1], tick_times[1:], strict=True))
            assert max_gap < max_gap_limit

            # Mid-validation stop_event aborts cleanly with CancelledError.
            stop_ev = threading.Event()
            stop_ev.set()
            with pytest.raises(asyncio.CancelledError):
                await history_svc.sync_and_read_bars(
                    contract_id=cid,
                    live=False,
                    timeframe="15m",
                    start_ts=start_ts,
                    end_ts=end_ts,
                    root_symbol="MES",
                    now_utc=now_ts,
                    allow_upstream=True,
                    stop_event=stop_ev,
                )
    finally:
        sqlite_store.close()


async def test_end_to_end_bt7h_high_short_mfe_mae_persistence_and_query(tmp_path: Path) -> None:
    """Contract: End-to-end BT_7H_HIGH historical scan persists short +1/+3/+6 MFE/MAE ticks.

    Defect caught: Polarity inversion on HIGH zones, wrong reference price, or unintended live
    alert claims during end-to-end HIGH zone historical scan.
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=32, base_price=6000.0)
        # Keep 0..20 strictly green so no prior zones form, then 21 red -> HIGH zone [6000, 6016].
        for idx in range(21):
            bars_405m[idx] = _bar(
                bars_405m[idx].time, 6012.0, 6018.0, 6011.0, 6016.0, volume=900.0
            )
        b21_t = bars_405m[21].time
        bars_405m[21] = _bar(b21_t, 6015.0, 6017.0, 5998.0, 6000.0, volume=1100.0)
        for idx in range(22, len(bars_405m)):
            bars_405m[idx] = _bar(
                bars_405m[idx].time, 5998.0, 5999.0, 5992.0, 5994.0, volume=850.0
            )
        _, b21_end = bucket_bounds(b21_t, "405m", root_symbol="MES")

        bars_135m = _closed_series(start_ts=t0, tf="135m", count=140, base_price=5996.0)
        bars_45m = _closed_series(start_ts=t0, tf="45m", count=420, base_price=5996.0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=1260, base_price=5996.0)

        for idx in range(len(bars_135m)):
            bars_135m[idx] = _bar(
                bars_135m[idx].time, 5997.0, 5999.0, 5993.0, 5995.0, volume=200.0
            )

        trig_idx = next(i for i, b in enumerate(bars_135m) if b.time >= b21_end + 8100)
        # Trigger bar sweeps up >= mid (6008.0) and closes bearish at 6002.0 < open (6006.0).
        bars_135m[trig_idx - 1] = _bar(
            bars_135m[trig_idx - 1].time, 5998.0, 5999.0, 5994.0, 5996.0, volume=220.0
        )
        bars_135m[trig_idx] = _bar(
            bars_135m[trig_idx].time, 6006.0, 6012.0, 5999.0, 6002.0, volume=500.0
        )
        # Subsequent 6 bars never reach mid (6008.0); track hand-derived short MFE/MAE ticks.
        horizons = [
            (6001.5, 6004.0, 5997.0, 5998.0),  # +1: MFE=20.0, MAE=8.0
            (5998.0, 6005.0, 5996.0, 5997.0),  # +2
            (5997.0, 6003.0, 5994.0, 5995.0),  # +3: MFE=32.0, MAE=12.0
            (5995.0, 6001.0, 5994.5, 5996.0),  # +4
            (5996.0, 6002.0, 5995.0, 5997.0),  # +5
            (5997.0, 6006.5, 5991.0, 5993.0),  # +6: MFE=44.0, MAE=18.0
        ]
        for offset, (ho, hh, hl, hc) in enumerate(horizons, start=1):
            bars_135m[trig_idx + offset] = _bar(
                bars_135m[trig_idx + offset].time, ho, hh, hl, hc, volume=240.0
            )

        now_ts = bars_135m[-1].time + 9000
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, tf),
                seq,
                root_symbol="MES",
                now_utc=now_ts,
            )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        scan_res = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_135m[trig_idx].time,
            end_ts=bars_135m[trig_idx].time + 1,
        )
        assert scan_res["events_detected"] == 1
        assert scan_res["events_inserted"] == 1

        page = await svc.query_events(contract_id=cid, live_mode=False, zone_kind="HIGH")
        assert page.total_count == 1
        ev = page.items[0]
        assert ev.zone_kind == "HIGH"
        assert ev.zone_id == compute_bt7h_zone_id(
            provider="topstepx",
            live_mode=False,
            contract_id=cid,
            calculation_version=BT7H_CALCULATION_VERSION,
            kind="HIGH",
            bar1_time_utc=b21_t,
            bar2_time_utc=b21_t,
        )
        assert ev.case_type == "CASE_1_SUPER_REVERSE"
        assert ev.observed_historical is True
        assert ev.observed_live is False
        assert ev.mfe_1bar_ticks == pytest.approx(20.0)
        assert ev.mae_1bar_ticks == pytest.approx(8.0)
        assert ev.horizon_1bar_complete is True
        assert ev.mfe_3bar_ticks == pytest.approx(32.0)
        assert ev.mae_3bar_ticks == pytest.approx(12.0)
        assert ev.horizon_3bar_complete is True
        assert ev.mfe_6bar_ticks == pytest.approx(44.0)
        assert ev.mae_6bar_ticks == pytest.approx(18.0)
        assert ev.horizon_6bar_complete is True

        with sqlite3.connect(tmp_path / "meta.db") as conn:
            assert conn.execute("SELECT COUNT(*) FROM bt7h_zone_alert_claims").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM alert_outbox").fetchone()[0] == 0
    finally:
        sqlite_store.close()


async def test_historical_scan_evaluates_three_plus_stacked_zones_and_serializes_bar1_start(
    tmp_path: Path,
) -> None:
    """Contract: Bt7hDatasetService historical scan evaluates all 3+ active stacked zones on
    a single 135m bar (uncapped) and serialize_bt7h_zone sets start_time_utc == bar1_time_utc.

    Defect caught: Historical scan using active_bt7h_zones_at (1 zone per direction) or capping
    at 2 zones, or serialize_bt7h_zone returning bar2_time_utc instead of bar1_time_utc.
    """
    cid = "CON.F.US.MES.Z26"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(tmp_path, sqlite_store=sqlite_store)
    try:
        t0 = _et_ts(2026, 11, 2, 18, 0)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=10, base_price=6000.0)
        # Keep bars 0..5 forming 3 stacked HIGH zones (mids 6290, 6240, 6190):
        bars_405m[0] = _bar(bars_405m[0].time, 6290.0, 6305.0, 6288.0, 6302.0)  # Green
        # Red -> HIGH #1 (mid 6290)
        bars_405m[1] = _bar(bars_405m[1].time, 6300.0, 6301.0, 6278.0, 6280.0)
        bars_405m[2] = _bar(bars_405m[2].time, 6240.0, 6255.0, 6238.0, 6252.0)  # Green
        # Red -> HIGH #2 (mid 6240)
        bars_405m[3] = _bar(bars_405m[3].time, 6250.0, 6251.0, 6228.0, 6230.0)
        bars_405m[4] = _bar(bars_405m[4].time, 6190.0, 6205.0, 6188.0, 6202.0)  # Green
        # Red -> HIGH #3 (mid 6190)
        bars_405m[5] = _bar(bars_405m[5].time, 6200.0, 6201.0, 6178.0, 6180.0)
        # Green anchor (mid_body 6172.0) -> 2-candle pending HIGH #4 (bar1 != bar2, mid 6176.0)
        bars_405m[6] = _bar(bars_405m[6].time, 6160.0, 6188.0, 6158.0, 6184.0)
        bars_405m[7] = _bar(bars_405m[7].time, 6184.0, 6185.0, 6173.0, 6175.0)
        bars_405m[8] = _bar(bars_405m[8].time, 6175.0, 6177.0, 6165.0, 6168.0)
        for idx in range(9, len(bars_405m)):
            bars_405m[idx] = _bar(bars_405m[idx].time, 6168.0, 6172.0, 6160.0, 6164.0)

        _, b8_end = bucket_bounds(bars_405m[8].time, "405m", root_symbol="MES")
        bars_135m = _closed_series(start_ts=t0, tf="135m", count=35, base_price=6164.0)
        bars_45m = _closed_series(start_ts=t0, tf="45m", count=105, base_price=6164.0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=315, base_price=6164.0)
        for idx in range(len(bars_135m)):
            bars_135m[idx] = _bar(bars_135m[idx].time, 6166.0, 6170.0, 6162.0, 6164.0)

        trig_idx = next(i for i, b in enumerate(bars_135m) if b.time >= b8_end + 8100)
        bars_135m[trig_idx - 1] = _bar(bars_135m[trig_idx - 1].time, 6164.0, 6168.0, 6162.0, 6166.0)
        bars_135m[trig_idx] = _bar(bars_135m[trig_idx].time, 6295.0, 6298.0, 6160.0, 6162.0)

        now_ts = bars_135m[-1].time + 9000
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, tf),
                seq,
                root_symbol="MES",
                now_utc=now_ts,
            )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        scan_res = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_135m[trig_idx].time,
            end_ts=bars_135m[trig_idx].time + 1,
        )
        assert scan_res["events_detected"] == 4
        assert scan_res["events_inserted"] == 4

        page = await svc.query_events(contract_id=cid, live_mode=False)
        assert page.total_count == 4

        zones_res = await svc.get_zones(contract_id=cid, live_mode=False, status_filter="ACTIVE")
        high_zones = [z for z in zones_res["zones"] if z["kind"] == "HIGH"]
        assert len(high_zones) == 4
        assert all(z["start_time_utc"] == z["bar1_time_utc"] for z in high_zones)
        multi_candle = [z for z in high_zones if z["bar1_time_utc"] != z["bar2_time_utc"]]
        assert len(multi_candle) == 1
        assert multi_candle[0]["start_time_utc"] == multi_candle[0]["bar1_time_utc"]
        assert multi_candle[0]["start_time_utc"] != multi_candle[0]["bar2_time_utc"]
    finally:
        sqlite_store.close()


def test_compute_forward_excursions_breakout_direction_polarity() -> None:
    """Contract: compute_forward_excursions computes MFE/MAE using explicit direction when
    provided (LOW BREAK -> SHORT, HIGH BREAK -> LONG) while preserving legacy default polarity
    when direction=None and rejecting invalid direction strings.

    Defect caught: Breakout CASE_5/CASE_6 events scored with REVERSE polarity instead of
    breakout polarity, or backwards-compatibility regression when direction=None.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    b0 = _bar(t0, 6000.0, 6002.0, 5998.0, 6000.0)
    # Subsequent bar 1: high 6004.0 (+16 ticks), low 5995.0 (-20 ticks) from ref=6000.0 (tick=0.25)
    b1_open = bucket_bounds(t0, "135m", root_symbol="MES")[1]
    b1 = _bar(b1_open, 6000.0, 6004.0, 5995.0, 5996.0)

    # Default (direction=None) on LOW -> LONG: mfe=16, mae=20
    low_default = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=b0,
        subsequent_bars_135m=[b1],
        tick_size=0.25,
        root_symbol="MES",
    )
    assert low_default.horizon_1bar_complete is True
    assert low_default.mfe_1bar_ticks == pytest.approx(16.0)
    assert low_default.mae_1bar_ticks == pytest.approx(20.0)

    # LOW BREAK (direction="SHORT"): mfe=(6000-5995)/0.25=20, mae=(6004-6000)/0.25=16
    low_short = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=b0,
        subsequent_bars_135m=[b1],
        tick_size=0.25,
        root_symbol="MES",
        direction="SHORT",
    )
    assert low_short.horizon_1bar_complete is True
    assert low_short.mfe_1bar_ticks == pytest.approx(20.0)
    assert low_short.mae_1bar_ticks == pytest.approx(16.0)

    # HIGH BREAK (direction="LONG"): mfe=(6004-6000)/0.25=16, mae=(6000-5995)/0.25=20
    high_long = compute_forward_excursions(
        zone_kind="HIGH",
        curr_135m=b0,
        subsequent_bars_135m=[b1],
        tick_size=0.25,
        root_symbol="MES",
        direction="LONG",
    )
    assert high_long.horizon_1bar_complete is True
    assert high_long.mfe_1bar_ticks == pytest.approx(16.0)
    assert high_long.mae_1bar_ticks == pytest.approx(20.0)

    with pytest.raises(ValueError, match="direction"):
        compute_forward_excursions(
            zone_kind="LOW",
            curr_135m=b0,
            subsequent_bars_135m=[b1],
            tick_size=0.25,
            root_symbol="MES",
            direction=cast(Any, "SIDEWAYS"),
        )


async def test_bt7h_historical_scan_case5_case6_and_breakout_mfe_mae(tmp_path: Path) -> None:
    """Contract: Bt7hDatasetService.scan_historical detects CASE_6_CLOSE_BREAK (#3) and
    CASE_5_POST_BREAK (#1), annotates quality_flags with break_invalidation_timing and
    signal_direction, scores +1/+3/+6 MFE/MAE using breakout polarity, and supports filtering
    both break case types via query_bt7h_signal_events.

    Defect caught: Historical scan skipping invalidated zones, computing REVERSE polarity
    MFE/MAE for break events, or omitting break quality flags.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    cid = "CON.F.US.MES.H25"
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    try:
        parquet_store = ParquetStore(tmp_path / "parquet", sqlite_store=sqlite_store)
        bars_405m = _closed_series(start_ts=t0, tf="405m", count=6, base_price=6000.0)
        # Bar 0 (Red): [6010 -> 6000], mid_body=6005
        # Bar 1 (Green): [5995 -> 6015] -> confirms BT_7H_LOW [5995, 6015], mid=6005
        # Bar 2 (neutral inside): stays above 6005
        # Bar 3 (Red invalidating): close 5999 < mid 6005 -> invalidates LOW at bar 3 close!
        # Bar 4..5: stay neutral
        bars_405m[0] = _bar(bars_405m[0].time, 6010.0, 6012.0, 5998.0, 6000.0)
        bars_405m[1] = _bar(bars_405m[1].time, 5995.0, 6016.0, 5994.0, 6015.0)
        bars_405m[2] = _bar(bars_405m[2].time, 6012.0, 6016.0, 6006.0, 6010.0)
        bars_405m[3] = _bar(bars_405m[3].time, 6010.0, 6011.0, 5997.0, 5999.0)
        bars_405m[4] = _bar(bars_405m[4].time, 5999.0, 6003.0, 5990.0, 5992.0)
        bars_405m[5] = _bar(bars_405m[5].time, 5992.0, 5995.0, 5985.0, 5988.0)

        _, b3_end = bucket_bounds(bars_405m[3].time, "405m", root_symbol="MES")
        bars_135m = _closed_series(start_ts=t0, tf="135m", count=24, base_price=6010.0)
        bars_45m = _closed_series(start_ts=t0, tf="45m", count=72, base_price=6010.0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=216, base_price=6010.0)

        # Set neutral non-triggering 135m candles before bar 3
        for idx in range(len(bars_135m)):
            bars_135m[idx] = _bar(bars_135m[idx].time, 6010.0, 6014.0, 6007.0, 6011.0)

        # Find #3 of bar 3 (close == b3_end) and #1 of bar 4 (open == b3_end)
        idx_c6 = next(
            i
            for i, b in enumerate(bars_135m)
            if bucket_bounds(b.time, "135m", root_symbol="MES")[1] == b3_end
        )
        idx_c5 = idx_c6 + 1
        assert bars_135m[idx_c5].time == bars_405m[4].time

        # prev before #3 closes below mid (6005): 5999 < 6005
        bars_135m[idx_c6 - 1] = _bar(bars_135m[idx_c6 - 1].time, 6010.0, 6011.0, 5997.0, 5999.0)
        # #3 (CLOSE_BREAK): open 5998 <= 6005, close 6002 > open and < 6005, high 6003 >= bot 5995
        bars_135m[idx_c6] = _bar(bars_135m[idx_c6].time, 5998.0, 6003.0, 5997.0, 6002.0)
        # #1 (POST_BREAK): open 6001 <= 6005, close 6005 > open and <= 6005, high 6005 >= bot 5995
        bars_135m[idx_c5] = _bar(bars_135m[idx_c5].time, 6001.0, 6005.0, 6000.0, 6005.0)
        # Forward bars after #1 for MFE/MAE check across +1, +3, +6 (tick=0.25):
        # idx_c5+1 (135m #2 of bar4): high 6006.0, low 5997.0
        # idx_c5+2 (135m #3 of bar4): high 6001.0, low 5991.0
        # idx_c5+3 (135m #1 of bar5): high 5994.0, low 5989.0
        # idx_c5+4 (135m #2 of bar5): high 6008.0, low 5987.0
        # idx_c5+5.. (135m #3 of bar5+): high 5996.0, low 5990.0
        bars_135m[idx_c5 + 1] = _bar(bars_135m[idx_c5 + 1].time, 6004.0, 6006.0, 5997.0, 5998.0)
        bars_135m[idx_c5 + 2] = _bar(bars_135m[idx_c5 + 2].time, 5998.0, 6001.0, 5991.0, 5992.0)
        bars_135m[idx_c5 + 3] = _bar(bars_135m[idx_c5 + 3].time, 5992.0, 5994.0, 5989.0, 5990.0)
        bars_135m[idx_c5 + 4] = _bar(bars_135m[idx_c5 + 4].time, 5990.0, 6008.0, 5987.0, 5995.0)
        for k in range(idx_c5 + 5, len(bars_135m)):
            bars_135m[k] = _bar(bars_135m[k].time, 5995.0, 5996.0, 5990.0, 5991.0)

        now_ts = bars_135m[-1].time + 9000
        for tf, seq in (
            ("15m", bars_15m),
            ("45m", bars_45m),
            ("135m", bars_135m),
            ("405m", bars_405m),
        ):
            await parquet_store.upsert_bars(
                StorageDatasetKey("topstepx", False, cid, tf),
                seq,
                root_symbol="MES",
                now_utc=now_ts,
            )

        svc = Bt7hDatasetService(
            Settings(app_password_hash=TEST_PASSWORD_HASH, data_dir=tmp_path),
            parquet_store=parquet_store,
            sqlite_store=sqlite_store,
            clock=lambda: now_ts,
        )
        scan_res = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_135m[idx_c6].time,
            end_ts=bars_135m[idx_c5].time + 1,
        )
        assert scan_res["events_detected"] == 2
        assert scan_res["events_inserted"] == 2

        c6_page = await svc.query_events(
            contract_id=cid, live_mode=False, case_type="CASE_6A_CLOSE_BREAK_INSIDE"
        )
        c5_page = await svc.query_events(
            contract_id=cid, live_mode=False, case_type="CASE_5_POST_BREAK"
        )
        assert c6_page.total_count == 1
        assert c5_page.total_count == 1

        c6 = c6_page.items[0]
        c5 = c5_page.items[0]
        assert c6.zone_kind == "LOW"
        assert c6.bar_135m_time_utc == bars_135m[idx_c6].time
        assert json.loads(c6.quality_flags_json)["break_invalidation_timing"] == "same_405m_close"
        assert json.loads(c6.quality_flags_json)["signal_direction"] == "LONG"
        # Smart-6 CASE_6A inside LOW -> LONG fade at idx_c6 (ref=6002.0):
        #   +1 [idx_c5]: max_high=6005 -> MFE=(6005-6002)/0.25=12.0, min_low=6000 -> MAE=8.0
        #   +3 [idx_c5..+2]: max_high=6006 -> MFE=16.0, min_low=5991 -> MAE=44.0
        #   +6 [idx_c5..+5]: max_high=6008 -> MFE=24.0, min_low=5987 -> MAE=60.0
        assert c6.horizon_1bar_complete is True
        assert c6.mfe_1bar_ticks == pytest.approx(12.0)
        assert c6.mae_1bar_ticks == pytest.approx(8.0)
        assert c6.horizon_3bar_complete is True
        assert c6.mfe_3bar_ticks == pytest.approx(16.0)
        assert c6.mae_3bar_ticks == pytest.approx(44.0)
        assert c6.horizon_6bar_complete is True
        assert c6.mfe_6bar_ticks == pytest.approx(24.0)
        assert c6.mae_6bar_ticks == pytest.approx(60.0)

        assert c5.zone_kind == "LOW"
        assert c5.bar_135m_time_utc == bars_135m[idx_c5].time
        assert json.loads(c5.quality_flags_json)["break_invalidation_timing"] == "prev_405m_close"
        assert json.loads(c5.quality_flags_json)["signal_direction"] == "SHORT"
        # For CASE_5 at idx_c5 (ref=6005.0, SHORT):
        #   +1 [idx_c5+1]: min_low=5997 -> MFE=32.0, max_high=6006 -> MAE=4.0
        #   +3 [idx_c5+1..+3]: min_low=5989 -> MFE=64.0, max_high=6006 -> MAE=4.0
        #   +6 [idx_c5+1..+6]: min_low=5987 -> MFE=72.0, max_high=6008 -> MAE=12.0
        assert c5.horizon_1bar_complete is True
        assert c5.mfe_1bar_ticks == pytest.approx(32.0)
        assert c5.mae_1bar_ticks == pytest.approx(4.0)
        assert c5.horizon_3bar_complete is True
        assert c5.mfe_3bar_ticks == pytest.approx(64.0)
        assert c5.mae_3bar_ticks == pytest.approx(4.0)
        assert c5.horizon_6bar_complete is True
        assert c5.mfe_6bar_ticks == pytest.approx(72.0)
        assert c5.mae_6bar_ticks == pytest.approx(12.0)
    finally:
        sqlite_store.close()


async def test_historical_scan_missing_405m_gap_emits_zero_break_signals_matching_live(
    tmp_path: Path,
) -> None:
    """Contract: When a 405m candle is missing so compute_bt7h_zones_with_gaps._expire_active_at
    expires unverified active zones with invalidated_at_close_utc=gap_close_utc and
    closed_by_bar_time_utc=None while 135m pullback candles are intact, scan_historical must
    produce 0 CASE_5_POST_BREAK and 0 CASE_6_CLOSE_BREAK events, matching live AlertService.

    Defect caught: eligible_bt7h_break_zones_for_ltf_bar accepting gap-expired zones
    (closed_by_bar_time_utc=None) and emitting false CASE_5_POST_BREAK / CASE_6_CLOSE_BREAK
    signals in historical scan while AlertService clears state=None in live mode.
    """
    t0 = _et_ts(2025, 1, 13, 18, 0)
    cid = "CON.F.US.MES.H25"
    live_db = SqliteStore(tmp_path / "live.db")
    hist_db = SqliteStore(tmp_path / "hist.db")
    live_db.initialize()
    hist_db.initialize()
    up_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
    )
    tg_http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})
        )
    )
    try:
        parquet_live = ParquetStore(tmp_path / "pq_live", sqlite_store=live_db)
        parquet_hist = ParquetStore(tmp_path / "pq_hist", sqlite_store=hist_db)

        bars_405m = _closed_series(start_ts=t0, tf="405m", count=6, base_price=6010.0)
        # Bar 0 (Red): [6010 -> 6000], mid_body = 6005
        # Bar 1 (Green): [5995 -> 6015] -> confirms BT_7H_LOW [5995, 6015], mid = 6005
        # Bar 2 (Green): stays above 6005
        # Bar 3: MISSING 405m candle! (14:15->17:00 ET, closes at gap_close_utc = 17:00 ET)
        # Bar 4..5: present after the gap
        bars_405m[0] = _bar(bars_405m[0].time, 6010.0, 6012.0, 5998.0, 6000.0)
        bars_405m[1] = _bar(bars_405m[1].time, 5995.0, 6016.0, 5994.0, 6015.0)
        bars_405m[2] = _bar(bars_405m[2].time, 6008.0, 6020.0, 6006.0, 6018.0)
        gap_bar = bars_405m[3]
        _, gap_close_utc = bucket_bounds(gap_bar.time, "405m", root_symbol="MES")
        bars_405m[4] = _bar(bars_405m[4].time, 5999.0, 6003.0, 5990.0, 5992.0)
        bars_405m[5] = _bar(bars_405m[5].time, 5992.0, 5995.0, 5985.0, 5988.0)
        # Omit gap_bar from 405m storage so it is genuinely missing (not resampled either).
        bars_405m_with_gap = [b for b in bars_405m if b.time != gap_bar.time]

        bars_135m = _closed_series(start_ts=t0, tf="135m", count=24, base_price=6010.0)
        bars_45m = _closed_series(start_ts=t0, tf="45m", count=72, base_price=6010.0)
        bars_15m = _closed_series(start_ts=t0, tf="15m", count=216, base_price=6010.0)

        # Keep all 135m bars neutral above mid until just before the missing 405m bar close.
        for idx in range(len(bars_135m)):
            bars_135m[idx] = _bar(bars_135m[idx].time, 6010.0, 6014.0, 6007.0, 6011.0)

        idx_c6 = next(
            i
            for i, b in enumerate(bars_135m)
            if bucket_bounds(b.time, "135m", root_symbol="MES")[1] == gap_close_utc
        )
        idx_c5 = idx_c6 + 1
        assert bars_135m[idx_c5].time == bars_405m[4].time

        # Remove 15m/45m bars inside the first 135m sub-candle of gap_bar (NOT idx_c6/idx_c5)
        # so 405m cannot be resampled from 15m while idx_c6 & idx_c5 135m bars remain intact.
        _, first_sub135_end = bucket_bounds(gap_bar.time, "135m", root_symbol="MES")
        bars_15m_with_gap = [
            b for b in bars_15m if not (gap_bar.time <= b.time < first_sub135_end)
        ]
        bars_45m_with_gap = [
            b for b in bars_45m if not (gap_bar.time <= b.time < first_sub135_end)
        ]

        # Intact 135m pullback candles that would falsely trigger CASE_6_CLOSE_BREAK (idx_c6)
        # and CASE_5_POST_BREAK (idx_c5) if the gap-expired LOW zone were accepted as broken.
        bars_135m[idx_c6 - 1] = _bar(bars_135m[idx_c6 - 1].time, 6010.0, 6011.0, 5997.0, 5999.0)
        bars_135m[idx_c6] = _bar(bars_135m[idx_c6].time, 5998.0, 6003.0, 5997.0, 6002.0)
        bars_135m[idx_c5] = _bar(bars_135m[idx_c5].time, 6001.0, 6005.0, 6000.0, 6005.0)

        now_ts = bars_135m[-1].time + 9000
        for pq in (parquet_live, parquet_hist):
            for tf, seq in (
                ("15m", bars_15m_with_gap),
                ("45m", bars_45m_with_gap),
                ("135m", bars_135m),
                ("405m", bars_405m_with_gap),
            ):
                await pq.upsert_bars(
                    StorageDatasetKey("topstepx", False, cid, tf),
                    seq,
                    root_symbol="MES",
                    now_utc=now_ts,
                )

        # Verify historical compute_bt7h_zones_with_gaps actually emits the gap-expired zone
        # with invalidated_at_close_utc=gap_close_utc and closed_by_bar_time_utc=None.
        zones_with_gap, gap_found = dataset_mod.compute_bt7h_zones_with_gaps(
            bars_405m_with_gap,
            live_mode=False,
            contract_id=cid,
            root_symbol="MES",
        )
        assert gap_found is True
        gap_expired = [
            z
            for z in zones_with_gap
            if z.invalidated_at_close_utc == gap_close_utc and z.closed_by_bar_time_utc is None
        ]
        assert len(gap_expired) == 1

        settings = Settings(
            app_password_hash=TEST_PASSWORD_HASH,
            data_dir=tmp_path,
            telegram_bot_token="bot-token-redacted",
            telegram_chat_id="12345",
            alert_ttl_seconds=3600,
        )
        alert_svc = AlertService(
            settings,
            AlertEngine(scanner_enabled=True),
            live_db,
            TelegramClient(settings, tg_http),
            TopstepAuthService(settings, up_http),
            parquet_store=parquet_live,
            clock=lambda: bars_135m[idx_c5].time + 8_100,
        )
        for bar in (bars_135m[idx_c6], bars_135m[idx_c5]):
            await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, False, "135m", bar, root_symbol="MES"),
                tag=None,
            )
        live_events = await live_db.list_bt7h_signal_events(contract_id=cid)
        assert live_events == []

        svc = Bt7hDatasetService(
            settings,
            parquet_store=parquet_hist,
            sqlite_store=hist_db,
            clock=lambda: now_ts,
        )
        scan_res = await svc.scan_historical(
            contract_id=cid,
            live_mode=False,
            start_ts=bars_135m[idx_c6].time,
            end_ts=bars_135m[idx_c5].time + 1,
        )
        assert scan_res["events_detected"] == 0
        c5_page = await svc.query_events(
            contract_id=cid, live_mode=False, case_type="CASE_5_POST_BREAK"
        )
        c6_page = await svc.query_events(
            contract_id=cid, live_mode=False, case_type="CASE_6_CLOSE_BREAK"
        )
        assert c5_page.total_count == 0
        assert c6_page.total_count == 0
    finally:
        await tg_http.aclose()
        await up_http.aclose()
        live_db.close()
        hist_db.close()
