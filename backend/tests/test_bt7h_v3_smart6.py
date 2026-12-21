"""Comprehensive acceptance tests for bt7h_v3 Unified 6-Case 1-Claim & Smart-6 (Mode A)."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, cast
from unittest.mock import patch

import httpx
import pytest

from app.config import Settings
from app.engine.alert_engine import AlertEngine
from app.engine.bar_aggregator import AggregatedBarEvent
from app.engine.bt7h import BT7H_CALCULATION_VERSION, BT7HZone, compute_bt7h_zones
from app.engine.bt7h_signals import (
    BT7H_SESSION_BUCKET_VERSION,
    BT7HBreakTiming,
    BT7HCaseType,
    BT7HMtfSnapshot,
    BT7HTfSnapshot,
    bt7h_claim_group_for_case,
    bt7h_direction_for_case,
    classify_bt7h_135m_break_case,
    classify_bt7h_135m_case,
    compute_bt7h_event_id,
    format_bt7h_telegram_message,
)
from app.engine.instruments import StorageDatasetKey
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import NY_TZ, bucket_bounds, first_bucket_open_at_or_after
from app.notify.telegram import TelegramClient
from app.services.alert_service import AlertService
from app.services.bt7h_dataset_service import (
    _evaluate_historical_scan_sync,
    compute_forward_excursions,
)
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import Bt7hHistoricalEventInput, SqliteStore
from app.topstep.auth import TopstepAuthService

_TEST_PASSWORD_HASH = "scrypt$16384$8$1$dGVzdHNhbHQ=$dGVzdGhhc2g="


def _et_ts(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).astimezone(UTC).timestamp())


def _sample_zone(
    kind: Literal["HIGH", "LOW"],
    *,
    zone_id: str = "bt7h-v3-test-zone",
    bot: float = 5990.0,
    mid: float = 6000.0,
    top: float = 6010.0,
    calculation_version: str = BT7H_CALCULATION_VERSION,
    contract_id: str = "CON.F.US.MES.Z26",
    activated_at_close_utc: int | None = None,
) -> BT7HZone:
    t1 = _et_ts(2026, 11, 9, 18, 0)
    t2 = _et_ts(2026, 11, 10, 0, 45)
    act = (
        activated_at_close_utc
        if activated_at_close_utc is not None
        else _et_ts(2026, 11, 10, 7, 30)
    )
    return BT7HZone(
        zone_id=zone_id,
        kind=kind,
        provider="topstepx",
        live_mode=True,
        contract_id=contract_id,
        calculation_version=calculation_version,
        bar1_time_utc=t1,
        bar2_time_utc=t2,
        activated_at_close_utc=act,
        invalidated_at_close_utc=None,
        closed_by_bar_time_utc=None,
        bot=bot,
        mid=mid,
        top=top,
        status="ACTIVE",
    )


def _sample_snapshot(
    *,
    tm_405_dir: Literal["BULL", "BEAR"] | None = "BEAR",
    cci_405: float | None = -64.0,
    tm_age: int | None = 4,
    age_certainty: Literal["exact", "lower_bound", "unavailable"] = "exact",
    extra_flags: dict[str, object] | None = None,
) -> BT7HMtfSnapshot:
    flags = dict(extra_flags) if extra_flags else {}
    tf_map = {
        tf: BT7HTfSnapshot(
            timeframe=tf,
            tm_value=6005.0,
            tm_dir=tm_405_dir if tf == "405m" else "BULL",
            tm_dist_ticks=-20.0,
            tm_bars_since_flip=3,
            cci_20=cci_405 if tf == "405m" else 50.0,
            atr_5=4.0,
            volume=100.0,
            vol_sma20=80.0,
            vol_ratio=1.25,
            bar_dir="BULL",
            source_bar_close_utc=_et_ts(2026, 11, 10, 14, 15),
            tm_age=tm_age if tf == "405m" else None,
            age_certainty=age_certainty if tf == "405m" else "unavailable",
            gate_cci=cci_405 if tf == "405m" else None,
            gate_tm_dir=(
                ("bear" if tm_405_dir == "BEAR" else "bull")
                if (tf == "405m" and tm_405_dir)
                else None
            ),
        )
        for tf in ("15m", "45m", "135m", "405m")
    }
    return BT7HMtfSnapshot(
        by_timeframe=tf_map,
        zone_width_ticks=80.0,
        sweep_depth_ticks=4.0,
        wick_ratio=0.4,
        body_ratio=0.5,
        ny_session_bucket="NY_RTH",
        session_bucket_version=BT7H_SESSION_BUCKET_VERSION,
        quality_flags=flags,
        quality_flags_json=json.dumps(flags, sort_keys=True, separators=(",", ":")),
    )


def _create_v2_schema_db(db_path: Path) -> None:
    """Create a pre-v3 bt7h_v2 SQLite DB with REVERSE/BREAK claims and CASE_6_CLOSE_BREAK."""
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE bt7h_zone_alert_claims (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                claim_group TEXT NOT NULL DEFAULT 'REVERSE' CHECK (
                    claim_group IN ('REVERSE', 'BREAK')
                ),
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                first_event_id TEXT NOT NULL,
                first_bar_135m_time_utc INTEGER NOT NULL,
                outbox_id INTEGER,
                claimed_at_utc INTEGER NOT NULL,
                UNIQUE (provider, live_mode, contract_id, calculation_version, zone_id, claim_group)
            );
            CREATE TABLE bt7h_signal_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                provider TEXT NOT NULL,
                live_mode INTEGER NOT NULL,
                symbol TEXT NOT NULL,
                contract_id TEXT NOT NULL,
                calculation_version TEXT NOT NULL,
                zone_id TEXT NOT NULL,
                zone_kind TEXT NOT NULL CHECK (zone_kind IN ('HIGH', 'LOW')),
                zone_start_time_utc INTEGER NOT NULL,
                zone_activated_at_close_utc INTEGER NOT NULL,
                zone_bot REAL NOT NULL,
                zone_mid REAL NOT NULL,
                zone_top REAL NOT NULL,
                zone_width_ticks REAL NOT NULL,
                bar_135m_time_utc INTEGER NOT NULL,
                bar_135m_close_utc INTEGER NOT NULL,
                session_bucket_version TEXT NOT NULL,
                ny_session_bucket TEXT NOT NULL CHECK (
                    ny_session_bucket IN ('ASIA', 'LONDON', 'NY_RTH', 'NY_PM')
                ),
                case_type TEXT NOT NULL CHECK (
                    case_type IN (
                        'CASE_1_SUPER_REVERSE',
                        'CASE_2_STRONG_REVERSE',
                        'CASE_3_MEDIUM_REVERSE',
                        'CASE_4_WEAK_REVERSE',
                        'CASE_5_POST_BREAK',
                        'CASE_6_CLOSE_BREAK'
                    )
                ),
                is_first_in_zone INTEGER NOT NULL,
                observed_live INTEGER NOT NULL DEFAULT 0,
                observed_historical INTEGER NOT NULL DEFAULT 0,
                outbox_id INTEGER,
                quality_flags_json TEXT NOT NULL DEFAULT '{}',
                bar_open REAL NOT NULL,
                bar_high REAL NOT NULL,
                bar_low REAL NOT NULL,
                bar_close REAL NOT NULL,
                bar_volume REAL NOT NULL,
                sweep_depth_ticks REAL NOT NULL,
                wick_ratio REAL NOT NULL,
                body_ratio REAL NOT NULL,
                tm_15m_value REAL, tm_15m_dir TEXT, tm_15m_dist_ticks REAL,
                tm_15m_bars_since_flip INTEGER, cci_15m REAL, atr_15m REAL,
                vol_15m REAL, vol_sma20_15m REAL, vol_ratio_15m REAL,
                bar_15m_dir TEXT, source_15m_bar_close_utc INTEGER,
                tm_45m_value REAL, tm_45m_dir TEXT, tm_45m_dist_ticks REAL,
                tm_45m_bars_since_flip INTEGER, cci_45m REAL, atr_45m REAL,
                vol_45m REAL, vol_sma20_45m REAL, vol_ratio_45m REAL,
                bar_45m_dir TEXT, source_45m_bar_close_utc INTEGER,
                tm_135m_value REAL, tm_135m_dir TEXT, tm_135m_dist_ticks REAL,
                tm_135m_bars_since_flip INTEGER, cci_135m REAL, atr_135m REAL,
                vol_135m REAL, vol_sma20_135m REAL, vol_ratio_135m REAL,
                bar_135m_dir TEXT, source_135m_bar_close_utc INTEGER,
                tm_405m_value REAL, tm_405m_dir TEXT, tm_405m_dist_ticks REAL,
                tm_405m_bars_since_flip INTEGER, cci_405m REAL, atr_405m REAL,
                vol_405m REAL, vol_sma20_405m REAL, vol_ratio_405m REAL,
                bar_405m_dir TEXT, source_405m_bar_close_utc INTEGER,
                mfe_1bar_ticks REAL, mae_1bar_ticks REAL, horizon_1bar_complete INTEGER,
                mfe_3bar_ticks REAL, mae_3bar_ticks REAL, horizon_3bar_complete INTEGER,
                mfe_6bar_ticks REAL, mae_6bar_ticks REAL, horizon_6bar_complete INTEGER,
                created_at_utc INTEGER NOT NULL,
                updated_at_utc INTEGER NOT NULL,
                UNIQUE (
                    provider, live_mode, contract_id, calculation_version,
                    zone_id, bar_135m_time_utc
                )
            );
            """
        )
        t_bar = _et_ts(2026, 11, 10, 12, 0)
        t_act = _et_ts(2026, 11, 10, 7, 30)
        conn.execute(
            """
            INSERT INTO bt7h_zone_alert_claims (
                provider, live_mode, contract_id, calculation_version, zone_id,
                claim_group, zone_kind, first_event_id, first_bar_135m_time_utc,
                outbox_id, claimed_at_utc
            ) VALUES
                ('topstepx', 1, 'CON.F.US.MES.Z26', 'bt7h_v2', 'z-v2-1',
                 'REVERSE', 'LOW', 'bt7h-evt-v2-rev', ?, NULL, ?),
                ('topstepx', 1, 'CON.F.US.MES.Z26', 'bt7h_v2', 'z-v2-1',
                 'BREAK', 'LOW', 'bt7h-evt-v2-brk', ?, NULL, ?)
            """,
            (t_bar, t_bar + 1, t_bar + 8100, t_bar + 8101),
        )
        conn.execute(
            """
            INSERT INTO bt7h_signal_events (
                event_id, provider, live_mode, symbol, contract_id, calculation_version,
                zone_id, zone_kind, zone_start_time_utc, zone_activated_at_close_utc,
                zone_bot, zone_mid, zone_top, zone_width_ticks,
                bar_135m_time_utc, bar_135m_close_utc,
                session_bucket_version, ny_session_bucket, case_type,
                is_first_in_zone, observed_live, observed_historical,
                outbox_id, quality_flags_json,
                bar_open, bar_high, bar_low, bar_close, bar_volume,
                sweep_depth_ticks, wick_ratio, body_ratio,
                created_at_utc, updated_at_utc
            ) VALUES (
                'bt7h-evt-v2-brk', 'topstepx', 1, 'MES', 'CON.F.US.MES.Z26', 'bt7h_v2',
                'z-v2-1', 'LOW', ?, ?,
                5990.0, 6000.0, 6010.0, 80.0,
                ?, ?,
                'ny_research_v1', 'NY_RTH', 'CASE_6_CLOSE_BREAK',
                1, 1, 0,
                NULL, '{}',
                5995.0, 5998.0, 5991.0, 5997.0, 100.0,
                9.0, 0.2, 0.3,
                ?, ?
            )
            """,
            (t_act - 24300, t_act, t_bar + 8100, t_bar + 16200, t_bar + 16201, t_bar + 16201),
        )
        conn.commit()
    finally:
        conn.close()


async def test_sqlite_migration_idempotent_preserves_v2_rows(tmp_path: Path) -> None:
    """Idempotent v2->v3 migration expands CHECK constraints and preserves v2 rows verbatim."""
    db_path = tmp_path / "meta.db"
    _create_v2_schema_db(db_path)

    store_1 = SqliteStore(db_path)
    store_1.initialize()
    store_1.close()

    # Reopen a fresh SqliteStore instance so _inspect_bt7h_schema_locked executes again.
    store = SqliteStore(db_path)
    store.initialize()
    try:
        with sqlite3.connect(db_path) as conn:
            claims_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='bt7h_zone_alert_claims'"
            ).fetchone()[0]
            events_sql = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='bt7h_signal_events'"
            ).fetchone()[0]
        assert "'UNIFIED'" in claims_sql
        assert "'CASE_6A_CLOSE_BREAK_INSIDE'" in events_sql
        assert "'CASE_6B_CLOSE_BREAK_OUTSIDE'" in events_sql

        rev_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-v2-1",
            claim_group="REVERSE",
        )
        brk_claim = await store.get_bt7h_zone_claim(
            provider="topstepx",
            live_mode=True,
            contract_id="CON.F.US.MES.Z26",
            calculation_version="bt7h_v2",
            zone_id="z-v2-1",
            claim_group="BREAK",
        )
        assert rev_claim is not None and rev_claim.claim_group == "REVERSE"
        assert brk_claim is not None and brk_claim.claim_group == "BREAK"

        v2_event = await store.get_bt7h_signal_event("bt7h-evt-v2-brk")
        assert v2_event is not None
        assert v2_event.calculation_version == "bt7h_v2"
        assert v2_event.case_type == "CASE_6_CLOSE_BREAK"

        assert BT7H_CALCULATION_VERSION == "bt7h_v3"
        zone = _sample_zone("LOW", zone_id="z-v3-new")
        t_bar = _et_ts(2026, 11, 10, 12, 0)
        _, t_close = bucket_bounds(t_bar, "135m", root_symbol="MES")
        bar = OHLCVBar(t_bar, 5995.0, 5996.0, 5985.0, 5988.0, 120.0, is_closed=True)
        ev_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone.zone_id,
            bar_135m_time_utc=t_bar,
        )
        res = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=ev_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar,
            bar_135m_close_utc=t_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="v3 6A test",
            created_at_utc=t_close + 1,
            expires_at_utc=t_close + 3600,
        )
        assert res.claim.claim_group == "UNIFIED"
        assert res.event.case_type == "CASE_6A_CLOSE_BREAK_INSIDE"

        # Legacy CASE_6_CLOSE_BREAK is strictly rejected for bt7h_v3 writes.
        bad_zone = _sample_zone("LOW", zone_id="z-v3-reject-legacy")
        bad_ev_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=bad_zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=bad_zone.zone_id,
            bar_135m_time_utc=t_bar,
        )
        with pytest.raises(ValueError, match="legacy bt7h_v2 only"):
            await store.record_bt7h_live_event_and_claim_outbox(
                event_id=bad_ev_id,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=bad_zone.contract_id,
                zone=bad_zone,
                case_type="CASE_6_CLOSE_BREAK",
                curr_135m=bar,
                bar_135m_close_utc=t_close,
                snapshot=_sample_snapshot(),
                strategy_id="bt7h_135m_revert",
                strategy_version="bt7h_v3",
                direction="SHORT",
                payload_text="must fail",
                created_at_utc=t_close + 1,
                expires_at_utc=t_close + 3600,
            )
    finally:
        store.close()


async def test_unified_single_claim_blocks_second_touch_across_reverse_and_break(
    tmp_path: Path,
) -> None:
    """Unified 1-claim blocks 2nd touch and handles PENDING live reclassifications cleanly."""
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        t1 = _et_ts(2026, 11, 10, 9, 0)
        _, t1_close = bucket_bounds(t1, "135m", root_symbol="MES")
        t2 = t1_close
        _, t2_close = bucket_bounds(t2, "135m", root_symbol="MES")

        # Zone A: CASE_1 first, CASE_5 second.
        zone_a = _sample_zone("LOW", zone_id="z-unified-a", activated_at_close_utc=t1)
        bar1 = OHLCVBar(t1, 6002.0, 6005.0, 5999.0, 6004.0, 100.0, is_closed=True)
        bar2 = OHLCVBar(t2, 5995.0, 5996.0, 5985.0, 5986.0, 150.0, is_closed=True)
        evt_a1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone_a.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone_a.zone_id,
            bar_135m_time_utc=t1,
        )
        evt_a2 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone_a.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone_a.zone_id,
            bar_135m_time_utc=t2,
        )

        res_a1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_a1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_a.contract_id,
            zone=zone_a,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=bar1,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="first reverse",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        res_a2 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_a2,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_a.contract_id,
            zone=zone_a,
            case_type="CASE_5_POST_BREAK",
            curr_135m=bar2,
            bar_135m_close_utc=t2_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="second break",
            created_at_utc=t2_close + 1,
            expires_at_utc=t2_close + 3600,
        )
        assert res_a1.claimed_first_in_zone is True
        assert res_a1.claim.claim_group == "UNIFIED"
        assert res_a1.event.is_first_in_zone is True
        assert res_a1.outbox_result is not None

        assert res_a2.claimed_first_in_zone is False
        assert res_a2.claim.claim_group == "UNIFIED"
        assert res_a2.event.is_first_in_zone is False
        assert res_a2.outbox_result is None

        # Zone B (PASS2-001): 6A (LONG, PENDING) -> live 6B (SHORT) expires old outbox &
        # enqueues fresh SHORT outbox while updating claim.outbox_id.
        zone_b = _sample_zone("LOW", zone_id="z-unified-b", activated_at_close_utc=t1)
        bar1_6b = OHLCVBar(t1, 5985.0, 5989.0, 5980.0, 5982.0, 180.0, is_closed=True)
        evt_b1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone_b.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone_b.zone_id,
            bar_135m_time_utc=t1,
        )
        first_6a = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_b1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_b.contract_id,
            zone=zone_b,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar1,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A LONG pending",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        assert first_6a.outbox_result is not None
        old_outbox_id = first_6a.outbox_result.record.id

        flipped_6b = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_b1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_b.contract_id,
            zone=zone_b,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar1_6b,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="6B SHORT superseding",
            created_at_utc=t1_close + 5,
            expires_at_utc=t1_close + 3600,
        )
        assert flipped_6b.event.case_type == "CASE_6B_CLOSE_BREAK_OUTSIDE"
        assert flipped_6b.outbox_result is not None
        assert flipped_6b.outbox_result.inserted is True
        new_outbox_id = flipped_6b.outbox_result.record.id
        assert new_outbox_id != old_outbox_id
        assert flipped_6b.outbox_result.record.direction == "SHORT"
        assert flipped_6b.claim.outbox_id == new_outbox_id
        assert flipped_6b.event.outbox_id == new_outbox_id

        old_outbox = await store.get_outbox_alert(old_outbox_id)
        assert old_outbox is not None and old_outbox.status == "EXPIRED"

        # Zone C (P1-01): same-direction CASE_5 -> CASE_6B live upsert updates OHLCV
        # and clears stale MFE/MAE.
        zone_c = _sample_zone("LOW", zone_id="z-unified-c", activated_at_close_utc=t1)
        bar_c_old = OHLCVBar(t1, 5995.0, 5998.0, 5991.0, 5994.0, 100.0, is_closed=True)
        bar_c_new = OHLCVBar(t1, 5984.0, 5988.0, 5979.0, 5981.0, 210.0, is_closed=True)
        evt_c1 = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone_c.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone_c.zone_id,
            bar_135m_time_utc=t1,
        )
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_c1,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone_c.contract_id,
                    calculation_version="bt7h_v3",
                    zone=zone_c,
                    case_type="CASE_5_POST_BREAK",
                    curr_135m=bar_c_old,
                    bar_135m_close_utc=t1_close,
                    snapshot=_sample_snapshot(
                        extra_flags={
                            "break_invalidation_timing": "prev_405m_close",
                            "signal_direction": "SHORT",
                        }
                    ),
                    updated_at_utc=t1_close + 10,
                    mfe_1bar_ticks=14.0,
                    mae_1bar_ticks=3.0,
                    horizon_1bar_complete=True,
                )
            ]
        )
        reclass_c = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_c1,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_c.contract_id,
            zone=zone_c,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar_c_new,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="same-dir reclass C5->6B",
            created_at_utc=t1_close + 20,
            expires_at_utc=t1_close + 3600,
        )
        assert reclass_c.event.case_type == "CASE_6B_CLOSE_BREAK_OUTSIDE"
        assert reclass_c.event.bar_close == pytest.approx(5981.0)
        assert reclass_c.event.bar_volume == pytest.approx(210.0)
        assert reclass_c.event.mfe_1bar_ticks is None
        assert reclass_c.event.mae_1bar_ticks is None
        assert reclass_c.event.observed_historical is False

        # Historical re-enrichment flipping 6B -> CASE_1 clears break-only flags and keeps claim.
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_b1,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone_b.contract_id,
                    calculation_version="bt7h_v3",
                    zone=zone_b,
                    case_type="CASE_1_SUPER_REVERSE",
                    curr_135m=bar1,
                    bar_135m_close_utc=t1_close,
                    snapshot=_sample_snapshot(),
                    updated_at_utc=t1_close + 30,
                )
            ]
        )
        evt_after = await store.get_bt7h_signal_event(evt_b1)
        assert evt_after is not None
        assert evt_after.case_type == "CASE_1_SUPER_REVERSE"
        parsed_flags = json.loads(evt_after.quality_flags_json)
        assert "break_invalidation_timing" not in parsed_flags
        assert "signal_direction" not in parsed_flags
        assert evt_after.is_first_in_zone is True
        assert evt_after.outbox_id == new_outbox_id
    finally:
        store.close()


def test_case_6a_inside_vs_6b_outside_mode_a_boundary() -> None:
    """Mode A splits CLOSE_BREAK into 6A (FADE) vs 6B (CONT) strictly on zone boundary."""
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)

    low_zone = _sample_zone("LOW", bot=5990.0, mid=6000.0, top=6010.0)
    prev_low = OHLCVBar(t_prev, 5998.0, 5999.0, 5994.0, 5995.0, 100.0, is_closed=True)
    curr_low_6a = OHLCVBar(t_curr, 5989.0, 5990.0, 5980.0, 5982.0, 100.0, is_closed=True)
    curr_low_6b = OHLCVBar(t_curr, 5950.0, 5989.75, 5945.0, 5975.0, 100.0, is_closed=True)
    curr_low_at_mid = OHLCVBar(t_curr, 5995.0, 6001.0, 5992.0, 6000.0, 100.0, is_closed=True)

    assert (
        classify_bt7h_135m_break_case(low_zone, prev_low, curr_low_6a, break_timing="CLOSE_BREAK")
        == "CASE_6A_CLOSE_BREAK_INSIDE"
    )
    assert bt7h_direction_for_case("LOW", "CASE_6A_CLOSE_BREAK_INSIDE") == "LONG"
    assert (
        classify_bt7h_135m_break_case(low_zone, prev_low, curr_low_6b, break_timing="CLOSE_BREAK")
        == "CASE_6B_CLOSE_BREAK_OUTSIDE"
    )
    assert bt7h_direction_for_case("LOW", "CASE_6B_CLOSE_BREAK_OUTSIDE") == "SHORT"
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_low, curr_low_at_mid, break_timing="CLOSE_BREAK"
        )
        is None
    )

    high_zone = _sample_zone("HIGH", bot=5990.0, mid=6000.0, top=6010.0)
    prev_high = OHLCVBar(t_prev, 6002.0, 6006.0, 6001.0, 6005.0, 100.0, is_closed=True)
    curr_high_6a = OHLCVBar(t_curr, 6011.0, 6020.0, 6010.0, 6018.0, 100.0, is_closed=True)
    curr_high_6b = OHLCVBar(t_curr, 6050.0, 6055.0, 6010.25, 6025.0, 100.0, is_closed=True)

    assert (
        classify_bt7h_135m_break_case(
            high_zone, prev_high, curr_high_6a, break_timing="CLOSE_BREAK"
        )
        == "CASE_6A_CLOSE_BREAK_INSIDE"
    )
    assert bt7h_direction_for_case("HIGH", "CASE_6A_CLOSE_BREAK_INSIDE") == "SHORT"
    assert (
        classify_bt7h_135m_break_case(
            high_zone, prev_high, curr_high_6b, break_timing="CLOSE_BREAK"
        )
        == "CASE_6B_CLOSE_BREAK_OUTSIDE"
    )
    assert bt7h_direction_for_case("HIGH", "CASE_6B_CLOSE_BREAK_OUTSIDE") == "LONG"

    for v3_case in (
        "CASE_1_SUPER_REVERSE",
        "CASE_4_WEAK_REVERSE",
        "CASE_5_POST_BREAK",
        "CASE_6A_CLOSE_BREAK_INSIDE",
        "CASE_6B_CLOSE_BREAK_OUTSIDE",
    ):
        assert bt7h_claim_group_for_case(cast(BT7HCaseType, v3_case)) == "UNIFIED"
    assert (
        bt7h_claim_group_for_case("CASE_1_SUPER_REVERSE", calculation_version="bt7h_v2")
        == "REVERSE"
    )
    assert (
        bt7h_claim_group_for_case("CASE_6_CLOSE_BREAK", calculation_version="bt7h_v2") == "BREAK"
    )
    with pytest.raises(ValueError, match="legacy bt7h_v2 only"):
        bt7h_claim_group_for_case("CASE_6_CLOSE_BREAK", calculation_version="bt7h_v3")

    # Asymmetric forward bar so FADE (LONG) and CONT (SHORT) have distinct MFE != MAE.
    _, next_open = bucket_bounds(t_curr, "135m", root_symbol="MES")
    nxt = OHLCVBar(next_open, 5982.0, 5992.0, 5977.0, 5990.0, 100.0, is_closed=True)
    exc_6a = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=curr_low_6a,
        subsequent_bars_135m=[nxt],
        tick_size=0.25,
        root_symbol="MES",
        direction=bt7h_direction_for_case("LOW", "CASE_6A_CLOSE_BREAK_INSIDE"),
    )
    exc_6b = compute_forward_excursions(
        zone_kind="LOW",
        curr_135m=curr_low_6a,
        subsequent_bars_135m=[nxt],
        tick_size=0.25,
        root_symbol="MES",
        direction=bt7h_direction_for_case("LOW", "CASE_6B_CLOSE_BREAK_OUTSIDE"),
    )
    assert exc_6a.mfe_1bar_ticks == pytest.approx(40.0)
    assert exc_6a.mae_1bar_ticks == pytest.approx(20.0)
    assert exc_6b.mfe_1bar_ticks == pytest.approx(20.0)
    assert exc_6b.mae_1bar_ticks == pytest.approx(40.0)

    with pytest.raises(ValueError, match="break_timing"):
        classify_bt7h_135m_break_case(
            low_zone,
            prev_low,
            curr_low_6a,
            break_timing=cast(BT7HBreakTiming, "INVALID"),
        )


def test_post_break_fakeout_emits_no_signal() -> None:
    """POST_BREAK_FAKEOUT closing back across mid emits None; valid C5 ignores color/proximity."""
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)

    low_zone = _sample_zone("LOW", bot=5990.0, mid=6000.0, top=6010.0)
    prev_low = OHLCVBar(t_prev, 5998.0, 5999.0, 5994.0, 5995.0, 100.0, is_closed=True)
    fakeout_low = OHLCVBar(t_curr, 5995.0, 6003.0, 5994.0, 6001.0, 100.0, is_closed=True)
    c5_low_red_far = OHLCVBar(t_curr, 5950.0, 5955.0, 5940.0, 5945.0, 100.0, is_closed=True)

    assert (
        classify_bt7h_135m_break_case(low_zone, prev_low, fakeout_low, break_timing="POST_BREAK")
        is None
    )
    assert (
        classify_bt7h_135m_break_case(
            low_zone, prev_low, c5_low_red_far, break_timing="POST_BREAK"
        )
        == "CASE_5_POST_BREAK"
    )
    assert bt7h_direction_for_case("LOW", "CASE_5_POST_BREAK") == "SHORT"

    high_zone = _sample_zone("HIGH", bot=5990.0, mid=6000.0, top=6010.0)
    prev_high = OHLCVBar(t_prev, 6002.0, 6006.0, 6001.0, 6005.0, 100.0, is_closed=True)
    fakeout_high = OHLCVBar(t_curr, 6005.0, 6006.0, 5997.0, 5999.0, 100.0, is_closed=True)
    c5_high_green_far = OHLCVBar(t_curr, 6050.0, 6060.0, 6045.0, 6055.0, 100.0, is_closed=True)

    assert (
        classify_bt7h_135m_break_case(
            high_zone, prev_high, fakeout_high, break_timing="POST_BREAK"
        )
        is None
    )
    assert (
        classify_bt7h_135m_break_case(
            high_zone, prev_high, c5_high_green_far, break_timing="POST_BREAK"
        )
        == "CASE_5_POST_BREAK"
    )
    assert bt7h_direction_for_case("HIGH", "CASE_5_POST_BREAK") == "LONG"


def test_case_4_suppressed_on_fx_and_colorless_on_fut() -> None:
    """Case 4 ignores color and proximity on FUT and is completely suppressed on FX."""
    t_prev = _et_ts(2026, 11, 10, 18, 0)
    t_curr = _et_ts(2026, 11, 10, 20, 15)

    low_zone = _sample_zone("LOW", bot=5990.0, mid=6000.0, top=6010.0)
    prev_low = OHLCVBar(t_prev, 5998.0, 5999.0, 5994.0, 5995.0, 100.0, is_closed=True)
    curr_low_red_far = OHLCVBar(t_curr, 5950.0, 5952.0, 5940.0, 5945.0, 100.0, is_closed=True)

    assert (
        classify_bt7h_135m_case(low_zone, prev_low, curr_low_red_far, asset_class="FUT")
        == "CASE_4_WEAK_REVERSE"
    )
    assert classify_bt7h_135m_case(low_zone, prev_low, curr_low_red_far, asset_class="FX") is None

    high_zone = _sample_zone("HIGH", bot=5990.0, mid=6000.0, top=6010.0)
    prev_high = OHLCVBar(t_prev, 6002.0, 6006.0, 6001.0, 6005.0, 100.0, is_closed=True)
    curr_high_green_far = OHLCVBar(t_curr, 6050.0, 6060.0, 6048.0, 6055.0, 100.0, is_closed=True)

    assert (
        classify_bt7h_135m_case(high_zone, prev_high, curr_high_green_far, asset_class="FUT")
        == "CASE_4_WEAK_REVERSE"
    )
    assert (
        classify_bt7h_135m_case(high_zone, prev_high, curr_high_green_far, asset_class="FX") is None
    )

    snap = _sample_snapshot()
    msg_6a = format_bt7h_telegram_message(
        event_id="bt7h-evt-6a",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=low_zone,
        case_type="CASE_6A_CLOSE_BREAK_INSIDE",
        curr_135m=curr_low_red_far,
        trigger_close_utc=t_curr + 8100,
        snapshot=snap,
    )
    msg_6b = format_bt7h_telegram_message(
        event_id="bt7h-evt-6b",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=low_zone,
        case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
        curr_135m=curr_low_red_far,
        trigger_close_utc=t_curr + 8100,
        snapshot=snap,
    )
    assert "⚡ CASE_6A_CLOSE_BREAK_INSIDE · LONG (405m INVALIDATED)" in msg_6a
    assert "🚀 CASE_6B_CLOSE_BREAK_OUTSIDE · SHORT (405m INVALIDATED)" in msg_6b


def test_dr_new_01_transient_flag_and_telegram_fallback() -> None:
    """DR-NEW-01 keeps gate_405m_closed_corrupted transient and falls back cleanly on error."""
    zone = _sample_zone("LOW")
    t_curr = _et_ts(2026, 11, 10, 20, 15)
    bar = OHLCVBar(t_curr, 5995.0, 6002.0, 5990.0, 5992.0, 100.0, is_closed=True)
    snap = _sample_snapshot(extra_flags={"gap_in_405m_history": True})
    before_json = snap.quality_flags_json

    msg_corrupted = format_bt7h_telegram_message(
        event_id="bt7h-evt-corrupt",
        symbol="MES",
        contract_id="CON.F.US.MES.Z26",
        live_mode=True,
        zone=zone,
        case_type="CASE_6A_CLOSE_BREAK_INSIDE",
        curr_135m=bar,
        trigger_close_utc=t_curr + 8100,
        snapshot=snap,
        gate_405m_closed_corrupted=True,
    )
    assert "⚪ 405m GATE [FUT]: N/A" in msg_corrupted
    assert snap.quality_flags_json == before_json
    assert "gate_405m_closed_corrupted" not in snap.quality_flags
    assert "closed_corrupted_405m" not in snap.quality_flags

    with patch(
        "app.engine.bt7h_signals.evaluate_trend_magic_405m_gate",
        side_effect=RuntimeError("boom"),
    ):
        msg_fallback = format_bt7h_telegram_message(
            event_id="bt7h-evt-fallback",
            symbol="MES",
            contract_id="CON.F.US.MES.Z26",
            live_mode=True,
            zone=zone,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar,
            trigger_close_utc=t_curr + 8100,
            snapshot=snap,
        )
    assert "🚀 CASE_6B_CLOSE_BREAK_OUTSIDE · SHORT (405m INVALIDATED)" in msg_fallback
    assert "405m GATE" not in msg_fallback


async def test_live_scanner_fx_case4_fakeout_and_dr_new_01_isolation(tmp_path: Path) -> None:
    """End-to-end AlertService checks: FX Case 4 suppression, fakeout block, DR-NEW-01."""
    cid = "CON.F.US.MES.Z26"
    t0 = _et_ts(2026, 11, 9, 18, 0)
    b0_open = first_bucket_open_at_or_after(t0, "405m")
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b2_open = bucket_bounds(b1_open, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b2_open, "405m", root_symbol="MES")
    _, b3_end = bucket_bounds(b2_end, "405m", root_symbol="MES")

    # Bar 0 (red) + Bar 1 (green) -> active LOW zone [5995, 6015], mid=6005.
    bars_405 = [
        OHLCVBar(b0_open, 6010.0, 6012.0, 5998.0, 6000.0, 100.0, is_closed=True),
        OHLCVBar(b1_open, 5995.0, 6016.0, 5994.0, 6015.0, 100.0, is_closed=True),
        # Bar 2 invalidates LOW (close 5998 < mid 6005).
        OHLCVBar(b2_open, 6010.0, 6011.0, 5996.0, 5998.0, 100.0, is_closed=True),
        OHLCVBar(b2_end, 5998.0, 6012.0, 5997.0, 6011.0, 100.0, is_closed=True),
    ]
    zones_b1 = compute_bt7h_zones(bars_405[:2], live_mode=True, contract_id=cid, root_symbol="MES")
    assert any(z.kind == "LOW" for z in zones_b1)

    t_prev_c4 = b1_open + 3 * 8_100  # slot #1 of bar 2
    t_curr_c4 = t_prev_c4 + 8_100  # slot #2 of bar 2 (zone still active)
    t_prev_pb = t_curr_c4 + 8_100  # slot #3 of bar 2 (closes < mid, invalidates)
    t_curr_pb = b2_end  # slot #1 of bar 3 (POST_BREAK fakeout closes > mid)

    bars_135 = [
        OHLCVBar(b0_open, 6006.0, 6008.0, 6004.0, 6007.0, 50.0, is_closed=True),
        OHLCVBar(t_prev_c4, 6002.0, 6003.0, 5996.0, 5997.0, 50.0, is_closed=True),
        OHLCVBar(t_curr_c4, 5994.0, 5995.0, 5989.0, 5990.0, 60.0, is_closed=True),
        OHLCVBar(t_prev_pb, 5996.0, 5999.0, 5995.0, 5998.0, 60.0, is_closed=True),
        OHLCVBar(t_curr_pb, 5998.0, 6012.0, 5997.0, 6010.0, 80.0, is_closed=True),
    ]

    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=_TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-v3-test",
        telegram_chat_id="-1001234567",
    )
    sqlite_store = SqliteStore(tmp_path / "meta.db")
    sqlite_store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=sqlite_store)
    up_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
    )
    tg_http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})
        )
    )
    try:
        # Mark bar 0..1 clean and bar 0 defective? Wait: keep bars_405 clean for FX/fakeout first.
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            bars_405,
            root_symbol="MES",
            now_utc=b3_end + 10,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            bars_135,
            root_symbol="MES",
            now_utc=b3_end + 10,
        )
        alert_svc = AlertService(
            settings,
            AlertEngine(scanner_enabled=True),
            sqlite_store,
            TelegramClient(settings, tg_http),
            TopstepAuthService(settings, up_http),
            parquet_store=parquet_store,
            clock=lambda: b3_end + 10,
        )

        # (a) FX suppresses CASE_4_WEAK_REVERSE end-to-end.
        with patch("app.services.alert_service.infer_asset_class", return_value="FX"):
            fx_res = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", bars_135[2], root_symbol="MES"),
                tag=None,
            )
        assert fx_res == []
        assert await sqlite_store.list_bt7h_signal_events(contract_id=cid) == []

        # (b) POST_BREAK_FAKEOUT emits 0 events and 0 outbox rows.
        fake_res = await alert_svc.handle_bar_signal(
            AggregatedBarEvent(cid, True, "135m", bars_135[4], root_symbol="MES"),
            tag=None,
        )
        assert fake_res == []
        assert await sqlite_store.list_bt7h_signal_events(contract_id=cid) == []
        assert await sqlite_store.list_outbox_alerts() == []

        # (c) FUT emits CASE_4 and DR-NEW-01 keeps gate-only keys out of quality_flags_json
        # even when closed_corrupted_405m=True (renders N/A in Telegram only).
        with patch(
            "app.services.alert_service.compute_scanner_405m_closed_corrupted",
            return_value=True,
        ):
            fut_res = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", bars_135[2], root_symbol="MES"),
                tag=None,
            )
        assert len(fut_res) == 1
        assert "⚪ 405m GATE [FUT]: N/A" in fut_res[0].record.payload_text
        events = await sqlite_store.list_bt7h_signal_events(contract_id=cid)
        assert len(events) == 1
        assert events[0].case_type == "CASE_4_WEAK_REVERSE"
        persisted_flags = json.loads(events[0].quality_flags_json)
        assert "gate_405m_closed_corrupted" not in persisted_flags
        assert "closed_corrupted_405m" not in persisted_flags
    finally:
        await tg_http.aclose()
        await up_http.aclose()
        sqlite_store.close()


async def test_triple_flip_6a_6b_6a_pending_reclass_keeps_pending_outbox(tmp_path: Path) -> None:
    """P1-002 / PASS2-001: 6A -> 6B -> 6A while PENDING yields unique outbox keys."""
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        t1 = _et_ts(2026, 11, 10, 9, 0)
        _, t1_close = bucket_bounds(t1, "135m", root_symbol="MES")
        zone = _sample_zone("LOW", zone_id="z-triple-flip", activated_at_close_utc=t1)
        bar_6a = OHLCVBar(t1, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
        bar_6b = OHLCVBar(t1, 5985.0, 5989.0, 5980.0, 5982.0, 140.0, is_closed=True)
        evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone.zone_id,
            bar_135m_time_utc=t1,
        )

        r1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_6a,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="flip 1: 6A LONG",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        r2 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar_6b,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="flip 2: 6B SHORT",
            created_at_utc=t1_close + 2,
            expires_at_utc=t1_close + 3600,
        )
        r3 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_6a,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="flip 3: 6A LONG",
            created_at_utc=t1_close + 3,
            expires_at_utc=t1_close + 3600,
        )
        assert r1.outbox_result is not None and r1.outbox_result.inserted is True
        assert r2.outbox_result is not None and r2.outbox_result.inserted is True
        assert r3.outbox_result is not None and r3.outbox_result.inserted is True
        id1 = r1.outbox_result.record.id
        id2 = r2.outbox_result.record.id
        id3 = r3.outbox_result.record.id
        assert len({id1, id2, id3}) == 3

        o1 = await store.get_outbox_alert(id1)
        o2 = await store.get_outbox_alert(id2)
        o3 = await store.get_outbox_alert(id3)
        assert o1 is not None and o1.status == "EXPIRED"
        assert o2 is not None and o2.status == "EXPIRED"
        assert o3 is not None and o3.status == "PENDING"
        assert o3.direction == "LONG"
        assert r3.claim.outbox_id == id3
        assert r3.event.outbox_id == id3
    finally:
        store.close()


async def test_inflight_dispatch_prevents_reclass_expiry_and_double_send(tmp_path: Path) -> None:
    """P1-001: Live reclass during in-flight Telegram send never expires or double-sends."""
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=_TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-inflight",
        telegram_chat_id="-1001234567",
    )
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    entered_send = asyncio.Event()
    release_send = asyncio.Event()
    sent_payloads: list[str] = []

    async def _tg_handler(request: httpx.Request) -> httpx.Response:
        sent_payloads.append(json.loads(request.content.decode("utf-8"))["text"])
        entered_send.set()
        await release_send.wait()
        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_payloads)}})

    up_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
    )
    tg_http = httpx.AsyncClient(transport=httpx.MockTransport(_tg_handler))
    try:
        t1 = _et_ts(2026, 11, 10, 9, 0)
        _, t1_close = bucket_bounds(t1, "135m", root_symbol="MES")
        zone = _sample_zone("LOW", zone_id="z-inflight", activated_at_close_utc=t1)
        bar_6a = OHLCVBar(t1, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
        bar_6b = OHLCVBar(t1, 5985.0, 5989.0, 5980.0, 5982.0, 150.0, is_closed=True)
        evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone.zone_id,
            bar_135m_time_utc=t1,
        )
        initial = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_6a,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A inflight alert",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        assert initial.outbox_result is not None
        first_outbox_id = initial.outbox_result.record.id

        alert_svc = AlertService(
            settings,
            AlertEngine(scanner_enabled=True),
            store,
            TelegramClient(settings, tg_http),
            TopstepAuthService(settings, up_http),
            clock=lambda: t1_close + 10,
        )
        entered_mark_delivered = asyncio.Event()
        release_mark_delivered = asyncio.Event()
        orig_mark_delivered = store.mark_outbox_delivered

        async def _paused_mark_delivered(
            outbox_id: int,
            delivered_at_utc: int,
            *,
            delivered_direction: str | None = None,
            delivered_payload_text: str | None = None,
        ) -> bool:
            entered_mark_delivered.set()
            await release_mark_delivered.wait()
            return await orig_mark_delivered(
                outbox_id,
                delivered_at_utc,
                delivered_direction=delivered_direction,
                delivered_payload_text=delivered_payload_text,
            )

        with patch.object(store, "mark_outbox_delivered", side_effect=_paused_mark_delivered):
            dispatch_task = asyncio.create_task(alert_svc.process_once())
            await asyncio.wait_for(entered_send.wait(), timeout=2.0)

            # While first_outbox_id is actively in send_message, reclassify 6A -> 6B.
            reclass = await store.record_bt7h_live_event_and_claim_outbox(
                event_id=evt_id,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=zone.contract_id,
                zone=zone,
                case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
                curr_135m=bar_6b,
                bar_135m_close_utc=t1_close,
                snapshot=_sample_snapshot(),
                strategy_id="bt7h_135m_revert",
                strategy_version="bt7h_v3",
                direction="SHORT",
                payload_text="6B must not double send during send",
                created_at_utc=t1_close + 11,
                expires_at_utc=t1_close + 3600,
            )
            assert reclass.outbox_result is not None
            assert reclass.outbox_result.inserted is False
            assert reclass.outbox_result.record.id == first_outbox_id
            assert reclass.claim.outbox_id == first_outbox_id

            # Release send_message and pause BEFORE mark_outbox_delivered commits.
            release_send.set()
            await asyncio.wait_for(entered_mark_delivered.wait(), timeout=2.0)
            reclass_post_send = await store.record_bt7h_live_event_and_claim_outbox(
                event_id=evt_id,
                provider="topstepx",
                live_mode=True,
                symbol="MES",
                contract_id=zone.contract_id,
                zone=zone,
                case_type="CASE_6A_CLOSE_BREAK_INSIDE",
                curr_135m=bar_6a,
                bar_135m_close_utc=t1_close,
                snapshot=_sample_snapshot(),
                strategy_id="bt7h_135m_revert",
                strategy_version="bt7h_v3",
                direction="LONG",
                payload_text="6A must not double send before DELIVERED",
                created_at_utc=t1_close + 12,
                expires_at_utc=t1_close + 3600,
            )
            assert reclass_post_send.outbox_result is not None
            assert reclass_post_send.outbox_result.inserted is False
            assert reclass_post_send.outbox_result.record.id == first_outbox_id

            release_mark_delivered.set()
            stats = await dispatch_task
        assert stats.delivered == 1
        assert len(sent_payloads) == 1
        assert len(await store.list_outbox_alerts()) == 1
        delivered = await store.get_outbox_alert(first_outbox_id)
        assert delivered is not None and delivered.status == "DELIVERED"
        assert delivered.direction == "LONG"
        assert delivered.payload_text == sent_payloads[0]
    finally:
        release_send.set()
        release_mark_delivered.set()
        await tg_http.aclose()
        await up_http.aclose()
        store.close()


def test_historical_scan_sync_case_6b_outside_cont_asymmetric_mfe_mae() -> None:
    """P1-004: _evaluate_historical_scan_sync scores CASE_6B_CLOSE_BREAK_OUTSIDE as CONT."""
    cid = "CON.F.US.MES.Z26"
    t0 = _et_ts(2026, 11, 9, 18, 0)
    b0_open = first_bucket_open_at_or_after(t0, "405m")
    _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
    _, b2_open = bucket_bounds(b1_open, "405m", root_symbol="MES")
    _, b2_end = bucket_bounds(b2_open, "405m", root_symbol="MES")

    # Bar 0 (red) + Bar 1 (green) -> LOW zone [5995, 6015], mid=6005.
    # Bar 2 invalidates LOW at b2_end (close 5985 < 6005).
    bars_405 = [
        OHLCVBar(b0_open, 6010.0, 6012.0, 5998.0, 6000.0, 100.0, is_closed=True),
        OHLCVBar(b1_open, 5995.0, 6016.0, 5994.0, 6015.0, 100.0, is_closed=True),
        OHLCVBar(b2_open, 6010.0, 6011.0, 5984.0, 5985.0, 100.0, is_closed=True),
    ]
    t_prev_6b = b2_open + 8_100  # slot #2 of bar 2 (close 5998 < mid 6005)
    t_curr_6b = b2_open + 2 * 8_100  # slot #3 of bar 2 (CLOSE_BREAK, high 5994 < bot 5995)
    t_next = b2_end  # forward +1 bar: asymmetric around entry close 5990.0

    bars_135 = [
        OHLCVBar(b0_open, 6006.0, 6008.0, 6004.0, 6007.0, 50.0, is_closed=True),
        OHLCVBar(t_prev_6b, 6002.0, 6003.0, 5996.0, 5998.0, 60.0, is_closed=True),
        OHLCVBar(t_curr_6b, 5992.0, 5994.0, 5988.0, 5990.0, 90.0, is_closed=True),
        # Forward +1 bar: low=5980 (SHORT MFE=40 ticks), high=5995 (SHORT MAE=20 ticks).
        OHLCVBar(t_next, 5990.0, 5995.0, 5980.0, 5982.0, 80.0, is_closed=True),
    ]

    evaluated, _ = _evaluate_historical_scan_sync(
        contract_id=cid,
        root_symbol="MES",
        live_mode=False,
        start_ts=t_curr_6b,
        end_ts=t_curr_6b + 1,
        bars_by_tf={"405m": bars_405, "135m": bars_135, "45m": (), "15m": ()},
        defective_405_ranges=(),
        defective_135_all_ranges=(),
        extra_flags={},
        tick_size=0.25,
        updated_at_utc=b2_end + 10,
        prefix_truncated=False,
    )
    assert len(evaluated) == 1
    ev = evaluated[0]
    assert ev.case_type == "CASE_6B_CLOSE_BREAK_OUTSIDE"
    flags = json.loads(ev.snapshot.quality_flags_json)
    assert flags["signal_direction"] == "SHORT"
    assert flags["break_invalidation_timing"] == "same_405m_close"
    assert ev.mfe_1bar_ticks == pytest.approx(40.0)
    assert ev.mae_1bar_ticks == pytest.approx(20.0)


async def test_reclass_preserves_ttl_retry_budget_and_resets_same_close_flip(
    tmp_path: Path,
) -> None:
    """P1-002 / P1-003: Reclass keeps orig TTL/attempts; 6A->6B on same bar_close resets MFE."""
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        t1 = _et_ts(2026, 11, 10, 9, 0)
        _, t1_close = bucket_bounds(t1, "135m", root_symbol="MES")
        orig_expires = t1_close + 60

        # (a) Reclassify before orig_expires preserves orig_expires and orig_attempts/max_attempts.
        z_a = _sample_zone("LOW", zone_id="z-ttl-keep", activated_at_close_utc=t1)
        bar_same_close = OHLCVBar(t1, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
        evt_a = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=z_a.contract_id,
            calculation_version="bt7h_v3",
            zone_id=z_a.zone_id,
            bar_135m_time_utc=t1,
        )
        r_a1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_a,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=z_a.contract_id,
            zone=z_a,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_same_close,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A initial",
            created_at_utc=t1_close + 1,
            expires_at_utc=orig_expires,
            max_attempts=5,
        )
        assert r_a1.outbox_result is not None
        out_a1_id = r_a1.outbox_result.record.id
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            conn.execute(
                "UPDATE alert_outbox SET attempt_count = 2, next_attempt_at_utc = ? WHERE id = ?",
                (t1_close + 45, out_a1_id),
            )
            conn.commit()
        # Seed historical MFE/MAE on exact same bar_close.
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_a,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=z_a.contract_id,
                    calculation_version="bt7h_v3",
                    zone=z_a,
                    case_type="CASE_6A_CLOSE_BREAK_INSIDE",
                    curr_135m=bar_same_close,
                    bar_135m_close_utc=t1_close,
                    snapshot=_sample_snapshot(),
                    updated_at_utc=t1_close + 5,
                    mfe_1bar_ticks=15.0,
                    mae_1bar_ticks=7.0,
                    horizon_1bar_complete=True,
                )
            ]
        )

        r_a2 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_a,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=z_a.contract_id,
            zone=z_a,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar_same_close,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="6B same-close reclass",
            created_at_utc=t1_close + 10,
            expires_at_utc=t1_close + 20,  # shorter than orig_expires to verify exact preservation
            max_attempts=9,
        )
        assert r_a2.outbox_result is not None
        assert r_a2.outbox_result.inserted is True
        assert r_a2.outbox_result.record.expires_at_utc == orig_expires
        assert r_a2.outbox_result.record.next_attempt_at_utc == t1_close + 45
        assert r_a2.outbox_result.record.attempt_count == 2
        assert r_a2.outbox_result.record.max_attempts == 5
        # Same bar_close FADE -> CONT direction flip MUST still clear MFE/MAE.
        assert r_a2.event.mfe_1bar_ticks is None
        assert r_a2.event.mae_1bar_ticks is None
        assert r_a2.event.observed_historical is False

        # (b) Reclassify at/after orig_expires marks expired and inserts NO replacement PENDING row.
        r_a3 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_a,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=z_a.contract_id,
            zone=z_a,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_same_close,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A after TTL",
            created_at_utc=orig_expires,
            expires_at_utc=orig_expires + 3600,
        )
        assert r_a3.outbox_result is not None
        assert r_a3.outbox_result.inserted is False
        assert r_a3.outbox_result.record.status == "EXPIRED"
        assert await store.list_outbox_alerts(status="PENDING") == []
        # P1-01 / BT7H-F07-01: atomic acquire refuses already-expired rows.
        assert await store.acquire_pending_outbox_for_dispatch(r_a3.outbox_result.record.id) is None

        # P1-03 / BT7H-F07-03: live CASE_5 -> hist CASE_6B -> live CASE_6B supersedes stale text.
        z_p = _sample_zone("LOW", zone_id="z-payload-drift", activated_at_close_utc=t1)
        evt_p = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=z_p.contract_id,
            calculation_version="bt7h_v3",
            zone_id=z_p.zone_id,
            bar_135m_time_utc=t1,
        )
        r_p1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_p,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=z_p.contract_id,
            zone=z_p,
            case_type="CASE_5_POST_BREAK",
            curr_135m=bar_same_close,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="CASE_5 payload",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        assert r_p1.outbox_result is not None
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_p,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=z_p.contract_id,
                    calculation_version="bt7h_v3",
                    zone=z_p,
                    case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
                    curr_135m=bar_same_close,
                    bar_135m_close_utc=t1_close,
                    snapshot=_sample_snapshot(),
                    updated_at_utc=t1_close + 5,
                )
            ]
        )
        r_p2 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_p,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=z_p.contract_id,
            zone=z_p,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar_same_close,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="CASE_6B updated payload",
            created_at_utc=t1_close + 10,
            expires_at_utc=t1_close + 3600,
        )
        assert r_p2.outbox_result is not None
        assert r_p2.outbox_result.inserted is True
        assert r_p2.outbox_result.record.payload_text == "CASE_6B updated payload"
        old_p1 = await store.get_outbox_alert(r_p1.outbox_result.record.id)
        assert old_p1 is not None and old_p1.status == "EXPIRED"

        # BT7H-R04-01: non-finite NaN OHLC raises ValueError instead of falling through to 6B.
        nan_bar = OHLCVBar(t1, 5995.0, float("nan"), 5985.0, 5988.0, 100.0, is_closed=True)
        prev_ok = OHLCVBar(t1 - 8_100, 5998.0, 5999.0, 5994.0, 5995.0, 100.0, is_closed=True)
        with pytest.raises(ValueError, match="must be finite"):
            classify_bt7h_135m_break_case(z_p, prev_ok, nan_bar, break_timing="CLOSE_BREAK")
        nan_low = OHLCVBar(t1, 6015.0, 6020.0, float("nan"), 6018.0, 100.0, is_closed=True)
        with pytest.raises(ValueError, match="must be finite"):
            classify_bt7h_135m_break_case(z_p, prev_ok, nan_low, break_timing="CLOSE_BREAK")
    finally:
        store.close()


async def test_round5_cancel_safe_acquire_retry_reclass_and_inflight_reclaim(
    tmp_path: Path,
) -> None:
    """Round-5 concurrency invariants: cancel-safe acquire, retry reclass, in-flight reclaim."""
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        t_legacy = _et_ts(2026, 11, 10, 4, 30)
        _, t_legacy_close = bucket_bounds(t_legacy, "135m", root_symbol="MES")
        t_post = _et_ts(2026, 11, 10, 9, 0)
        _, t_post_close = bucket_bounds(t_post, "135m", root_symbol="MES")
        zone = _sample_zone("LOW", zone_id="z-r5-invariants", activated_at_close_utc=t_post)
        bar_legacy = OHLCVBar(t_legacy, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
        bar_post = OHLCVBar(t_post, 5995.0, 5996.0, 5985.0, 5988.0, 120.0, is_closed=True)
        evt_legacy = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone.zone_id,
            bar_135m_time_utc=t_legacy,
        )
        evt_post = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone.zone_id,
            bar_135m_time_utc=t_post,
        )

        # Seed a pre-activation claim + PENDING outbox row.
        legacy = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_legacy,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_legacy,
            bar_135m_close_utc=t_legacy_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="legacy 6A LONG",
            created_at_utc=t_legacy_close + 1,
            expires_at_utc=t_post_close + 3600,
        )
        assert legacy.outbox_result is not None
        outbox_id = legacy.outbox_result.record.id

        # (1) Cancel acquire_pending_outbox_for_dispatch mid-flight; next acquire must succeed.
        orig_acquire = store._acquire_pending_outbox_for_dispatch_sync

        def _cancelling_acquire(oid: int, cflag: object = None, clflag: object = None) -> object:
            orig_acquire(oid, cflag, clflag)
            raise asyncio.CancelledError

        with patch.object(
            store, "_acquire_pending_outbox_for_dispatch_sync", side_effect=_cancelling_acquire
        ):
            with pytest.raises(asyncio.CancelledError):
                await store.acquire_pending_outbox_for_dispatch(outbox_id)

        acquired = await store.acquire_pending_outbox_for_dispatch(outbox_id)
        assert acquired is not None and acquired.id == outbox_id

        # (2) While legacy_outbox_id is in-flight, post-zone reclaim MUST be skipped.
        reclaim_attempt = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_post,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_1_SUPER_REVERSE",
            curr_135m=bar_post,
            bar_135m_close_utc=t_post_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="post-zone must defer while in-flight",
            created_at_utc=t_post_close + 1,
            expires_at_utc=t_post_close + 3600,
        )
        assert reclaim_attempt.claimed_first_in_zone is False
        assert reclaim_attempt.outbox_result is None
        still_pending = await store.get_outbox_alert(outbox_id)
        assert still_pending is not None and still_pending.status == "PENDING"

        # (3) While in-flight, reclassify 6A LONG -> 6B SHORT atomically in SQLite.
        reclass = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_legacy,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar_legacy,
            bar_135m_close_utc=t_legacy_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="6B SHORT persisted in-place",
            created_at_utc=t_legacy_close + 5,
            expires_at_utc=t_post_close + 3600,
        )
        assert reclass.outbox_result is not None
        assert reclass.outbox_result.inserted is False
        assert reclass.outbox_result.record.id == outbox_id
        assert reclass.outbox_result.record.direction == "SHORT"
        assert reclass.outbox_result.record.payload_text == "6B SHORT persisted in-place"
        assert f":reclass:{outbox_id}:" in reclass.outbox_result.record.strategy_version

        # Crash durability: reopening a fresh SqliteStore sees the updated PENDING row directly.
        reopened = SqliteStore(tmp_path / "meta.db")
        reopened.initialize()
        try:
            persisted = await reopened.get_outbox_alert(outbox_id)
            assert persisted is not None
            assert persisted.status == "PENDING"
            assert persisted.direction == "SHORT"
            assert persisted.payload_text == "6B SHORT persisted in-place"
        finally:
            reopened.close()

        status = await store.mark_outbox_retry(
            outbox_id, t_legacy_close + 6, t_legacy_close + 16, "transient 502"
        )
        store.clear_outbox_in_flight(outbox_id)
        assert status == "PENDING"
        retried = await store.get_outbox_alert(outbox_id)
        assert retried is not None
        assert retried.status == "PENDING"
        assert retried.direction == "SHORT"
        assert retried.payload_text == "6B SHORT persisted in-place"

        # (4) Rollback atomicity: failing event upsert rolls back in-place outbox UPDATE too.
        re_acq = await store.acquire_pending_outbox_for_dispatch(outbox_id)
        assert re_acq is not None
        with patch.object(
            store, "_build_bt7h_insert_tuple", side_effect=RuntimeError("inject rollback")
        ):
            with pytest.raises(RuntimeError, match="inject rollback"):
                await store.record_bt7h_live_event_and_claim_outbox(
                    event_id=evt_legacy,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone.contract_id,
                    zone=zone,
                    case_type="CASE_6A_CLOSE_BREAK_INSIDE",
                    curr_135m=bar_legacy,
                    bar_135m_close_utc=t_legacy_close,
                    snapshot=_sample_snapshot(),
                    strategy_id="bt7h_135m_revert",
                    strategy_version="bt7h_v3",
                    direction="LONG",
                    payload_text="rolled-back LONG must not persist",
                    created_at_utc=t_legacy_close + 7,
                    expires_at_utc=t_post_close + 3600,
                )
        kept = await store.get_outbox_alert(outbox_id)
        assert kept is not None
        assert kept.direction == "SHORT"
        assert kept.payload_text == "6B SHORT persisted in-place"

        # (5) In-flight 6A -> 6B -> 6A revert + dispatch cancellation leaves updated PENDING row.
        reclass_back = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_legacy,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_legacy,
            bar_135m_close_utc=t_legacy_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A LONG reverted in-flight",
            created_at_utc=t_legacy_close + 10,
            expires_at_utc=t_post_close + 3600,
        )
        assert reclass_back.outbox_result is not None
        assert reclass_back.outbox_result.inserted is False
        assert reclass_back.outbox_result.record.id == outbox_id
        store.clear_outbox_in_flight(outbox_id)
        after_clear = await store.get_outbox_alert(outbox_id)
        assert after_clear is not None
        assert after_clear.status == "PENDING"
        assert after_clear.direction == "LONG"
        assert after_clear.payload_text == "6A LONG reverted in-flight"
    finally:
        store.close()


def test_malformed_ohlc_and_zone_bounds_rejected() -> None:
    """BT7H-P1-03: Malformed OHLC bars and inverted zone bounds fail closed."""
    t_prev = _et_ts(2026, 11, 10, 9, 0)
    t_curr = t_prev + 8_100
    zone = _sample_zone("LOW", zone_id="z-ohlc-check", activated_at_close_utc=t_prev)
    prev_ok = OHLCVBar(t_prev, 5998.0, 5999.0, 5994.0, 5995.0, 100.0, is_closed=True)
    bad_high = OHLCVBar(t_curr, 5997.0, 5989.0, 5985.0, 5988.0, 100.0, is_closed=True)
    with pytest.raises(ValueError, match="curr_135m\\.high"):
        classify_bt7h_135m_break_case(zone, prev_ok, bad_high, break_timing="CLOSE_BREAK")

    bad_low = OHLCVBar(t_curr, 5995.0, 5996.0, 5990.0, 5988.0, 100.0, is_closed=True)
    with pytest.raises(ValueError, match="curr_135m\\.low"):
        classify_bt7h_135m_break_case(zone, prev_ok, bad_low, break_timing="CLOSE_BREAK")

    bad_prev = OHLCVBar(t_prev, 5998.0, 5999.0, 6001.0, 5995.0, 100.0, is_closed=True)
    curr_ok = OHLCVBar(t_curr, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
    with pytest.raises(ValueError, match="prev_135m\\.low"):
        classify_bt7h_135m_break_case(zone, bad_prev, curr_ok, break_timing="CLOSE_BREAK")

    bad_zone = replace(zone, bot=6005.0, mid=6000.0, top=6010.0)
    with pytest.raises(ValueError, match="zone bounds"):
        classify_bt7h_135m_break_case(bad_zone, prev_ok, curr_ok, break_timing="CLOSE_BREAK")


@pytest.mark.asyncio
async def test_same_case_same_close_refreshes_ohlcv_and_preserves_excursions(
    tmp_path: Path,
) -> None:
    """BT7H-P2-R04-002: Same-case + same-close live upsert updates OHLCV, keeps MFE/MAE."""
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        t1 = _et_ts(2026, 11, 10, 9, 0)
        _, t1_close = bucket_bounds(t1, "135m", root_symbol="MES")
        zone = _sample_zone("LOW", zone_id="z-refresh-ohlcv", activated_at_close_utc=t1)
        evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone.zone_id,
            bar_135m_time_utc=t1,
        )
        bar_v1 = OHLCVBar(t1, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
        bar_v2 = OHLCVBar(t1, 5995.0, 5999.0, 5982.0, 5988.0, 275.0, is_closed=True)

        await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_v1,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A initial",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_id,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone.contract_id,
                    calculation_version="bt7h_v3",
                    zone=zone,
                    case_type="CASE_6A_CLOSE_BREAK_INSIDE",
                    curr_135m=bar_v1,
                    bar_135m_close_utc=t1_close,
                    snapshot=_sample_snapshot(),
                    updated_at_utc=t1_close + 5,
                    mfe_1bar_ticks=14.0,
                    mae_1bar_ticks=6.0,
                    horizon_1bar_complete=True,
                )
            ]
        )

        refreshed = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar_v2,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A initial",
            created_at_utc=t1_close + 10,
            expires_at_utc=t1_close + 3600,
        )
        ev = refreshed.event
        assert ev.bar_high == 5999.0
        assert ev.bar_low == 5982.0
        assert ev.bar_volume == 275.0
        assert ev.bar_close == 5988.0
        assert ev.mfe_1bar_ticks == 14.0
        assert ev.mae_1bar_ticks == 6.0
        assert ev.horizon_1bar_complete is True
        assert ev.observed_historical is True
    finally:
        store.close()


@pytest.mark.asyncio
async def test_delivered_audit_preserves_sent_direction_on_inflight_flip(
    tmp_path: Path,
) -> None:
    """BT7H-P1-001 / P2-001: DELIVERED row retains the exact direction/payload sent to Telegram."""
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        t1 = _et_ts(2026, 11, 10, 9, 0)
        _, t1_close = bucket_bounds(t1, "135m", root_symbol="MES")
        zone = _sample_zone("LOW", zone_id="z-deliv-audit", activated_at_close_utc=t1)
        evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone.zone_id,
            bar_135m_time_utc=t1,
        )
        bar = OHLCVBar(t1, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
        initial = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A LONG actually sent",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        assert initial.outbox_result is not None
        outbox_id = initial.outbox_result.record.id
        acquired = await store.acquire_pending_outbox_for_dispatch(outbox_id)
        assert acquired is not None

        # In-flight reclass updates SQLite PENDING row to 6B SHORT.
        reclass = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone.contract_id,
            zone=zone,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar,
            bar_135m_close_utc=t1_close,
            snapshot=_sample_snapshot(),
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="6B SHORT persisted while sending",
            created_at_utc=t1_close + 2,
            expires_at_utc=t1_close + 3600,
        )
        assert reclass.outbox_result is not None
        assert reclass.outbox_result.record.direction == "SHORT"

        # send_message succeeded with acquired (LONG / 6A); DELIVERED audit row must match it.
        ok = await store.mark_outbox_delivered(
            outbox_id,
            t1_close + 3,
            delivered_direction=acquired.direction,
            delivered_payload_text=acquired.payload_text,
        )
        assert ok is True
        delivered = await store.get_outbox_alert(outbox_id)
        assert delivered is not None
        assert delivered.status == "DELIVERED"
        assert delivered.direction == "LONG"
        assert delivered.payload_text == "6A LONG actually sent"
        assert ":deliv:" in delivered.strategy_version
    finally:
        store.close()


@pytest.mark.asyncio
async def test_closeout_r3_zone_sync_coalesce_inflight_ttl_fail_and_fakeout(
    tmp_path: Path,
) -> None:
    """Closeout r3: zone_bot sync, MTF COALESCE, in-flight TTL skip, failed guard, fakeout exp."""
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    try:
        t1 = _et_ts(2026, 11, 10, 9, 0)
        _, t1_close = bucket_bounds(t1, "135m", root_symbol="MES")
        zone_v1 = _sample_zone("LOW", zone_id="z-r3-all", activated_at_close_utc=t1)
        zone_v2 = replace(zone_v1, bot=5988.0, mid=5999.0, top=6010.0)
        evt_id = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=zone_v1.contract_id,
            calculation_version="bt7h_v3",
            zone_id=zone_v1.zone_id,
            bar_135m_time_utc=t1,
        )
        bar = OHLCVBar(t1, 5995.0, 5996.0, 5985.0, 5988.0, 100.0, is_closed=True)
        snap_full = _sample_snapshot()
        tf15_null = replace(
            snap_full.by_timeframe["15m"],
            tm_value=None,
            tm_dir=None,
            tm_dist_ticks=None,
            tm_bars_since_flip=None,
            cci_20=None,
            atr_5=None,
            volume=None,
            vol_sma20=None,
            vol_ratio=None,
            bar_dir=None,
            source_bar_close_utc=None,
        )
        snap_missing_15m = replace(
            snap_full,
            by_timeframe={**snap_full.by_timeframe, "15m": tf15_null},
        )
        r1 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_v1.contract_id,
            zone=zone_v1,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar,
            bar_135m_close_utc=t1_close,
            snapshot=snap_full,
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A initial r3",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 60,
        )
        assert r1.outbox_result is not None
        outbox_id = r1.outbox_result.record.id
        orig_tm15 = r1.event.tm_15m_value
        assert orig_tm15 is not None

        # (1) BT7H-P1-01 & (2) BT7H-P1-02: live upsert updates zone_bot, COALESCE keeps tm_15m.
        r2 = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_v2.contract_id,
            zone=zone_v2,
            case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
            curr_135m=bar,
            bar_135m_close_utc=t1_close,
            snapshot=snap_missing_15m,
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="6B revised zone r3",
            created_at_utc=t1_close + 2,
            expires_at_utc=t1_close + 60,
        )
        assert r2.event.zone_bot == 5988.0
        assert r2.event.zone_mid == 5999.0
        assert r2.event.tm_15m_value == orig_tm15
        assert r2.outbox_result is not None
        outbox_id = r2.outbox_result.record.id

        # Historical upsert also updates revised zone bounds.
        zone_v3 = replace(zone_v1, bot=5987.0, mid=5998.5, top=6010.0)
        await store.upsert_bt7h_historical_events_batch(
            [
                Bt7hHistoricalEventInput(
                    event_id=evt_id,
                    provider="topstepx",
                    live_mode=True,
                    symbol="MES",
                    contract_id=zone_v3.contract_id,
                    calculation_version="bt7h_v3",
                    zone=zone_v3,
                    case_type="CASE_6B_CLOSE_BREAK_OUTSIDE",
                    curr_135m=bar,
                    bar_135m_close_utc=t1_close,
                    snapshot=snap_full,
                    updated_at_utc=t1_close + 3,
                )
            ]
        )
        after_hist = await store.list_bt7h_signal_events(contract_id=zone_v3.contract_id)
        assert after_hist[0].zone_bot == 5987.0

        # (3) BT7H-P1-03: expire_stale_outbox_alerts skips in-flight outbox_id.
        acq = await store.acquire_pending_outbox_for_dispatch(outbox_id)
        assert acq is not None
        expired_count = await store.expire_stale_outbox_alerts(t1_close + 120)
        assert expired_count == 0
        still_live = await store.get_outbox_alert(outbox_id)
        assert still_live is not None and still_live.status == "PENDING"

        # (4) P2-002: mark_outbox_failed leaves reclassified payload PENDING.
        await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_id,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=zone_v3.contract_id,
            zone=zone_v3,
            case_type="CASE_6A_CLOSE_BREAK_INSIDE",
            curr_135m=bar,
            bar_135m_close_utc=t1_close,
            snapshot=snap_full,
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="LONG",
            payload_text="6A new payload survives failed 6B",
            created_at_utc=t1_close + 10,
            expires_at_utc=t1_close + 60,
        )
        marked_failed = await store.mark_outbox_failed(
            outbox_id,
            t1_close + 11,
            "permanent 400",
            expected_payload_text="6B revised zone r3",
        )
        assert marked_failed is False
        after_skip = await store.get_outbox_alert(outbox_id)
        assert after_skip is not None
        assert after_skip.status == "PENDING"
        assert after_skip.attempt_count == 1
        assert after_skip.payload_text == "6A new payload survives failed 6B"

        # (4b) BT7H-P1-02 / BT7H-F07-02: exhausting max_attempts on mismatched payload marks FAILED.
        re_acq_fail = await store.acquire_pending_outbox_for_dispatch(outbox_id)
        assert re_acq_fail is not None
        with sqlite3.connect(tmp_path / "meta.db") as conn:
            conn.execute(
                "UPDATE alert_outbox SET max_attempts = 2 WHERE id = ?",
                (outbox_id,),
            )
            conn.commit()
        exhausted_res = await store.mark_outbox_failed(
            outbox_id,
            t1_close + 11,
            "permanent 400 retry 2",
            expected_payload_text="6B stale payload",
        )
        assert exhausted_res is True
        after_exhaust = await store.get_outbox_alert(outbox_id)
        assert after_exhaust is not None
        assert after_exhaust.status == "FAILED"
        assert after_exhaust.attempt_count == 2

        # (5) P2-001: POST_BREAK_FAKEOUT expires stale non-in-flight PENDING CASE_5 outbox.
        z_fk = _sample_zone("LOW", zone_id="z-r3-fk", activated_at_close_utc=t1)
        evt_fk = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=z_fk.contract_id,
            calculation_version="bt7h_v3",
            zone_id=z_fk.zone_id,
            bar_135m_time_utc=t1,
        )
        r_fk = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_fk,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=z_fk.contract_id,
            zone=z_fk,
            case_type="CASE_5_POST_BREAK",
            curr_135m=bar,
            bar_135m_close_utc=t1_close,
            snapshot=snap_full,
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="CASE_5 non-in-flight",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 60,
        )
        assert r_fk.outbox_result is not None
        fk_outbox_id = r_fk.outbox_result.record.id
        expired_fakeout = await store.expire_pending_bt7h_outbox_for_event(
            event_id=evt_fk,
            now_utc=t1_close + 12,
            reason="Superseded by POST_BREAK_FAKEOUT",
        )
        assert expired_fakeout is True
        after_exp = await store.get_outbox_alert(fk_outbox_id)
        assert after_exp is not None
        assert after_exp.status == "EXPIRED"
        assert after_exp.last_error == "Superseded by POST_BREAK_FAKEOUT"

        # (6) BT7H-P1-01 / BT7H-F07-01: in-flight fakeout clamps expires_at_utc durably.
        z_inf = _sample_zone("LOW", zone_id="z-r3-fk-inf", activated_at_close_utc=t1)
        evt_inf = compute_bt7h_event_id(
            provider="topstepx",
            live_mode=True,
            contract_id=z_inf.contract_id,
            calculation_version="bt7h_v3",
            zone_id=z_inf.zone_id,
            bar_135m_time_utc=t1,
        )
        r_inf = await store.record_bt7h_live_event_and_claim_outbox(
            event_id=evt_inf,
            provider="topstepx",
            live_mode=True,
            symbol="MES",
            contract_id=z_inf.contract_id,
            zone=z_inf,
            case_type="CASE_5_POST_BREAK",
            curr_135m=bar,
            bar_135m_close_utc=t1_close,
            snapshot=snap_full,
            strategy_id="bt7h_135m_revert",
            strategy_version="bt7h_v3",
            direction="SHORT",
            payload_text="CASE_5 in-flight",
            created_at_utc=t1_close + 1,
            expires_at_utc=t1_close + 3600,
        )
        assert r_inf.outbox_result is not None
        inf_outbox_id = r_inf.outbox_result.record.id
        acq_inf = await store.acquire_pending_outbox_for_dispatch(inf_outbox_id)
        assert acq_inf is not None
        clamped = await store.expire_pending_bt7h_outbox_for_event(
            event_id=evt_inf,
            now_utc=t1_close + 20,
            reason="Superseded by POST_BREAK_FAKEOUT",
        )
        assert clamped is True
        clamped_row = await store.get_outbox_alert(inf_outbox_id)
        assert clamped_row is not None
        assert clamped_row.status == "PENDING"
        assert clamped_row.expires_at_utc == t1_close + 20
        retry_status = await store.mark_outbox_retry(
            inf_outbox_id, t1_close + 21, t1_close + 31, "transient 502"
        )
        assert retry_status == "EXPIRED"
        assert await store.claim_due_outbox_alerts(t1_close + 22) == []
    finally:
        store.close()


@pytest.mark.asyncio
async def test_alert_service_post_break_fakeout_skips_expiry_after_scanner_disabled(
    tmp_path: Path,
) -> None:
    """BT7H-P1-03: Toggle-off before POST_BREAK_FAKEOUT expiry leaves CASE_5 outbox PENDING."""
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=_TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-v3-test",
        telegram_chat_id="-1001234567",
    )
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=store)
    up_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
    )
    tg_http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})
        )
    )
    try:
        cid = "CON.F.US.MES.Z26"
        t0 = _et_ts(2026, 11, 9, 18, 0)
        b0_open = first_bucket_open_at_or_after(t0, "405m")
        _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
        _, b2_open = bucket_bounds(b1_open, "405m", root_symbol="MES")
        _, b2_end = bucket_bounds(b2_open, "405m", root_symbol="MES")
        t_prev = b2_open + 2 * 8_100
        t_curr = b2_end
        _, t_curr_end = bucket_bounds(t_curr, "135m", root_symbol="MES")

        bars_405 = [
            OHLCVBar(b0_open, 6010.0, 6012.0, 5998.0, 6000.0, 100.0, is_closed=True),
            OHLCVBar(b1_open, 5995.0, 6016.0, 5994.0, 6015.0, 100.0, is_closed=True),
            OHLCVBar(b2_open, 6010.0, 6011.0, 5984.0, 5985.0, 100.0, is_closed=True),
        ]
        bar_prev = OHLCVBar(t_prev, 6000.0, 6003.0, 5994.0, 5996.0, 60.0, is_closed=True)
        bar_c5 = OHLCVBar(t_curr, 5996.0, 5999.0, 5988.0, 5990.0, 80.0, is_closed=True)
        bar_fakeout = OHLCVBar(t_curr, 5996.0, 6012.0, 5995.0, 6010.0, 90.0, is_closed=True)

        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            bars_405,
            root_symbol="MES",
            now_utc=b2_end,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar_prev, bar_c5],
            root_symbol="MES",
            now_utc=t_curr_end + 5,
        )
        engine = AlertEngine(scanner_enabled=True)
        alert_svc = AlertService(
            settings,
            engine,
            store,
            TelegramClient(settings, tg_http),
            TopstepAuthService(settings, up_http),
            parquet_store=parquet_store,
            clock=lambda: t_curr_end + 5,
        )
        res_c5 = await alert_svc.handle_bar_signal(
            AggregatedBarEvent(cid, True, "135m", bar_c5, root_symbol="MES"), tag=None
        )
        c5_id = [r for r in res_c5 if "CASE_5_POST_BREAK" in r.record.payload_text][0].record.id

        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar_fakeout],
            root_symbol="MES",
            now_utc=t_curr_end + 10,
        )
        orig_classify = classify_bt7h_135m_break_case

        def _toggle_off_during_eval(
            z: BT7HZone, p: OHLCVBar, c: OHLCVBar, *, break_timing: BT7HBreakTiming
        ) -> BT7HCaseType | None:
            out = orig_classify(z, p, c, break_timing=break_timing)
            if out is None and break_timing == "POST_BREAK":
                engine.set_scanner_enabled(False)
            return out

        with patch(
            "app.services.alert_service.classify_bt7h_135m_break_case",
            side_effect=_toggle_off_during_eval,
        ):
            res_fk = await alert_svc.handle_bar_signal(
                AggregatedBarEvent(cid, True, "135m", bar_fakeout, root_symbol="MES"), tag=None
            )
        assert res_fk == []
        row = await store.get_outbox_alert(c5_id)
        assert row is not None
        assert row.status == "PENDING"
    finally:
        await up_http.aclose()
        await tg_http.aclose()
        store.close()


@pytest.mark.asyncio
async def test_alert_service_post_break_fakeout_expires_stale_case5_outbox(
    tmp_path: Path,
) -> None:
    """P2-001: AlertService POST_BREAK_FAKEOUT expires a prior PENDING CASE_5 outbox row."""
    settings = Settings(
        data_dir=tmp_path / "data",
        app_password_hash=_TEST_PASSWORD_HASH,
        telegram_bot_token="123456:tg-v3-test",
        telegram_chat_id="-1001234567",
    )
    store = SqliteStore(tmp_path / "meta.db")
    store.initialize()
    parquet_store = ParquetStore(settings.data_dir, sqlite_store=store)
    up_http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"success": True}))
    )
    tg_http = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})
        )
    )
    try:
        cid = "CON.F.US.MES.Z26"
        t0 = _et_ts(2026, 11, 9, 18, 0)
        b0_open = first_bucket_open_at_or_after(t0, "405m")
        _, b1_open = bucket_bounds(b0_open, "405m", root_symbol="MES")
        _, b2_open = bucket_bounds(b1_open, "405m", root_symbol="MES")
        _, b2_end = bucket_bounds(b2_open, "405m", root_symbol="MES")
        t_prev = b2_open + 2 * 8_100  # slot #3 of bar 2 (invalidating bar)
        t_curr = b2_end  # slot #1 of bar 3 (POST_BREAK slot)
        _, t_curr_end = bucket_bounds(t_curr, "135m", root_symbol="MES")

        bars_405 = [
            OHLCVBar(b0_open, 6010.0, 6012.0, 5998.0, 6000.0, 100.0, is_closed=True),
            OHLCVBar(b1_open, 5995.0, 6016.0, 5994.0, 6015.0, 100.0, is_closed=True),
            OHLCVBar(b2_open, 6010.0, 6011.0, 5984.0, 5985.0, 100.0, is_closed=True),
        ]
        # Initial curr closes below mid=6005 -> CASE_5_POST_BREAK.
        bar_prev = OHLCVBar(t_prev, 6000.0, 6003.0, 5994.0, 5996.0, 60.0, is_closed=True)
        bar_c5 = OHLCVBar(t_curr, 5996.0, 5999.0, 5988.0, 5990.0, 80.0, is_closed=True)
        # Revised curr closes above mid=6005 -> POST_BREAK_FAKEOUT (case_type=None).
        bar_fakeout = OHLCVBar(t_curr, 5996.0, 6012.0, 5995.0, 6010.0, 90.0, is_closed=True)

        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "405m"),
            bars_405,
            root_symbol="MES",
            now_utc=b2_end,
        )
        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar_prev, bar_c5],
            root_symbol="MES",
            now_utc=t_curr_end + 5,
        )
        alert_svc = AlertService(
            settings,
            AlertEngine(scanner_enabled=True),
            store,
            TelegramClient(settings, tg_http),
            TopstepAuthService(settings, up_http),
            parquet_store=parquet_store,
            clock=lambda: t_curr_end + 5,
        )
        res_c5 = await alert_svc.handle_bar_signal(
            AggregatedBarEvent(cid, True, "135m", bar_c5, root_symbol="MES"), tag=None
        )
        c5_rows = [r for r in res_c5 if "CASE_5_POST_BREAK" in r.record.payload_text]
        assert len(c5_rows) == 1
        c5_id = c5_rows[0].record.id

        await parquet_store.upsert_bars(
            StorageDatasetKey("topstepx", True, cid, "135m"),
            [bar_fakeout],
            root_symbol="MES",
            now_utc=t_curr_end + 10,
        )
        res_fk = await alert_svc.handle_bar_signal(
            AggregatedBarEvent(cid, True, "135m", bar_fakeout, root_symbol="MES"), tag=None
        )
        assert [r for r in res_fk if "CASE_5_POST_BREAK" in r.record.payload_text] == []
        row = await store.get_outbox_alert(c5_id)
        assert row is not None
        assert row.status == "EXPIRED"
        assert row.last_error == "Superseded by POST_BREAK_FAKEOUT"
    finally:
        await up_http.aclose()
        await tg_http.aclose()
        store.close()
