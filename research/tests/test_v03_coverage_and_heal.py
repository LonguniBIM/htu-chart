"""V03 & V03-HEAL (IG-02): Globex coverage denominator, holidays, parity, staging merge, and 429/budget guards."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research.archive.config import ensure_backend_engine_on_path
from research.archive.coverage import audit_coverage, check_timeframe_parity
from research.archive.healer import ALLOWED_READONLY_ENDPOINTS, heal_gaps, load_and_merge_staging_import

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.session_calendar import NY_TZ, get_session_schedule  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)


def _ts_et(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=NY_TZ).timestamp())


def test_v03_not_applicable_on_zero_expected_open_buckets() -> None:
    # Saturday 2026-12-05 10:00 ET to 12:00 ET (Globex closed)
    start_ts = _ts_et(2026, 12, 5, 10, 0)
    end_ts = _ts_et(2026, 12, 5, 12, 0)
    res = audit_coverage(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        timeframe="1m",
        source_kind="native",
        bars=(),
        requested_start_utc=start_ts,
        capture_horizon_utc=end_ts,
        root_symbol="MES",
    )
    assert res.expected_open_buckets == 0
    assert res.coverage_pct is None
    assert res.coverage_status == "NOT_APPLICABLE"


def test_v03_dst_fall_back_and_thanksgiving_early_close_and_incomplete_preservation() -> None:
    # 2026-11-01 DST Fall-Back: Nov 1 18:00 EDT -> Nov 2 17:00 EST is standard 23h session (1380 1m bars)
    # Thanksgiving 2026 (2026-11-26): MES closes at 13:00 ET, MGC closes at 14:30 ET
    tg_date = datetime(2026, 11, 26, tzinfo=UTC).date()
    mes_sched = get_session_schedule(tg_date, root_symbol="MES")
    mgc_sched = get_session_schedule(tg_date, root_symbol="MGC")
    assert mes_sched.is_early_close is True
    assert mgc_sched.is_early_close is True
    assert mes_sched.close_utc == _ts_et(2026, 11, 26, 13, 0)
    assert mgc_sched.close_utc == _ts_et(2026, 11, 26, 14, 30)

    # Check fixed denominator on Thanksgiving window 12:00 ET..14:00 ET for MES (only 60 1m bars expected!)
    w_start = _ts_et(2026, 11, 26, 12, 0)
    w_end = _ts_et(2026, 11, 26, 14, 0)
    # Provide 50 out of 60 bars (83.33% < 99% -> INCOMPLETE, holes marked OPEN_UNHEALED)
    bars = tuple(
        OHLCVBar(
            time=w_start + i * 60,
            open=6000.0,
            high=6001.0,
            low=5999.0,
            close=6000.5,
            volume=10.0,
            is_closed=True,
        )
        for i in range(50)
    )
    audit = audit_coverage(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MES.Z26",
        timeframe="1m",
        source_kind="native",
        bars=bars,
        requested_start_utc=w_start,
        capture_horizon_utc=w_end,
        root_symbol="MES",
    )
    assert audit.expected_open_buckets == 60
    assert audit.valid_observed_expected_buckets == 50
    assert audit.coverage_status == "INCOMPLETE"
    assert audit.coverage_pct is not None and abs(audit.coverage_pct - (5000.0 / 60.0)) < 1e-9
    assert len(audit.holes) == 1
    assert audit.holes[0].classification == "OPEN_UNHEALED"
    assert audit.holes[0].expected_bars == 10


def test_v03_1m_5m_15m_parity_and_staging_merge(tmp_path: Path) -> None:
    t0 = _ts_et(2026, 12, 1, 18, 0)  # Exact Globex session open
    bars_1m = [
        OHLCVBar(
            time=t0 + i * 60,
            open=21000.0 + i,
            high=21000.0 + i + 2.0,
            low=21000.0 + i - 1.0,
            close=21000.0 + i + 0.5,
            volume=5.0,
            is_closed=True,
        )
        for i in range(15)
    ]
    bars_5m = [
        OHLCVBar(
            time=t0 + b * 300,
            open=bars_1m[b * 5].open,
            high=max(x.high for x in bars_1m[b * 5 : (b + 1) * 5]),
            low=min(x.low for x in bars_1m[b * 5 : (b + 1) * 5]),
            close=bars_1m[(b + 1) * 5 - 1].close,
            volume=sum(x.volume for x in bars_1m[b * 5 : (b + 1) * 5]),
            is_closed=True,
        )
        for b in range(3)
    ]
    bars_15m = [
        OHLCVBar(
            time=t0,
            open=bars_1m[0].open,
            high=max(x.high for x in bars_1m),
            low=min(x.low for x in bars_1m),
            close=bars_1m[-1].close,
            volume=sum(x.volume for x in bars_1m),
            is_closed=True,
        )
    ]

    parity_ok = check_timeframe_parity({"1m": bars_1m, "5m": bars_5m, "15m": bars_15m}, root_symbol="MNQ")
    assert parity_ok.status == "PASS"

    # Introduce 1 tick mismatch in 15m -> MISMATCH
    bad_15m = [OHLCVBar(time=t0, open=bars_15m[0].open, high=bars_15m[0].high, low=bars_15m[0].low, close=bars_15m[0].close + 1.0, volume=75.0, is_closed=True)]
    parity_bad = check_timeframe_parity({"1m": bars_1m, "5m": bars_5m, "15m": bad_15m}, root_symbol="MNQ")
    assert parity_bad.status == "MISMATCH"
    assert parity_bad.mismatches[0].field_name == "close"

    # Staging 6-col Parquet merge (native holds bars 10..14, staging holds bars 0..12)
    staging_path = tmp_path / "CON.F.US.MNQ.Z26_1m_gap.parquet"
    staging_table = pa.Table.from_arrays(
        [
            pa.array([b.time for b in bars_1m[:13]], type=pa.int64()),
            pa.array([b.open for b in bars_1m[:13]], type=pa.float64()),
            pa.array([b.high for b in bars_1m[:13]], type=pa.float64()),
            pa.array([b.low for b in bars_1m[:13]], type=pa.float64()),
            pa.array([b.close for b in bars_1m[:13]], type=pa.float64()),
            pa.array([b.volume for b in bars_1m[:13]], type=pa.float64()),
        ],
        names=["time", "open", "high", "low", "close", "volume"],
    )
    pq.write_table(staging_table, staging_path)

    merged = load_and_merge_staging_import(
        staging_path,
        native_bars=bars_1m[10:],
        contract_id="CON.F.US.MNQ.Z26",
        timeframe="1m",
        capture_horizon_utc=t0 + 900,
    )
    assert len(merged.merged_bars) == 15
    assert merged.overlap_count == 3
    assert merged.overlap_mismatch_count == 0
    assert len(merged.healed_bar_times) == 10

    healed_audit = audit_coverage(
        provider="topstepx",
        live_mode=False,
        contract_id="CON.F.US.MNQ.Z26",
        timeframe="1m",
        source_kind="healed_merged",
        bars=merged.merged_bars,
        requested_start_utc=t0,
        capture_horizon_utc=t0 + 900,
        root_symbol="MNQ",
        healed_bar_times=set(merged.healed_bar_times),
    )
    assert healed_audit.coverage_status == "COMPLETE"
    assert any(h.classification == "HEALED_BY_BACKFILL" and h.expected_bars == 10 for h in healed_audit.holes)


def test_v03_heal_shared_budget_deferral_and_bounded_429_retry() -> None:
    t0 = _ts_et(2026, 12, 1, 18, 0)

    # Case 1: Live app running + no shared budget coordinator -> HEAL_DEFERRED_NO_SHARED_BUDGET with 0 HTTP calls
    calls = {"count": 0}

    def _fail_if_called(request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        return httpx.Response(200, json={"bars": []})

    client_never = httpx.Client(transport=httpx.MockTransport(_fail_if_called))
    try:
        deferred = heal_gaps(
            base_url="https://api.topstepx.com",
            token="ephemeral-test-token",
            contract_id="CON.F.US.MES.Z26",
            live_mode=False,
            timeframe="1m",
            start_ts=t0,
            end_ts=t0 + 300,
            capture_horizon_utc=t0 + 300,
            non_concurrent_verified=True,
            live_app_detector=lambda: True,
            http_client=client_never,
        )
        assert deferred.status == "HEAL_DEFERRED_NO_SHARED_BUDGET"
        assert deferred.requests_made == 0
        assert calls["count"] == 0
    finally:
        client_never.close()

    # Case 2: Non-concurrent verified -> Retry-After 429 handled boundedly, respects capture_horizon_utc
    assert "/api/Order" not in str(ALLOWED_READONLY_ENDPOINTS)
    with pytest.raises(ValueError, match="Read-Only"):
        heal_gaps(
            base_url="https://api.topstepx.com",
            token="ephemeral",
            contract_id="CON.F.US.MES.Z26",
            live_mode=False,
            timeframe="1m",
            start_ts=t0,
            end_ts=t0 + 300,
            capture_horizon_utc=t0 + 300,
            endpoint="/api/Order/place",
        )

    attempt_state = {"n": 0}
    slept: list[float] = []
    now_clock = {"t": 0.0}

    def _fake_sleep(sec: float) -> None:
        slept.append(sec)
        now_clock["t"] += sec

    def _mock_429_then_ok(request: httpx.Request) -> httpx.Response:
        attempt_state["n"] += 1
        if attempt_state["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "1"})
        return httpx.Response(
            200,
            json={
                "success": True,
                "bars": [
                    {"t": t0, "o": 6000.0, "h": 6001.0, "l": 5999.0, "c": 6000.5, "v": 10.0},
                    {"t": t0 + 300, "o": 6001.0, "h": 6002.0, "l": 6000.0, "c": 6001.5, "v": 10.0},
                ],
            },
        )

    client_429 = httpx.Client(transport=httpx.MockTransport(_mock_429_then_ok))
    try:
        healed = heal_gaps(
            base_url="https://api.topstepx.com",
            token="ephemeral-test-token",
            contract_id="CON.F.US.MES.Z26",
            live_mode=False,
            timeframe="1m",
            start_ts=t0,
            end_ts=t0 + 300,
            capture_horizon_utc=t0 + 300,
            non_concurrent_verified=True,
            live_app_detector=lambda: False,
            max_requests=4,
            max_wall_time_sec=10.0,
            http_client=client_429,
            sleep_fn=_fake_sleep,
            clock_fn=lambda: now_clock["t"],
            jitter_fn=lambda base: 0.1 * base,
        )
        assert healed.status == "HEAL_COMPLETE"
        assert healed.retry_429_count == 1
        assert healed.requests_made == 2
        assert len(slept) == 1 and abs(slept[0] - 1.1) < 1e-9
        # Bar at t0 + 300 closes at t0 + 360 > capture_horizon_utc -> excluded cleanly
        assert len(healed.bars) == 1
        assert healed.bars[0].time == t0
    finally:
        client_429.close()
