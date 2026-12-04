"""Opt-in read-only gap healing and validated staging import merger (R2, IG-02, SEC-001)."""

from __future__ import annotations

import email.utils
import hashlib
import random
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import httpx
import psutil
import pyarrow.parquet as pq

from research.archive.config import ensure_backend_engine_on_path
from research.archive.source_adapter import BarIntegrityFailure, validate_arrow_bars

ensure_backend_engine_on_path()

from app.engine.instruments import validate_root_symbol  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
from app.engine.ohlcv import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    OHLCVBar,
    parse_topstep_bar,
    validate_ohlcv_bar,
)
from app.engine.session_calendar import (  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)
    bucket_bounds,
    normalize_timeframe,
    timeframe_to_topstep_unit,
)

ALLOWED_READONLY_ENDPOINTS = frozenset(
    {
        "/api/Contract/search",
        "/api/History/retrieveBars",
    }
)


class SharedBudgetCoordinator(Protocol):
    """Cross-process budget coordinator interface for ProjectX 50 req/30s headroom."""

    @property
    def is_verified_shared(self) -> bool: ...

    def acquire(self, cost: int = 1) -> bool: ...


@dataclass(frozen=True)
class HealResult:
    """Outcome of an opt-in gap-healing request."""

    status: str
    requests_made: int
    retry_429_count: int
    bars: tuple[OHLCVBar, ...]
    integrity_failures: tuple[BarIntegrityFailure, ...]
    detail: str


@dataclass(frozen=True)
class StagingMergeResult:
    """Outcome of validating and merging a staging Parquet recovery file with native bars."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    staging_path: Path
    staging_sha256: str
    probe_report_sha256: str | None
    native_bar_count: int
    staging_valid_bar_count: int
    merged_bars: tuple[OHLCVBar, ...]
    healed_bar_times: frozenset[int]
    overlap_count: int
    overlap_mismatch_count: int
    integrity_failures: tuple[BarIntegrityFailure, ...]


def detect_live_app_running(*, exclude_pid: int | None = None) -> bool:
    """Return True if a live ``topstep-chart-app`` backend process appears to be running."""
    self_pid = os_pid = exclude_pid if exclude_pid is not None else psutil.Process().pid
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            pid = proc.info.get("pid")
            if pid is None or pid == os_pid:
                continue
            cmdline = proc.info.get("cmdline") or []
            joined = " ".join(str(part).lower() for part in cmdline)
            if not joined:
                continue
            if ("uvicorn" in joined and "app.main" in joined) or (
                "topstep-chart-app" in joined and "backend" in joined
            ):
                return True
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            continue
    return False


def _parse_retry_after_seconds(header_val: str | None, *, default_sec: float = 1.0) -> float:
    if not header_val:
        return default_sec
    raw = header_val.strip()
    try:
        parsed = float(raw)
        return max(0.0, parsed)
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        delta = (dt - datetime.now(UTC)).total_seconds()
        return max(0.0, delta)
    except (TypeError, ValueError):
        return default_sec


def _validate_readonly_endpoint(endpoint: str) -> str:
    if endpoint not in ALLOWED_READONLY_ENDPOINTS:
        raise ValueError(
            f"Prop Firm Hard Read-Only violation: endpoint {endpoint!r} is not in "
            f"{sorted(ALLOWED_READONLY_ENDPOINTS)}"
        )
    return endpoint


def heal_gaps(
    *,
    base_url: str,
    token: str | None,
    contract_id: str,
    live_mode: bool,
    timeframe: str,
    start_ts: int,
    end_ts: int,
    capture_horizon_utc: int,
    endpoint: str = "/api/History/retrieveBars",
    budget_coordinator: SharedBudgetCoordinator | None = None,
    non_concurrent_verified: bool = False,
    live_app_detector: Callable[[], bool] | None = None,
    max_requests: int = 8,
    max_wall_time_sec: float = 15.0,
    page_limit: int = 5000,
    http_client: httpx.Client | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    clock_fn: Callable[[], float] = time.monotonic,
    jitter_fn: Callable[[float], float] | None = None,
) -> HealResult:
    """Execute opt-in bounded read-only healing if cross-process budget is verified.

    Emits ``HEAL_DEFERRED_NO_SHARED_BUDGET`` with zero network calls whenever aggregate
    ProjectX ``50 req/30s`` headroom cannot be verified against a running live chart app.
    """
    _validate_readonly_endpoint(endpoint)
    tf = normalize_timeframe(timeframe)
    root_symbol = validate_root_symbol(contract_id, None)
    unit, unit_number = timeframe_to_topstep_unit(tf)

    if max_requests < 1:
        raise ValueError("max_requests must be >= 1")
    if max_wall_time_sec <= 0:
        raise ValueError("max_wall_time_sec must be > 0")

    detector = live_app_detector or detect_live_app_running
    has_shared = budget_coordinator is not None and bool(budget_coordinator.is_verified_shared)
    if not has_shared:
        if not non_concurrent_verified or detector():
            return HealResult(
                status="HEAL_DEFERRED_NO_SHARED_BUDGET",
                requests_made=0,
                retry_429_count=0,
                bars=(),
                integrity_failures=(),
                detail=(
                    "Deferred healing: no verified cross-process ProjectX 50 req/30s "
                    "budget coordinator for concurrent live app execution."
                ),
            )

    if not token:
        return HealResult(
            status="HEAL_DEFERRED_NO_CREDENTIALS",
            requests_made=0,
            retry_429_count=0,
            bars=(),
            integrity_failures=(),
            detail="No transient in-memory token supplied for opt-in healing.",
        )

    eff_jitter = jitter_fn or (lambda base: base * random.uniform(0.05, 0.25))
    deadline = clock_fn() + max_wall_time_sec
    url = f"{base_url.rstrip('/')}{endpoint}"
    headers = {
        "Accept": "application/json, text/plain",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}",
    }

    owns_client = http_client is None
    client = http_client or httpx.Client(timeout=10.0)
    requests_made = 0
    retry_429_count = 0
    collected_bars: dict[int, OHLCVBar] = {}
    failures: list[BarIntegrityFailure] = []
    cursor_end = end_ts
    seen_min_ts: int | None = None
    now_anchor = max(capture_horizon_utc, int(datetime.now(UTC).timestamp()))

    try:
        while requests_made < max_requests:
            if clock_fn() >= deadline:
                return HealResult(
                    status="HEAL_PARTIAL_WALL_TIME_CAP",
                    requests_made=requests_made,
                    retry_429_count=retry_429_count,
                    bars=tuple(collected_bars[t] for t in sorted(collected_bars)),
                    integrity_failures=tuple(failures),
                    detail=f"Stopped at max_wall_time_sec={max_wall_time_sec}",
                )

            if budget_coordinator is not None and not budget_coordinator.acquire(1):
                return HealResult(
                    status="HEAL_DEFERRED_NO_SHARED_BUDGET",
                    requests_made=requests_made,
                    retry_429_count=retry_429_count,
                    bars=tuple(collected_bars[t] for t in sorted(collected_bars)),
                    integrity_failures=tuple(failures),
                    detail="Shared budget coordinator denied request token.",
                )

            payload = {
                "contractId": contract_id,
                "live": bool(live_mode),
                "startTime": datetime.fromtimestamp(start_ts, tz=UTC).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "endTime": datetime.fromtimestamp(cursor_end, tz=UTC).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "unit": unit,
                "unitNumber": unit_number,
                "limit": page_limit,
                "includePartialBar": False,
            }
            requests_made += 1
            resp = client.post(url, json=payload, headers=headers)

            if resp.status_code == 429:
                retry_429_count += 1
                base_wait = _parse_retry_after_seconds(resp.headers.get("Retry-After"), default_sec=1.0)
                wait_sec = base_wait + max(0.0, eff_jitter(base_wait))
                remaining = deadline - clock_fn()
                if remaining <= 0 or wait_sec > remaining:
                    return HealResult(
                        status="HEAL_PARTIAL_RATE_LIMITED",
                        requests_made=requests_made,
                        retry_429_count=retry_429_count,
                        bars=tuple(collected_bars[t] for t in sorted(collected_bars)),
                        integrity_failures=tuple(failures),
                        detail="HTTP 429 backoff would exceed bounded max_wall_time_sec.",
                    )
                sleep_fn(wait_sec)
                continue

            if resp.status_code >= 400:
                return HealResult(
                    status="HEAL_FAILED_HTTP",
                    requests_made=requests_made,
                    retry_429_count=retry_429_count,
                    bars=tuple(collected_bars[t] for t in sorted(collected_bars)),
                    integrity_failures=tuple(failures),
                    detail=f"HTTP {resp.status_code} during read-only heal",
                )

            data = resp.json()
            raw_bars = data.get("bars") if isinstance(data, dict) else None
            if not isinstance(raw_bars, list):
                return HealResult(
                    status="HEAL_FAILED_PAYLOAD",
                    requests_made=requests_made,
                    retry_429_count=retry_429_count,
                    bars=tuple(collected_bars[t] for t in sorted(collected_bars)),
                    integrity_failures=tuple(failures),
                    detail="Missing 'bars' list in response",
                )

            if not raw_bars:
                break

            page_min: int | None = None
            for raw_item in raw_bars:
                if not isinstance(raw_item, dict):
                    continue
                parsed = parse_topstep_bar(raw_item)
                if "is_closed" not in parsed:
                    parsed["is_closed"] = True
                val = validate_ohlcv_bar(
                    parsed,
                    is_closed=bool(parsed["is_closed"]),
                    now_utc=now_anchor,
                )
                if not val.is_valid or val.bar is None:
                    failures.append(
                        BarIntegrityFailure(
                            bar_time=None,
                            issue_code=val.issue_code or "invalid_ohlcv",
                            issue_detail=val.issue_detail or "Invalid healed bar",
                            raw_payload=str(raw_item)[:512],
                        )
                    )
                    continue
                bar = val.bar
                page_min = bar.time if page_min is None else min(page_min, bar.time)
                if not bar.is_closed:
                    continue
                _, b_close = bucket_bounds(bar.time, tf, root_symbol=root_symbol)
                if b_close <= capture_horizon_utc:
                    collected_bars[bar.time] = bar

            if page_min is None or page_min <= start_ts:
                break
            if seen_min_ts is not None and page_min >= seen_min_ts:
                break
            if len(raw_bars) < page_limit:
                break
            seen_min_ts = page_min
            cursor_end = page_min - 1

        status = "HEAL_COMPLETE" if requests_made < max_requests or cursor_end <= start_ts else "HEAL_PARTIAL_MAX_REQUESTS"
        return HealResult(
            status=status,
            requests_made=requests_made,
            retry_429_count=retry_429_count,
            bars=tuple(collected_bars[t] for t in sorted(collected_bars)),
            integrity_failures=tuple(failures),
            detail="OK",
        )
    finally:
        if owns_client:
            client.close()


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def load_and_merge_staging_import(
    staging_path: Path,
    *,
    native_bars: Sequence[OHLCVBar],
    contract_id: str,
    timeframe: str,
    capture_horizon_utc: int,
    provider: str = "topstepx",
    live_mode: bool = False,
    probe_report_path: Path | None = None,
    rel_tol: float = 1e-6,
) -> StagingMergeResult:
    """Validate a read-only staging Parquet recovery file and merge non-destructively with native bars."""
    resolved_staging = Path(staging_path).resolve()
    if not resolved_staging.is_file():
        raise FileNotFoundError(f"Staging import Parquet file not found: {resolved_staging}")

    tf = normalize_timeframe(timeframe)
    root_symbol = validate_root_symbol(contract_id, None)
    staging_sha256 = _sha256_file(resolved_staging)

    probe_sha256: str | None = None
    if probe_report_path is not None:
        resolved_probe = Path(probe_report_path).resolve()
        if not resolved_probe.is_file():
            raise FileNotFoundError(f"Probe report not found: {resolved_probe}")
        probe_sha256 = _sha256_file(resolved_probe)

    table = pq.read_table(resolved_staging)
    default_closed = True if "is_closed" not in table.column_names else None
    staging_bars, failures, _, _ = validate_arrow_bars(
        table,
        timeframe=tf,
        root_symbol=root_symbol,
        capture_horizon_utc=capture_horizon_utc,
        default_is_closed=default_closed,
    )

    native_map = {b.time: b for b in native_bars if b.is_closed}
    merged_map = dict(native_map)
    healed_times: set[int] = set()
    overlap_count = 0
    overlap_mismatch_count = 0

    for s_bar in staging_bars:
        if s_bar.time in native_map:
            overlap_count += 1
            n_bar = native_map[s_bar.time]
            diffs = (
                abs(s_bar.open - n_bar.open),
                abs(s_bar.high - n_bar.high),
                abs(s_bar.low - n_bar.low),
                abs(s_bar.close - n_bar.close),
                abs(s_bar.volume - n_bar.volume),
            )
            if any(d > rel_tol for d in diffs):
                overlap_mismatch_count += 1
            # Native closed bar always takes precedence on overlap.
            continue
        merged_map[s_bar.time] = s_bar
        healed_times.add(s_bar.time)

    merged_sorted = tuple(merged_map[t] for t in sorted(merged_map))
    return StagingMergeResult(
        provider=provider.lower(),
        live_mode=live_mode,
        contract_id=contract_id.upper(),
        timeframe=tf,
        staging_path=resolved_staging,
        staging_sha256=staging_sha256,
        probe_report_sha256=probe_sha256,
        native_bar_count=len(native_map),
        staging_valid_bar_count=len(staging_bars),
        merged_bars=merged_sorted,
        healed_bar_times=frozenset(healed_times),
        overlap_count=overlap_count,
        overlap_mismatch_count=overlap_mismatch_count,
        integrity_failures=tuple(failures),
    )
