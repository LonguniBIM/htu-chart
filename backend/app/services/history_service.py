"""Paginated history backfill, quarantine, and cached read service (F04, F05, R04, R05)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
from collections.abc import Callable, Coroutine, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from app.config import Settings
from app.engine.instruments import StorageDatasetKey, validate_root_symbol
from app.engine.ohlcv import (
    DEFAULT_MAX_FUTURE_SKEW_SEC,
    DEFAULT_MIN_BAR_TIMESTAMP,
    MAX_QUERY_TIMESTAMP,
    OHLCVBar,
    extract_raw_bar_timestamp,
    parse_topstep_bar,
    validate_ohlcv_bar,
    validate_query_timestamp,
)
from app.engine.session_calendar import (
    TOPSTEP_UNITS,
    bucket_bounds,
    bucket_open_utc,
    first_bucket_open_at_or_after,
    get_session_schedule,
    has_open_session_in_range,
    is_bar_closed,
    latest_closed_bucket_end_utc,
    normalize_timeframe,
    pad_open_1d_rest_end_ts,
    resolve_resample_source,
    session_trading_date,
)
from app.security import redact_secrets
from app.storage.executor_arbiter import (
    PriorityClass,
    _SharedExecutorArbiter,
    run_in_arbiter,
    with_offload_class,
)
from app.storage.parquet_store import ParquetStore, validate_resample_path
from app.storage.sqlite_store import QualityIssueInput, SqliteStore
from app.topstep.errors import TopstepAuthError
from app.topstep.rest_client import PaginatedBarsResult, TopstepRestClient

_SQLITE_INT64_MIN = -(2**63)
_SQLITE_INT64_MAX = 2**63 - 1
_VALIDATE_STOP_CHECK_INTERVAL = 512


_UTC_MIDNIGHT_ELIGIBLE_ROOTS: frozenset[str] = frozenset(
    {"MES", "MNQ", "MYM", "6E", "6B", "6A"}
)


def _is_utc_midnight_1d_normalization_eligible(
    *,
    provider: str,
    live_mode: bool | None,
    eff_root: str | None,
) -> bool:
    return (
        provider == "topstepx"
        and live_mode is False
        and eff_root is not None
        and eff_root.strip().upper() in _UTC_MIDNIGHT_ELIGIBLE_ROOTS
    )


class _BackfillAbortedError(RuntimeError):
    """Internal signal that offloaded backfill validation aborted on stop_event."""


def _check_backfill_stop(stop_event: threading.Event | None) -> None:
    if stop_event is not None and stop_event.is_set():
        raise asyncio.CancelledError("History backfill cancelled by stop_event")


async def _await_thread_joined[T](
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
) -> T:
    """Await a to_thread-backed call and shield-join the worker thread on cancellation."""
    task = asyncio.create_task(coro_factory())
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            with contextlib.suppress(BaseException):
                await asyncio.shield(task)
        raise


@dataclass(frozen=True)
class HistoryQueryResult:
    """Normalized bars and quality metadata returned by HistoryBackfillService."""

    key: StorageDatasetKey
    timeframe: str
    root_symbol: str | None
    bars: list[OHLCVBar]
    is_complete: bool
    truncated: bool
    provider_gap: bool
    quarantined_count: int
    upstream_requests: int


class HistoryBackfillService:
    """Coordinates coverage checks, paginated TopstepX backfill, quarantine, and Parquet reads."""

    def __init__(
        self,
        settings: Settings,
        rest_client: TopstepRestClient,
        parquet_store: ParquetStore,
        sqlite_store: SqliteStore,
        *,
        arbiter: _SharedExecutorArbiter | None = None,
    ) -> None:
        self._settings = settings
        self._rest = rest_client
        self._parquet = parquet_store
        self._sqlite = sqlite_store
        self._arbiter = arbiter

    def _redact(self, text: str, extra_secrets: Iterable[str] = ()) -> str:
        raw_extra = (
            *extra_secrets,
            *self._rest.active_redaction_secrets(),
            self._settings.topstepx_api_key,
            self._settings.app_password_hash,
            self._settings.app_session_secret,
        )
        extra = tuple(
            sorted(
                dict.fromkeys(
                    variant
                    for secret in raw_extra
                    if secret
                    for variant in (secret, json.dumps(secret)[1:-1])
                ),
                key=len,
                reverse=True,
            )
        )
        return redact_secrets(text, extra)

    def _validate_and_quarantine(
        self,
        page_result: PaginatedBarsResult,
        *,
        source_tf: str,
        eff_now: int,
        eff_root: str | None,
        interval_start: int,
        interval_end: int,
        provider: str = "topstepx",
        live_mode: bool | None = None,
        redaction_secrets: Iterable[str] = (),
        stop_event: threading.Event | None = None,
    ) -> tuple[list[OHLCVBar], list[QualityIssueInput]]:
        valid_bars: list[OHLCVBar] = []
        issues: list[QualityIssueInput] = []
        max_valid_ts = eff_now + DEFAULT_MAX_FUTURE_SKEW_SEC
        valid_window_start = bucket_open_utc(interval_start, source_tf)
        open_1d_start: int | None = None
        open_1d_end: int | None = None
        if source_tf == "1d":
            cand_start, cand_end = bucket_bounds(eff_now, "1d", root_symbol=eff_root)
            if not is_bar_closed(cand_start, "1d", eff_now, root_symbol=eff_root):
                open_1d_start = cand_start
                open_1d_end = cand_end

        seen_1d_by_open: dict[int, tuple[OHLCVBar, Any]] = {}
        conflicted_1d_opens: set[int] = set()
        midnight_1d_eligible = (
            source_tf == "1d"
            and _is_utc_midnight_1d_normalization_eligible(
                provider=provider,
                live_mode=live_mode,
                eff_root=eff_root,
            )
        )

        def _append_unaligned_issue(
            raw_bar: Any,
            bar_ts_val: int | None,
            detail_msg: str,
        ) -> None:
            safe_ts = (
                bar_ts_val
                if bar_ts_val is not None and _SQLITE_INT64_MIN <= bar_ts_val <= _SQLITE_INT64_MAX
                else None
            )
            issues.append(
                QualityIssueInput(
                    bar_time=safe_ts,
                    interval_start=interval_start,
                    interval_end=interval_end,
                    issue_code="unaligned_bar_timestamp",
                    detail=self._redact(detail_msg, redaction_secrets),
                    raw_payload=self._redact(
                        json.dumps(raw_bar, default=str),
                        redaction_secrets,
                    )[:2048],
                )
            )

        for idx, raw in enumerate(page_result.raw_bars):
            if (
                stop_event is not None
                and idx % _VALIDATE_STOP_CHECK_INTERVAL == 0
                and stop_event.is_set()
            ):
                raise _BackfillAbortedError("History validation aborted by stop_event")
            if not isinstance(raw, Mapping):
                val = validate_ohlcv_bar(raw, is_closed=False, now_utc=eff_now)
                issues.append(
                    QualityIssueInput(
                        bar_time=None,
                        interval_start=interval_start,
                        interval_end=interval_end,
                        issue_code=val.issue_code or "invalid_record",
                        detail=self._redact(
                            val.issue_detail or "Non-mapping OHLCV bar record",
                            redaction_secrets,
                        ),
                        raw_payload=self._redact(
                            json.dumps(raw, default=str),
                            redaction_secrets,
                        )[:2048],
                    )
                )
                continue

            parsed = parse_topstep_bar(raw)
            bar_ts = extract_raw_bar_timestamp(parsed)
            in_bounds_ts = (
                isinstance(bar_ts, int)
                and not isinstance(bar_ts, bool)
                and DEFAULT_MIN_BAR_TIMESTAMP <= bar_ts <= max_valid_ts
            )
            if (
                open_1d_start is not None
                and open_1d_end is not None
                and isinstance(bar_ts, int)
                and not isinstance(bar_ts, bool)
                and DEFAULT_MIN_BAR_TIMESTAMP <= bar_ts
                and open_1d_start <= bar_ts < open_1d_end
                and (
                    (bar_ts == open_1d_start and bar_ts <= max_valid_ts)
                    or (
                        midnight_1d_eligible
                        and bar_ts % 86400 == 0
                        and bucket_open_utc(bar_ts, "1d") == open_1d_start
                        and open_1d_start <= max_valid_ts
                    )
                )
            ):
                td_open = session_trading_date(open_1d_start)
                if get_session_schedule(td_open, root_symbol=eff_root).close_utc is None:
                    _append_unaligned_issue(
                        raw,
                        bar_ts,
                        f"Forming 1d bar {bar_ts} falls on closed Globex date {td_open}",
                    )
                    continue
                parsed_for_val = dict(parsed)
                parsed_for_val["time"] = open_1d_start
                bar_closed = False
            elif source_tf == "1d" and in_bounds_ts and bar_ts is not None:
                is_already_aligned = bar_ts == bucket_open_utc(bar_ts, "1d")
                is_eligible_midnight = midnight_1d_eligible and (bar_ts % 86400 == 0)
                if is_already_aligned or is_eligible_midnight:
                    norm_open = bucket_open_utc(bar_ts, "1d")
                    td = session_trading_date(norm_open)
                    sched = get_session_schedule(td, root_symbol=eff_root)
                    if sched.close_utc is None:
                        _append_unaligned_issue(
                            raw,
                            bar_ts,
                            f"1d bar timestamp {bar_ts} falls on closed Globex date {td}",
                        )
                        continue
                    parsed_for_val = dict(parsed)
                    parsed_for_val["time"] = norm_open
                    bar_closed = is_bar_closed(
                        norm_open, "1d", eff_now, root_symbol=eff_root
                    )
                else:
                    parsed_for_val = parsed
                    bar_closed = is_bar_closed(bar_ts, source_tf, eff_now, root_symbol=eff_root)
            else:
                parsed_for_val = parsed
                if in_bounds_ts and bar_ts is not None:
                    bar_closed = is_bar_closed(bar_ts, source_tf, eff_now, root_symbol=eff_root)
                else:
                    bar_closed = False

            val = validate_ohlcv_bar(parsed_for_val, is_closed=bar_closed, now_utc=eff_now)
            if val.is_valid and val.bar is not None:
                if val.bar.time != bucket_open_utc(val.bar.time, source_tf):
                    _append_unaligned_issue(
                        raw,
                        val.bar.time,
                        f"History bar timestamp {val.bar.time} not aligned to {source_tf}",
                    )
                elif val.bar.time < valid_window_start or val.bar.time > interval_end:
                    safe_bar_time = (
                        val.bar.time
                        if _SQLITE_INT64_MIN <= val.bar.time <= _SQLITE_INT64_MAX
                        else None
                    )
                    detail = self._redact(
                        f"Bar timestamp {val.bar.time} outside "
                        f"[{valid_window_start}, {interval_end})",
                        redaction_secrets,
                    )
                    issues.append(
                        QualityIssueInput(
                            bar_time=safe_bar_time,
                            interval_start=interval_start,
                            interval_end=interval_end,
                            issue_code="out_of_window_timestamp",
                            detail=detail,
                            raw_payload=self._redact(
                                json.dumps(raw, default=str),
                                redaction_secrets,
                            )[:2048],
                        )
                    )
                elif val.bar.time == interval_end:
                    # TopstepX retrieveBars endTime is inclusive; drop exact right-edge bar
                    # from valid_bars so [a, b) never overwrites bar b owned by [b, c).
                    continue
                elif source_tf == "1d":
                    norm_open = val.bar.time
                    if norm_open in conflicted_1d_opens:
                        _append_unaligned_issue(
                            raw,
                            norm_open,
                            f"Conflicted 1d bar timestamp {norm_open} persistently quarantined",
                        )
                        continue
                    prior_entry = seen_1d_by_open.get(norm_open)
                    if prior_entry is not None:
                        prev_bar, prev_raw = prior_entry
                        if prev_bar == val.bar:
                            continue
                        conflicted_1d_opens.add(norm_open)
                        valid_bars = [b for b in valid_bars if b.time != norm_open]
                        _append_unaligned_issue(
                            prev_raw,
                            norm_open,
                            f"Conflicting 1d payload at {norm_open} (prior bar quarantined)",
                        )
                        _append_unaligned_issue(
                            raw,
                            norm_open,
                            f"Conflicting 1d payload at {norm_open} (incoming bar quarantined)",
                        )
                        continue
                    seen_1d_by_open[norm_open] = (val.bar, raw)
                    valid_bars.append(val.bar)
                else:
                    valid_bars.append(val.bar)
            else:
                safe_bar_time = (
                    bar_ts
                    if bar_ts is not None and _SQLITE_INT64_MIN <= bar_ts <= _SQLITE_INT64_MAX
                    else None
                )
                issues.append(
                    QualityIssueInput(
                        bar_time=safe_bar_time,
                        interval_start=interval_start,
                        interval_end=interval_end,
                        issue_code=val.issue_code or "invalid_ohlcv",
                        detail=self._redact(
                            val.issue_detail or "OHLCV validation failed",
                            redaction_secrets,
                        ),
                        raw_payload=self._redact(
                            json.dumps(raw, default=str),
                            redaction_secrets,
                        )[:2048],
                    )
                )

        return valid_bars, issues

    async def _validate_and_quarantine_offloop(
        self,
        page_result: PaginatedBarsResult,
        *,
        source_tf: str,
        eff_now: int,
        eff_root: str | None,
        interval_start: int,
        interval_end: int,
        provider: str = "topstepx",
        live_mode: bool | None = None,
        redaction_secrets: Iterable[str] = (),
        stop_event: threading.Event | None = None,
    ) -> tuple[list[OHLCVBar], list[QualityIssueInput]]:
        try:
            return await _await_thread_joined(
                lambda: run_in_arbiter(
                    self._validate_and_quarantine,
                    page_result,
                    source_tf=source_tf,
                    eff_now=eff_now,
                    eff_root=eff_root,
                    interval_start=interval_start,
                    interval_end=interval_end,
                    provider=provider,
                    live_mode=live_mode,
                    redaction_secrets=redaction_secrets,
                    stop_event=stop_event,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P2,
                )
            )
        except _BackfillAbortedError as exc:
            raise asyncio.CancelledError("History validation aborted") from exc

    async def sync_and_read_bars(
        self,
        *,
        contract_id: str,
        live: bool,
        timeframe: str,
        start_ts: int,
        end_ts: int,
        include_partial: bool = False,
        limit: int | None = None,
        resample_from: str | None = None,
        root_symbol: str | None = None,
        now_utc: int | None = None,
        allow_upstream: bool = True,
        stop_event: threading.Event | None = None,
    ) -> HistoryQueryResult:
        """Backfill missing closed intervals, preserve provisional tail, and read bars."""
        with with_offload_class(PriorityClass.P2):
            return await self._sync_and_read_bars_impl(
                contract_id=contract_id,
                live=live,
                timeframe=timeframe,
                start_ts=start_ts,
                end_ts=end_ts,
                include_partial=include_partial,
                limit=limit,
                resample_from=resample_from,
                root_symbol=root_symbol,
                now_utc=now_utc,
                allow_upstream=allow_upstream,
                stop_event=stop_event,
            )

    async def _sync_and_read_bars_impl(
        self,
        *,
        contract_id: str,
        live: bool,
        timeframe: str,
        start_ts: int,
        end_ts: int,
        include_partial: bool = False,
        limit: int | None = None,
        resample_from: str | None = None,
        root_symbol: str | None = None,
        now_utc: int | None = None,
        allow_upstream: bool = True,
        stop_event: threading.Event | None = None,
    ) -> HistoryQueryResult:
        _check_backfill_stop(stop_event)
        validate_query_timestamp(start_ts, "start_ts")
        validate_query_timestamp(end_ts, "end_ts")
        if start_ts >= end_ts:
            raise ValueError(f"start_ts ({start_ts}) must be strictly less than end_ts ({end_ts})")

        tf = normalize_timeframe(timeframe)
        eff_resample_from = resample_from
        if not eff_resample_from and tf not in TOPSTEP_UNITS:
            eff_resample_from = resolve_resample_source(tf)
        source_tf = normalize_timeframe(eff_resample_from) if eff_resample_from else tf
        is_resampled = bool(eff_resample_from and source_tf != tf)
        if eff_resample_from:
            validate_resample_path(source_tf, tf)

        source_key = StorageDatasetKey("topstepx", bool(live), contract_id, source_tf)
        dataset_meta = await _await_thread_joined(
            lambda: self._sqlite.get_dataset_metadata(source_key)
        )
        _check_backfill_stop(stop_event)
        stored_root = dataset_meta["root_symbol"] if dataset_meta else None
        eff_root = validate_root_symbol(
            contract_id,
            root_symbol,
            stored_root_symbol=stored_root,
        )

        fetch_start = bucket_open_utc(start_ts, tf) if is_resampled else start_ts
        fetch_end = min(
            MAX_QUERY_TIMESTAMP,
            bucket_bounds(end_ts, tf, root_symbol=eff_root)[1],
        )

        eff_now = now_utc if now_utc is not None else int(datetime.now(UTC).timestamp())
        closed_horizon = min(
            fetch_end,
            latest_closed_bucket_end_utc(eff_now, source_tf, root_symbol=eff_root),
        )

        missing_closed = (
            await _await_thread_joined(
                lambda: self._sqlite.compute_missing_ranges(
                    source_key, fetch_start, closed_horizon
                )
            )
            if closed_horizon > fetch_start
            else []
        )
        _check_backfill_stop(stop_event)
        need_live_tail = bool(include_partial and fetch_end > closed_horizon)

        if (missing_closed or need_live_tail) and not allow_upstream:
            raise TopstepAuthError("TopstepX is not connected")

        any_truncated = False
        any_provider_gap = False
        total_quarantined = 0
        upstream_requests = 0

        with self._rest.redaction_scope() as redaction_scope:
            for r_start, r_end in missing_closed:
                _check_backfill_stop(stop_event)
                # Step 0 (Rule B): claim durable repair fence BEFORE REST fetch,
                # aligned to valid_window_start so no bar before fence_start is written.
                fence_start = min(r_start, bucket_open_utc(r_start, source_tf))
                self._sqlite.claim_active_repair(source_key)
                fence_seq: int | None = None
                try:
                    fence_seq = await _await_thread_joined(
                        lambda f_s=fence_start, r_e=r_end: self._sqlite.begin_paired_repair(
                            source_key, f_s, r_e
                        )
                    )
                    self._sqlite.register_active_repair_fence(fence_seq)
                    req_end = pad_open_1d_rest_end_ts(
                        source_tf,
                        r_start,
                        r_end,
                        eff_now,
                        root_symbol=eff_root,
                    )
                    page_res = await self._rest.retrieve_bars_paginated(
                        contract_id=contract_id,
                        live=bool(live),
                        timeframe=source_tf,
                        start_ts=r_start,
                        end_ts=req_end,
                        include_partial_bar=bool(include_partial and r_end == fetch_end),
                        root_symbol=eff_root,
                    )
                    upstream_requests += page_res.pages_fetched
                    _check_backfill_stop(stop_event)
                    valid_bars, issues = await self._validate_and_quarantine_offloop(
                        page_res,
                        source_tf=source_tf,
                        eff_now=eff_now,
                        eff_root=eff_root,
                        interval_start=r_start,
                        interval_end=req_end,
                        provider=source_key.provider,
                        live_mode=source_key.live_mode,
                        redaction_secrets=redaction_scope.secrets(),
                        stop_event=stop_event,
                    )
                    valid_bars = [b for b in valid_bars if fence_start <= b.time < r_end]

                    _check_backfill_stop(stop_event)
                    q_count = len(issues)
                    total_quarantined += q_count
                    if page_res.truncated:
                        any_truncated = True
                    if page_res.provider_gap:
                        any_provider_gap = True

                    if q_count > 0:
                        async def _quarantine_write(
                            vb: list[OHLCVBar] = valid_bars,
                        ) -> Any:
                            return await self._parquet.upsert_bars(
                                source_key,
                                vb,
                                root_symbol=eff_root,
                                now_utc=eff_now,
                            )

                        def _run_quarantine(
                            f_s: int = fence_start,
                            r_e: int = r_end,
                            qc: int = q_count,
                            pr: Any = page_res,
                            seq: int = fence_seq,
                            pw: Any = _quarantine_write,
                        ) -> Any:
                            return self._sqlite.commit_quarantine_rule_a(
                                source_key,
                                f_s,
                                r_e,
                                quarantined_count=qc,
                                truncated=pr.truncated,
                                provider_gap=pr.provider_gap,
                                if_not_superseded_since=seq,
                                parquet_write=pw,
                            )

                        q_fence_seq = await _await_thread_joined(_run_quarantine)
                        if q_fence_seq > 0:
                            await _await_thread_joined(
                                lambda issues=issues: self._sqlite.record_quality_issues(
                                    source_key, issues
                                )
                            )
                    else:
                        async def _repair_write(
                            vb: list[OHLCVBar] = valid_bars,
                        ) -> Any:
                            return await self._parquet.upsert_bars(
                                source_key,
                                vb,
                                root_symbol=eff_root,
                                now_utc=eff_now,
                            )

                        if page_res.truncated:
                            earliest_valid_ts = (
                                min(b.time for b in valid_bars) if valid_bars else None
                            )
                            if (
                                earliest_valid_ts is not None
                                and fence_start < earliest_valid_ts < r_end
                                and not page_res.provider_gap
                            ):
                                def _commit_partial(
                                    f_s: int = fence_start,
                                    r_e: int = r_end,
                                    seq: int = fence_seq,
                                    pw: Any = _repair_write,
                                    pcs: int = earliest_valid_ts,
                                ) -> Any:
                                    return self._sqlite.commit_paired_repair(
                                        source_key,
                                        f_s,
                                        r_e,
                                        fence_seq=seq,
                                        parquet_write=pw,
                                        partial_complete_start=pcs,
                                    )

                                await _await_thread_joined(_commit_partial)
                            else:
                                def _commit_truncated(
                                    f_s: int = fence_start,
                                    r_e: int = r_end,
                                    seq: int = fence_seq,
                                    pw: Any = _repair_write,
                                    pr: Any = page_res,
                                ) -> Any:
                                    return self._sqlite.commit_paired_repair(
                                        source_key,
                                        f_s,
                                        r_e,
                                        fence_seq=seq,
                                        parquet_write=pw,
                                        terminal_status="TRUNCATED",
                                        truncated=True,
                                        provider_gap=pr.provider_gap,
                                    )

                                await _await_thread_joined(_commit_truncated)
                        elif page_res.provider_gap:
                            await _await_thread_joined(
                                lambda f_s=fence_start,
                                r_e=r_end,
                                seq=fence_seq,
                                pw=_repair_write: (
                                    self._sqlite.commit_paired_repair(
                                        source_key,
                                        f_s,
                                        r_e,
                                        fence_seq=seq,
                                        parquet_write=pw,
                                        terminal_status="PROVIDER_GAP",
                                        provider_gap=True,
                                    )
                                )
                            )
                        else:
                            first_open = first_bucket_open_at_or_after(r_start, source_tf)
                            window_start = bucket_open_utc(r_start, source_tf)
                            has_in_range_bar = any(
                                window_start <= b.time < r_end for b in valid_bars
                            )
                            expects_in_range_bar = (
                                first_open < r_end
                                and has_open_session_in_range(
                                    first_open, r_end, root_symbol=eff_root
                                )
                            )
                            if not has_in_range_bar and expects_in_range_bar:
                                any_provider_gap = True

                                def _commit_gap(
                                    f_s: int = fence_start,
                                    r_e: int = r_end,
                                    seq: int = fence_seq,
                                    pw: Any = _repair_write,
                                ) -> Any:
                                    return self._sqlite.commit_paired_repair(
                                        source_key,
                                        f_s,
                                        r_e,
                                        fence_seq=seq,
                                        parquet_write=pw,
                                        terminal_status="PROVIDER_GAP",
                                        provider_gap=True,
                                    )

                                await _await_thread_joined(_commit_gap)
                            else:
                                def _commit_complete(
                                    f_s: int = fence_start,
                                    r_e: int = r_end,
                                    seq: int = fence_seq,
                                    pw: Any = _repair_write,
                                ) -> Any:
                                    return self._sqlite.commit_paired_repair(
                                        source_key,
                                        f_s,
                                        r_e,
                                        fence_seq=seq,
                                        parquet_write=pw,
                                    )

                                await _await_thread_joined(_commit_complete)
                finally:
                    self._sqlite.release_active_repair(source_key, fence_seq)

            tail_truncated = False
            tail_provider_gap = False
            tail_quarantined = 0
            if need_live_tail:
                _check_backfill_stop(stop_event)
                tail_start = max(fetch_start, closed_horizon)
                tail_res = await self._rest.retrieve_bars_paginated(
                    contract_id=contract_id,
                    live=bool(live),
                    timeframe=source_tf,
                    start_ts=tail_start,
                    end_ts=fetch_end,
                    include_partial_bar=True,
                    root_symbol=eff_root,
                )
                upstream_requests += tail_res.pages_fetched
                _check_backfill_stop(stop_event)
                valid_tail, tail_issues = await self._validate_and_quarantine_offloop(
                    tail_res,
                    source_tf=source_tf,
                    eff_now=eff_now,
                    eff_root=eff_root,
                    interval_start=tail_start,
                    interval_end=fetch_end,
                    provider=source_key.provider,
                    live_mode=source_key.live_mode,
                    redaction_secrets=redaction_scope.secrets(),
                    stop_event=stop_event,
                )
                _check_backfill_stop(stop_event)
                if tail_issues:
                    async def _tail_quarantine_write(
                        vt: list[OHLCVBar] = valid_tail,
                    ) -> Any:
                        return await self._parquet.upsert_bars(
                            source_key,
                            vt,
                            root_symbol=eff_root,
                            now_utc=eff_now,
                        )

                    await _await_thread_joined(
                        lambda tail_issues=tail_issues: self._sqlite.record_quality_issues(
                            source_key, tail_issues
                        )
                    )
                    def _run_tail_quarantine(ts: int = tail_start) -> Any:
                        return self._sqlite.commit_quarantine_rule_a(
                            source_key,
                            ts,
                            fetch_end,
                            quarantined_count=len(tail_issues),
                            truncated=tail_res.truncated,
                            provider_gap=tail_res.provider_gap,
                            parquet_write=_tail_quarantine_write,
                        )

                    await _await_thread_joined(_run_tail_quarantine)
                else:
                    await _await_thread_joined(
                        lambda valid_tail=valid_tail: self._parquet.upsert_bars(
                            source_key,
                            valid_tail,
                            root_symbol=eff_root,
                            now_utc=eff_now,
                        )
                    )

                tail_quarantined = len(tail_issues)
                tail_truncated = tail_res.truncated
                tail_provider_gap = tail_res.provider_gap
                total_quarantined += tail_quarantined
                any_truncated = any_truncated or tail_truncated
                any_provider_gap = any_provider_gap or tail_provider_gap

            _check_backfill_stop(stop_event)
            resample_issues = []
            if is_resampled:
                resample_res = await _await_thread_joined(
                    lambda: self._parquet.resample_with_issues(
                        source_key,
                        tf,
                        start_ts=start_ts,
                        end_ts=end_ts,
                        include_provisional=include_partial,
                        now_utc=eff_now,
                        root_symbol=eff_root,
                        limit=limit,
                    )
                )
                bars = resample_res.bars
                resample_issues = resample_res.issues
                if resample_issues:
                    target_key = StorageDatasetKey("topstepx", bool(live), contract_id, tf)
                    scope_secrets = redaction_scope.secrets()
                    resamp_q_inputs = [
                        QualityIssueInput(
                            bar_time=issue.bar_time,
                            interval_start=issue.interval_start,
                            interval_end=issue.interval_end,
                            issue_code=issue.issue_code,
                            detail=self._redact(issue.detail, scope_secrets),
                            raw_payload=self._redact(issue.raw_payload, scope_secrets)[:2048],
                        )
                        for issue in resample_issues
                    ]
                    await _await_thread_joined(
                        lambda target_key=target_key, resamp_q_inputs=resamp_q_inputs: (
                            self._sqlite.record_quality_issues(
                                target_key,
                                resamp_q_inputs,
                                deduplicate=True,
                            )
                        )
                    )
                    for issue in resample_issues:
                        await _await_thread_joined(
                            lambda target_key=target_key, issue=issue: (
                                self._sqlite.commit_quarantine_rule_a(
                                    target_key,
                                    issue.interval_start,
                                    issue.interval_end,
                                    quarantined_count=1,
                                )
                            )
                        )
                    total_quarantined += len(resample_issues)
            else:
                bars = await _await_thread_joined(
                    lambda: self._parquet.read_bars(
                        source_key,
                        start_ts=start_ts,
                        end_ts=end_ts,
                        include_provisional=include_partial,
                        limit=limit,
                    )
                )

        has_resample_issues = bool(resample_issues)
        if fetch_end <= closed_horizon:
            is_complete = (
                not has_resample_issues
                and await _await_thread_joined(
                    lambda: self._sqlite.is_interval_complete(source_key, fetch_start, fetch_end)
                )
            )
        else:
            is_complete = (
                not has_resample_issues
                and closed_horizon > fetch_start
                and await _await_thread_joined(
                    lambda: self._sqlite.is_interval_complete(
                        source_key, fetch_start, closed_horizon
                    )
                )
                and not tail_truncated
                and not tail_provider_gap
                and tail_quarantined == 0
            )

        return HistoryQueryResult(
            key=source_key,
            timeframe=tf,
            root_symbol=eff_root,
            bars=bars,
            is_complete=is_complete,
            truncated=any_truncated,
            provider_gap=any_provider_gap,
            quarantined_count=total_quarantined,
            upstream_requests=upstream_requests,
        )
