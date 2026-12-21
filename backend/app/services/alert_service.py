"""Durable alert outbox orchestration, F03 suppression guard, and Telegram worker (F07, R03)."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import math
import secrets
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from app.config import Settings
from app.engine.alert_engine import (
    AlertCandidate,
    AlertEngine,
    build_key_rotation_reminder_candidate,
    format_entry_alert_message,
    is_cme_weekend_window,
    normalize_candidate,
)
from app.engine.bar_aggregator import AggregatedBarEvent
from app.engine.bt7h import (
    BT7H_CALCULATION_VERSION,
    BT7HState,
    BT7HZone,
    eligible_bt7h_break_zones_for_ltf_bar,
    eligible_bt7h_zones_for_ltf_bar,
    step_bt7h_state,
)
from app.engine.bt7h_signals import (
    BT7H_STRATEGY_ID,
    DEFECTIVE_COVERAGE_STATUSES,
    BT7HBreakTiming,
    BT7HCaseType,
    bar_intersects_ranges,
    bt7h_direction_for_case,
    build_mtf_feature_snapshot,
    classify_bt7h_135m_break_case,
    classify_bt7h_135m_case,
    compute_bt7h_event_id,
    filter_clean_closed_bars,
    format_bt7h_telegram_message,
    format_bt7h_test_telegram_message,
    resample_complete_buckets,
)
from app.engine.instruments import (
    INSTRUMENTS,
    StorageDatasetKey,
    get_instrument_spec,
    infer_asset_class,
    infer_root_symbol,
)
from app.engine.ohlcv import OHLCVBar
from app.engine.session_calendar import (
    bucket_bounds,
    has_open_session_in_range,
    latest_closed_bucket_end_utc,
)
from app.notify.telegram import TelegramClient
from app.security import redact_secrets
from app.storage.parquet_store import ParquetStore
from app.storage.sqlite_store import (
    AlertOutboxRecord,
    AlertStatus,
    CoverageInterval,
    EnqueueAlertResult,
    SqliteStore,
)
from app.topstep.auth import TopstepAuthService

logger = logging.getLogger("topstep_chart.alert_service")


def _subtract_spans(
    spans: Sequence[tuple[int, int]],
    exclusions: Sequence[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Subtract excluded [start, end) spans from base [start, end) spans."""
    result = [(s, e) for s, e in spans if s < e]
    for ex_s, ex_e in exclusions:
        if ex_s >= ex_e:
            continue
        next_spans: list[tuple[int, int]] = []
        for cur_s, cur_e in result:
            if ex_e <= cur_s or ex_s >= cur_e:
                next_spans.append((cur_s, cur_e))
            else:
                if cur_s < ex_s:
                    next_spans.append((cur_s, ex_s))
                if ex_e < cur_e:
                    next_spans.append((ex_e, cur_e))
        result = next_spans
        if not result:
            break
    return result


def _coalesce_spans(spans: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sort and merge overlapping or adjacent [start, end) spans."""
    ordered = sorted((s, e) for s, e in spans if s < e)
    merged: list[tuple[int, int]] = []
    for s, e in ordered:
        if merged and s <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        else:
            merged.append((s, e))
    return merged


def _spans_cover(spans: Sequence[tuple[int, int]], start_ts: int, end_ts: int) -> bool:
    """Return True iff coalesced [s, e) spans fully cover [start_ts, end_ts)."""
    if start_ts >= end_ts:
        return False
    return any(s <= start_ts and end_ts <= e for s, e in spans)


def _filter_unresolved_pgap_spans(
    pgap_spans: Sequence[tuple[int, int]],
    complete_15m_spans: Sequence[tuple[int, int]],
    *,
    target_tf: str,
    root_symbol: str | None,
) -> list[tuple[int, int]]:
    """Keep PROVIDER_GAP sub-spans except inside target buckets fully covered by 15m COMPLETE."""
    valid_pgaps = [(g_s, g_e) for g_s, g_e in pgap_spans if g_s < g_e]
    if not valid_pgaps or not complete_15m_spans:
        return valid_pgaps
    coalesced_15m = _coalesce_spans(complete_15m_spans)
    if not coalesced_15m:
        return valid_pgaps
    unresolved: list[tuple[int, int]] = []
    for g_s, g_e in valid_pgaps:
        cursor = g_s
        while cursor < g_e:
            tb_s, tb_e = bucket_bounds(cursor, target_tf, root_symbol=root_symbol)
            if tb_e <= cursor:
                break
            seg_e = min(g_e, tb_e)
            if not _spans_cover(coalesced_15m, tb_s, tb_e):
                unresolved.append((cursor, seg_e))
            cursor = tb_e
    return _coalesce_spans(unresolved)


def _has_clean_complete_15m_coverage(
    cov_15m: Sequence[Any],
    start_ts: int,
    end_ts: int,
) -> tuple[bool, list[tuple[int, int]]]:
    """Verify 15m COMPLETE spans cover [start_ts, end_ts) with zero defective overlap."""
    if start_ts >= end_ts:
        return False, []
    defective_15m = [
        (c.start_ts, c.end_ts)
        for c in cov_15m
        if c.status in DEFECTIVE_COVERAGE_STATUSES
        and c.start_ts < end_ts
        and c.end_ts > start_ts
    ]
    if defective_15m:
        return False, defective_15m
    complete_15m = _coalesce_spans(
        [
            (c.start_ts, c.end_ts)
            for c in cov_15m
            if c.status == "COMPLETE" and c.start_ts < c.end_ts
        ]
    )
    uncovered = _subtract_spans([(start_ts, end_ts)], complete_15m)
    return not uncovered, defective_15m


class TelegramNotConfiguredError(RuntimeError):
    """Raised when a manual Telegram test alert is requested without bot configuration."""


@dataclass(frozen=True)
class DispatchCycleStats:
    """Counters summarizing one outbox dispatch pass."""

    expired: int = 0
    claimed: int = 0
    delivered: int = 0
    retried: int = 0
    failed: int = 0


def compute_scanner_405m_closed_corrupted(
    bars_405m: Sequence[OHLCVBar],
    trigger_close_utc: int,
    defective_405: Sequence[tuple[int, int]],
) -> bool:
    """Return True if closed 405m [bars[0].time, trigger_close_utc) intersects defective_405."""
    if bars_405m:
        return bar_intersects_ranges(
            bars_405m[0].time,
            trigger_close_utc,
            defective_405,
        )
    return any(start_ts < trigger_close_utc for start_ts, _ in defective_405)


class AlertService:
    """Coordinates AlertEngine, SQLite transactional outbox, TelegramClient, and key reminders."""

    def __init__(
        self,
        settings: Settings,
        engine: AlertEngine,
        sqlite_store: SqliteStore,
        telegram_client: TelegramClient,
        topstep_auth: TopstepAuthService,
        *,
        parquet_store: ParquetStore | None = None,
        on_scanner_toggled: Callable[[bool], Awaitable[Any] | Any] | None = None,
        is_live_alerts_allowed: Callable[[str], bool] | None = None,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self._settings = settings
        self._engine = engine
        self._sqlite = sqlite_store
        self._parquet = parquet_store
        self._telegram = telegram_client
        self._auth = topstep_auth
        self._on_scanner_toggled = on_scanner_toggled
        self._is_live_alerts_allowed = is_live_alerts_allowed
        self._clock = clock or (lambda: int(datetime.now(UTC).timestamp()))
        self._dispatch_lock = asyncio.Lock()
        self._in_flight_owners: dict[int, object] = {}
        self._wakeup = asyncio.Event()
        self._worker_task: asyncio.Task[None] | None = None
        self._desired_scanner_state: bool = self._engine.scanner_enabled
        self._scanner_toggle_seq: int = 0
        self._scanner_applied_seq: int = 0
        self._scanner_toggle_task: asyncio.Task[None] | None = None
        self._running = False
        self._last_error: str | None = None

    @property
    def engine(self) -> AlertEngine:
        """Underlying pure AlertEngine."""
        return self._engine

    @property
    def last_error(self) -> str | None:
        """Latest redacted alert processing/delivery error, if any."""
        return self._last_error

    def set_on_scanner_toggled(
        self,
        callback: Callable[[bool], Awaitable[Any] | Any] | None,
    ) -> None:
        """Register or replace an optional callback invoked when scanner state changes."""
        self._on_scanner_toggled = callback

    def set_live_alerts_check(
        self,
        callback: Callable[[str], bool] | None,
    ) -> None:
        """Register or replace an optional per-contract LIVE eligibility predicate."""
        self._is_live_alerts_allowed = callback

    async def _drain_scanner_toggle_loop(self) -> None:
        while self._scanner_applied_seq < self._scanner_toggle_seq:
            target_seq = self._scanner_toggle_seq
            target_state = self._desired_scanner_state
            cb = self._on_scanner_toggled
            if cb is not None:
                try:
                    res = cb(target_state)
                    if inspect.isawaitable(res):
                        await res
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._last_error = self._redact(str(exc))
                    logger.warning("Scanner toggle sync failed: %s", self._last_error)
            self._scanner_applied_seq = target_seq

    def _on_scanner_toggle_worker_done(self, task: asyncio.Task[None]) -> None:
        if task is self._scanner_toggle_task:
            self._scanner_toggle_task = None
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                self._last_error = self._redact(str(exc))
                logger.warning("Scanner toggle worker failed: %s", self._last_error)

    def set_scanner_enabled(self, enabled: bool) -> None:
        """Toggle live strategy scanner state with serialized downstream propagation."""
        eff_enabled = bool(enabled)
        self._engine.set_scanner_enabled(eff_enabled)
        self._desired_scanner_state = eff_enabled
        self._scanner_toggle_seq += 1
        if self._on_scanner_toggled is None:
            self._scanner_applied_seq = self._scanner_toggle_seq
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            res = self._on_scanner_toggled(eff_enabled)
            if inspect.iscoroutine(res):
                res.close()
            self._scanner_applied_seq = self._scanner_toggle_seq
            return
        if self._scanner_toggle_task is None or self._scanner_toggle_task.done():
            self._scanner_toggle_task = loop.create_task(
                self._drain_scanner_toggle_loop(),
                name="alert-scanner-toggle-sync",
            )
            self._scanner_toggle_task.add_done_callback(self._on_scanner_toggle_worker_done)

    def _redact(self, text: str) -> str:
        extra = (
            *self._auth.active_redaction_secrets(),
            self._settings.topstepx_api_key,
            self._settings.app_password_hash,
            self._settings.app_session_secret,
            self._settings.telegram_bot_token,
            self._settings.telegram_chat_id,
        )
        return self._telegram.redact_text(redact_secrets(text, extra))

    async def handle_bar_signal(
        self,
        event: AggregatedBarEvent,
        tag: str | None,
    ) -> list[EnqueueAlertResult]:
        """Evaluate a LiveFeedService bar signal with defense-in-depth F03 gating."""
        results: list[EnqueueAlertResult] = []
        try:
            candidates = self._engine.evaluate_bar_signal(event, tag)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = self._redact(str(exc))
            logger.warning("Alert signal evaluation failed: %s", self._last_error)
            return results

        # Defense-in-depth F03 guard: never enqueue non-LIVE or recovered historical signals.
        if tag is not None or event.is_recovered_historical:
            return []

        for candidate in candidates:
            try:
                res = await self.enqueue_candidate(candidate)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = self._redact(str(exc))
                logger.warning("Alert signal enqueue failed: %s", self._last_error)
                continue
            results.append(res)
            if res.inserted:
                self._wakeup.set()

        if (
            self._engine.scanner_enabled
            and event.timeframe == "135m"
            and event.bar.is_closed
            and self._parquet is not None
        ):
            try:
                bt7h_results = await self._evaluate_bt7h_135m_signal(event)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = self._redact(str(exc))
                logger.warning("BT_7H 135m alert evaluation failed: %s", self._last_error)
            else:
                for res in bt7h_results:
                    results.append(res)
                    if res.inserted:
                        self._wakeup.set()
        return results

    async def _bucket_intersects_defective_coverage(
        self,
        *,
        live_mode: bool,
        contract_id: str,
        start_ts: int,
        end_ts: int,
        timeframes: Sequence[str],
        root_symbol: str | None = None,
        bucket_tf: str = "135m",
    ) -> bool:
        key_15m = StorageDatasetKey("topstepx", live_mode, contract_id, "15m")
        tf_keys = {
            tf: StorageDatasetKey("topstepx", live_mode, contract_id, tf)
            for tf in timeframes
        }
        all_keys = list(dict.fromkeys([key_15m, *tf_keys.values()]))

        def _inspect_batch(
            batch: Mapping[StorageDatasetKey, list[CoverageInterval]],
        ) -> tuple[bool, bool]:
            has_non_15m_pgap = False
            for tf in timeframes:
                for cov in batch[tf_keys[tf]]:
                    if (
                        cov.status not in DEFECTIVE_COVERAGE_STATUSES
                        or cov.start_ts >= end_ts
                        or cov.end_ts <= start_ts
                    ):
                        continue
                    if cov.status in ("CORRUPTED", "TRUNCATED") or tf == "15m":
                        return True, False
                    has_non_15m_pgap = True
            return False, has_non_15m_pgap

        cov_batch = await self._sqlite.get_coverage_intervals_batch(all_keys)
        blocked_before, has_non_15m_pgap = _inspect_batch(cov_batch)
        if blocked_before:
            return True
        if not has_non_15m_pgap:
            return False

        ok_15m_before, _ = _has_clean_complete_15m_coverage(
            cov_batch[key_15m], start_ts, end_ts
        )
        if not ok_15m_before:
            return True

        eff_root = (
            root_symbol.strip().upper()
            if root_symbol and root_symbol.strip()
            else infer_root_symbol(contract_id)
        )
        if self._parquet is None or eff_root is None:
            return True

        raw_15m = await self._parquet.read_bars(key_15m, start_ts=start_ts, end_ts=end_ts)
        cov_batch_after = await self._sqlite.get_coverage_intervals_batch(all_keys)
        blocked_after, has_non_15m_pgap_after = _inspect_batch(cov_batch_after)
        if blocked_after:
            return True
        if not has_non_15m_pgap_after:
            return False

        ok_15m_after, defective_15m_after = _has_clean_complete_15m_coverage(
            cov_batch_after[key_15m], start_ts, end_ts
        )
        if not ok_15m_after:
            return True

        clean_15m = filter_clean_closed_bars(
            raw_15m,
            timeframe="15m",
            root_symbol=eff_root,
            horizon_close_utc=end_ts,
            defective_ranges=defective_15m_after,
        )
        resampled = resample_complete_buckets(
            clean_15m,
            source_tf="15m",
            target_tf=bucket_tf,
            root_symbol=eff_root,
            horizon_close_utc=end_ts,
        )
        return not any(b.time == start_ts for b in resampled)

    async def _read_clean_closed_bars(
        self,
        key: StorageDatasetKey,
        *,
        root_symbol: str,
        trigger_close_utc: int,
        limit: int | None = None,
    ) -> tuple[list[OHLCVBar], list[tuple[int, int]]]:
        if self._parquet is None:
            return [], []
        raw_bars = await self._parquet.read_bars(
            key,
            end_ts=trigger_close_utc,
            include_provisional=False,
            limit=limit,
        )
        cov_rows = await self._sqlite.get_coverage_intervals(key)
        defective_ranges = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_rows
            if cov.status in DEFECTIVE_COVERAGE_STATUSES
        ]
        clean = filter_clean_closed_bars(
            raw_bars,
            timeframe=key.timeframe,
            root_symbol=root_symbol,
            horizon_close_utc=trigger_close_utc,
            defective_ranges=defective_ranges,
        )
        return clean, defective_ranges

    async def _load_causal_tf_bars(
        self,
        *,
        contract_id: str,
        live_mode: bool,
        root_symbol: str,
        target_tf: str,
        trigger_close_utc: int,
        direct_limit: int | None = None,
        fallback_sources: Sequence[str] = ("1m", "5m", "15m"),
    ) -> tuple[list[OHLCVBar], dict[str, Any], list[tuple[int, int]]]:
        merged: dict[int, OHLCVBar] = {}
        flags: dict[str, Any] = {}
        key_target = StorageDatasetKey("topstepx", live_mode, contract_id, target_tf)
        raw_direct = (
            await self._parquet.read_bars(
                key_target,
                end_ts=trigger_close_utc,
                include_provisional=False,
                limit=direct_limit,
            )
            if self._parquet is not None
            else []
        )
        cov_target = await self._sqlite.get_coverage_intervals(key_target)
        hard_target_defective = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_target
            if cov.status in ("CORRUPTED", "TRUNCATED")
        ]
        pgap_target = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_target
            if cov.status == "PROVIDER_GAP"
        ]
        all_target_defective = hard_target_defective + pgap_target
        direct_bars = (
            filter_clean_closed_bars(
                raw_direct,
                timeframe=target_tf,
                root_symbol=root_symbol,
                horizon_close_utc=trigger_close_utc,
                defective_ranges=all_target_defective,
            )
            if raw_direct
            else []
        )

        if (
            pgap_target
            and target_tf in ("45m", "135m", "405m")
            and "15m" in fallback_sources
        ):
            key_15m = StorageDatasetKey("topstepx", live_mode, contract_id, "15m")
            cov_15m = await self._sqlite.get_coverage_intervals(key_15m)
            complete_15m = _coalesce_spans(
                [
                    (c.start_ts, c.end_ts)
                    for c in cov_15m
                    if c.status == "COMPLETE" and c.start_ts < c.end_ts
                ]
            )
            effective_target_defective = hard_target_defective + _filter_unresolved_pgap_spans(
                pgap_target,
                complete_15m,
                target_tf=target_tf,
                root_symbol=root_symbol,
            )
        else:
            effective_target_defective = all_target_defective

        if effective_target_defective:
            flags[f"defective_{target_tf}_coverage"] = True

        # Always merge lowest-to-highest fidelity complete buckets underneath direct bars so
        # historical/reconnect gaps in direct bars are healed without losing direct fidelity.
        protected_15m_times: set[int] = set()
        defective_15m_latest: list[tuple[int, int]] = []
        verified_15m_spans: list[tuple[int, int]] = []
        for src_tf in fallback_sources:
            key_src = StorageDatasetKey("topstepx", live_mode, contract_id, src_tf)
            src_bars, src_defective = await self._read_clean_closed_bars(
                key_src,
                root_symbol=root_symbol,
                trigger_close_utc=trigger_close_utc,
                limit=None,
            )
            if src_defective:
                flags[f"defective_{src_tf}_for_{target_tf}"] = True
            if src_tf == "15m":
                defective_15m_latest = list(src_defective)
            if not src_bars:
                if src_tf == "15m":
                    cov_15m_after = await self._sqlite.get_coverage_intervals(key_src)
                    defective_15m_after = [
                        (c.start_ts, c.end_ts)
                        for c in cov_15m_after
                        if c.status in DEFECTIVE_COVERAGE_STATUSES
                    ]
                    defective_15m_latest = defective_15m_after
                    if defective_15m_after:
                        flags[f"defective_15m_for_{target_tf}"] = True
                    if pgap_target and target_tf in ("45m", "135m", "405m"):
                        effective_target_defective = all_target_defective
                        if effective_target_defective:
                            flags[f"defective_{target_tf}_coverage"] = True
                continue
            defective_for_src = (
                effective_target_defective if src_tf == "15m" else all_target_defective
            )
            resampled = await asyncio.to_thread(
                resample_complete_buckets,
                src_bars,
                source_tf=src_tf,
                target_tf=target_tf,
                root_symbol=root_symbol,
                horizon_close_utc=trigger_close_utc,
                defective_target_ranges=defective_for_src,
            )
            complete_15m_spans: list[tuple[int, int]] = []
            if src_tf == "15m":
                cov_15m_after = await self._sqlite.get_coverage_intervals(key_src)
                defective_15m_after = [
                    (c.start_ts, c.end_ts)
                    for c in cov_15m_after
                    if c.status in DEFECTIVE_COVERAGE_STATUSES
                ]
                defective_15m_latest = defective_15m_after
                complete_15m_spans = _coalesce_spans(
                    [
                        (c.start_ts, c.end_ts)
                        for c in cov_15m_after
                        if c.status == "COMPLETE" and c.start_ts < c.end_ts
                    ]
                )
                if defective_15m_after:
                    flags[f"defective_15m_for_{target_tf}"] = True
                if pgap_target and target_tf in ("45m", "135m", "405m"):
                    effective_target_defective = (
                        hard_target_defective
                        + _filter_unresolved_pgap_spans(
                            pgap_target,
                            complete_15m_spans,
                            target_tf=target_tf,
                            root_symbol=root_symbol,
                        )
                    )
                if resampled:
                    resampled = filter_clean_closed_bars(
                        resampled,
                        timeframe=target_tf,
                        root_symbol=root_symbol,
                        horizon_close_utc=trigger_close_utc,
                        defective_ranges=defective_15m_after + effective_target_defective,
                    )
            for bar in resampled:
                merged[bar.time] = bar
                if src_tf == "15m" and complete_15m_spans:
                    _, b_end = bucket_bounds(bar.time, target_tf, root_symbol=root_symbol)
                    if _spans_cover(complete_15m_spans, bar.time, b_end):
                        protected_15m_times.add(bar.time)
                        verified_15m_spans.append((bar.time, b_end))

        has_15m_fallback = "15m" in fallback_sources
        if has_15m_fallback:
            key_15m = StorageDatasetKey("topstepx", live_mode, contract_id, "15m")
            cov_batch = await self._sqlite.get_coverage_intervals_batch([key_target, key_15m])
            cov_target_after = cov_batch[key_target]
            cov_15m_final = cov_batch[key_15m]
            defective_15m_latest = [
                (c.start_ts, c.end_ts)
                for c in cov_15m_final
                if c.status in DEFECTIVE_COVERAGE_STATUSES
            ]
            complete_15m_final = _coalesce_spans(
                [
                    (c.start_ts, c.end_ts)
                    for c in cov_15m_final
                    if c.status == "COMPLETE" and c.start_ts < c.end_ts
                ]
            )
            if defective_15m_latest:
                flags[f"defective_15m_for_{target_tf}"] = True
            narrowed_verified: list[tuple[int, int]] = []
            narrowed_protected: set[int] = set()
            for b_s, b_e in verified_15m_spans:
                if _spans_cover(complete_15m_final, b_s, b_e) and not bar_intersects_ranges(
                    b_s, b_e, defective_15m_latest
                ):
                    narrowed_verified.append((b_s, b_e))
                    narrowed_protected.add(b_s)
            verified_15m_spans = narrowed_verified
            protected_15m_times = narrowed_protected
        else:
            cov_target_after = await self._sqlite.get_coverage_intervals(key_target)
        hard_target_after = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_target_after
            if cov.status in ("CORRUPTED", "TRUNCATED")
        ]
        pgap_target_after = [
            (cov.start_ts, cov.end_ts)
            for cov in cov_target_after
            if cov.status == "PROVIDER_GAP"
        ]
        all_target_defective_after = hard_target_after + pgap_target_after
        complete_target_after = _coalesce_spans(
            [
                (cov.start_ts, cov.end_ts)
                for cov in cov_target_after
                if cov.status == "COMPLETE" and cov.start_ts < cov.end_ts
            ]
        )
        if (
            pgap_target_after
            and target_tf in ("45m", "135m", "405m")
            and has_15m_fallback
        ):
            effective_target_defective = (
                hard_target_after
                + _filter_unresolved_pgap_spans(
                    pgap_target_after,
                    verified_15m_spans,
                    target_tf=target_tf,
                    root_symbol=root_symbol,
                )
            )
        else:
            effective_target_defective = all_target_defective_after

        if effective_target_defective:
            flags[f"defective_{target_tf}_coverage"] = True
        else:
            flags.pop(f"defective_{target_tf}_coverage", None)

        if merged:
            filtered_merged = filter_clean_closed_bars(
                list(merged.values()),
                timeframe=target_tf,
                root_symbol=root_symbol,
                horizon_close_utc=trigger_close_utc,
                defective_ranges=effective_target_defective + defective_15m_latest,
            )
            merged = {b.time: b for b in filtered_merged}

        if direct_bars:
            direct_bars = filter_clean_closed_bars(
                direct_bars,
                timeframe=target_tf,
                root_symbol=root_symbol,
                horizon_close_utc=trigger_close_utc,
                defective_ranges=all_target_defective_after,
            )

        for bar in direct_bars:
            _, b_end = bucket_bounds(bar.time, target_tf, root_symbol=root_symbol)
            target_complete = _spans_cover(complete_target_after, bar.time, b_end)
            if not target_complete:
                if bar.time in merged and bar.time in protected_15m_times:
                    continue
                if defective_15m_latest and bar_intersects_ranges(
                    bar.time, b_end, defective_15m_latest
                ):
                    continue
            merged[bar.time] = bar

        return [merged[ts] for ts in sorted(merged)], flags, effective_target_defective

    @staticmethod
    def _compute_contiguous_bt7h_zones(
        bars_405m: Sequence[OHLCVBar],
        *,
        live_mode: bool,
        contract_id: str,
        root_symbol: str,
        defective_405_ranges: Sequence[tuple[int, int]],
        horizon_405_end_utc: int | None = None,
    ) -> tuple[list[BT7HZone], bool]:
        """Step BT_7H across 405m bars, clearing unverified active zones on any gap."""
        closed_zones: list[BT7HZone] = []
        state: BT7HState | None = None
        prev_close_utc: int | None = None
        gap_detected = False

        for bar in bars_405m:
            if not bar.is_closed:
                continue
            _, b_end = bucket_bounds(bar.time, "405m", root_symbol=root_symbol)
            if prev_close_utc is not None:
                has_open_gap = has_open_session_in_range(
                    prev_close_utc, bar.time, root_symbol=root_symbol
                )
                has_defective_gap = bar_intersects_ranges(
                    prev_close_utc, bar.time, defective_405_ranges
                )
                if has_open_gap or has_defective_gap:
                    gap_detected = True
                    # Cannot know if missing/defective 405m bars invalidated prior active zones.
                    state = None

            state, closed_now = step_bt7h_state(
                state,
                bar,
                provider="topstepx",
                live_mode=live_mode,
                contract_id=contract_id,
                root_symbol=root_symbol,
                calculation_version=BT7H_CALCULATION_VERSION,
                history_truncated=gap_detected,
            )
            closed_zones.extend(closed_now)
            prev_close_utc = b_end

        if (
            horizon_405_end_utc is not None
            and prev_close_utc is not None
            and prev_close_utc < horizon_405_end_utc
        ):
            has_trailing_open = has_open_session_in_range(
                prev_close_utc, horizon_405_end_utc, root_symbol=root_symbol
            )
            has_trailing_defective = bar_intersects_ranges(
                prev_close_utc, horizon_405_end_utc, defective_405_ranges
            )
            if has_trailing_open or has_trailing_defective:
                gap_detected = True
                state = None

        if state is not None:
            closed_zones.extend(state.active_highs)
            closed_zones.extend(state.active_lows)

        closed_zones.sort(
            key=lambda z: (z.activated_at_close_utc, 0 if z.kind == "HIGH" else 1, z.zone_id)
        )
        return closed_zones, gap_detected

    def _is_bt7h_write_eligible(self, contract_id: str, entry_toggle_seq: int) -> bool:
        return (
            self._engine.scanner_enabled
            and self._scanner_toggle_seq == entry_toggle_seq
            and (
                self._is_live_alerts_allowed is None
                or bool(self._is_live_alerts_allowed(contract_id))
            )
        )

    async def _evaluate_bt7h_135m_signal(
        self,
        event: AggregatedBarEvent,
    ) -> list[EnqueueAlertResult]:
        if self._parquet is None:
            return []

        entry_toggle_seq = self._scanner_toggle_seq
        contract_id = event.contract_id.strip().upper()
        if not self._is_bt7h_write_eligible(contract_id, entry_toggle_seq):
            return []
        live_mode = bool(event.live_mode)
        root_symbol = (
            event.root_symbol.strip().upper()
            if event.root_symbol and event.root_symbol.strip()
            else infer_root_symbol(contract_id)
        )
        if root_symbol is None or root_symbol not in INSTRUMENTS:
            return []

        tick_size = get_instrument_spec(root_symbol).tick_size
        _, trigger_close_utc = bucket_bounds(
            event.bar.time,
            "135m",
            root_symbol=root_symbol,
        )

        # Never bypass quarantine or defective coverage on the trigger 135m bar.
        if await self._bucket_intersects_defective_coverage(
            live_mode=live_mode,
            contract_id=contract_id,
            start_ts=event.bar.time,
            end_ts=trigger_close_utc,
            timeframes=("135m", "15m", "5m", "1m"),
            root_symbol=root_symbol,
        ):
            return []

        # Load closed 405m bars strictly <= trigger_close_utc with complete-bucket validation.
        bars_405m, flags_405m, defective_405 = await self._load_causal_tf_bars(
            contract_id=contract_id,
            live_mode=live_mode,
            root_symbol=root_symbol,
            target_tf="405m",
            trigger_close_utc=trigger_close_utc,
            direct_limit=None,
            fallback_sources=("1m", "5m", "15m"),
        )
        if len(bars_405m) < 2:
            return []
        closed_corrupted_405m = compute_scanner_405m_closed_corrupted(
            bars_405m,
            trigger_close_utc,
            defective_405,
        )

        horizon_405_end = latest_closed_bucket_end_utc(
            trigger_close_utc,
            "405m",
            root_symbol=root_symbol,
        )
        zones, gap_in_405m = self._compute_contiguous_bt7h_zones(
            bars_405m,
            live_mode=live_mode,
            contract_id=contract_id,
            root_symbol=root_symbol,
            defective_405_ranges=defective_405,
            horizon_405_end_utc=horizon_405_end,
        )
        if not zones:
            return []

        bars_135m, flags_135m, defective_135m = await self._load_causal_tf_bars(
            contract_id=contract_id,
            live_mode=live_mode,
            root_symbol=root_symbol,
            target_tf="135m",
            trigger_close_utc=trigger_close_utc,
            direct_limit=None,
            fallback_sources=("1m", "5m", "15m"),
        )
        if bar_intersects_ranges(event.bar.time, trigger_close_utc, defective_135m):
            return []
        if await self._bucket_intersects_defective_coverage(
            live_mode=live_mode,
            contract_id=contract_id,
            start_ts=event.bar.time,
            end_ts=trigger_close_utc,
            timeframes=("135m", "15m", "5m", "1m"),
            root_symbol=root_symbol,
        ):
            return []
        by_135m_time = {b.time: b for b in bars_135m}
        if event.bar.time not in by_135m_time:
            by_135m_time[event.bar.time] = event.bar
        bars_135m = [by_135m_time[ts] for ts in sorted(by_135m_time)]
        curr_idx = next(
            (i for i, b in enumerate(bars_135m) if b.time == event.bar.time),
            None,
        )
        if curr_idx is None or curr_idx < 1:
            return []
        prev_135m = bars_135m[curr_idx - 1]
        curr_135m = bars_135m[curr_idx]

        # Enforce exact adjacent open-session prev_135m and zero defective coverage on prev_135m.
        _, prev_close_utc = bucket_bounds(prev_135m.time, "135m", root_symbol=root_symbol)
        if has_open_session_in_range(prev_close_utc, curr_135m.time, root_symbol=root_symbol):
            return []
        if bar_intersects_ranges(prev_135m.time, prev_close_utc, defective_135m):
            return []
        if await self._bucket_intersects_defective_coverage(
            live_mode=live_mode,
            contract_id=contract_id,
            start_ts=prev_135m.time,
            end_ts=prev_close_utc,
            timeframes=("135m", "15m", "5m", "1m"),
            root_symbol=root_symbol,
        ):
            return []

        active_highs, active_lows = eligible_bt7h_zones_for_ltf_bar(
            zones,
            bar_open_utc=curr_135m.time,
            bar_close_utc=trigger_close_utc,
        )
        break_highs, break_lows = eligible_bt7h_break_zones_for_ltf_bar(
            zones,
            prev_bar_close_utc=prev_close_utc,
            bar_open_utc=curr_135m.time,
            bar_close_utc=trigger_close_utc,
        )
        candidates: list[tuple[BT7HZone, BT7HBreakTiming | None]] = [
            *((z, None) for z in active_lows),
            *((z, None) for z in active_highs),
            *break_lows,
            *break_highs,
        ]
        if not candidates:
            return []

        bars_45m, flags_45m, _ = await self._load_causal_tf_bars(
            contract_id=contract_id,
            live_mode=live_mode,
            root_symbol=root_symbol,
            target_tf="45m",
            trigger_close_utc=trigger_close_utc,
            direct_limit=None,
            fallback_sources=("1m", "5m", "15m"),
        )
        bars_15m, flags_15m, _ = await self._load_causal_tf_bars(
            contract_id=contract_id,
            live_mode=live_mode,
            root_symbol=root_symbol,
            target_tf="15m",
            trigger_close_utc=trigger_close_utc,
            direct_limit=None,
            fallback_sources=("1m", "5m"),
        )

        extra_flags: dict[str, Any] = {}
        extra_flags.update(flags_405m)
        extra_flags.update(flags_135m)
        extra_flags.update(flags_45m)
        extra_flags.update(flags_15m)
        if gap_in_405m:
            extra_flags["gap_in_405m_history"] = True

        bars_by_tf = {
            "15m": bars_15m,
            "45m": bars_45m,
            "135m": bars_135m,
            "405m": bars_405m,
        }

        enqueued_results: list[EnqueueAlertResult] = []
        for zone, break_timing in candidates:
            case_type: BT7HCaseType | None
            if break_timing is None:
                case_type = classify_bt7h_135m_case(
                    zone,
                    prev_135m,
                    curr_135m,
                    asset_class=infer_asset_class(root_symbol, contract_id),
                )
            else:
                case_type = classify_bt7h_135m_break_case(
                    zone, prev_135m, curr_135m, break_timing=break_timing
                )
            if case_type is None:
                if break_timing == "POST_BREAK":
                    if not self._is_bt7h_write_eligible(contract_id, entry_toggle_seq):
                        return enqueued_results
                    fakeout_event_id = compute_bt7h_event_id(
                        provider="topstepx",
                        live_mode=live_mode,
                        contract_id=contract_id,
                        calculation_version=zone.calculation_version,
                        zone_id=zone.zone_id,
                        bar_135m_time_utc=curr_135m.time,
                    )
                    await self._sqlite.expire_pending_bt7h_outbox_for_event(
                        event_id=fakeout_event_id,
                        now_utc=self._clock(),
                        reason="Superseded by POST_BREAK_FAKEOUT",
                    )
                continue

            direction = bt7h_direction_for_case(zone.kind, case_type)
            zone_extra_flags = dict(extra_flags)
            if break_timing is not None:
                zone_extra_flags["break_invalidation_timing"] = (
                    "prev_405m_close"
                    if case_type == "CASE_5_POST_BREAK"
                    else "same_405m_close"
                )
                zone_extra_flags["signal_direction"] = direction

            event_id = compute_bt7h_event_id(
                provider="topstepx",
                live_mode=live_mode,
                contract_id=contract_id,
                calculation_version=zone.calculation_version,
                zone_id=zone.zone_id,
                bar_135m_time_utc=curr_135m.time,
            )
            snapshot = build_mtf_feature_snapshot(
                bars_by_tf=bars_by_tf,
                zone=zone,
                prev_135m=prev_135m,
                curr_135m=curr_135m,
                trigger_close_utc=trigger_close_utc,
                tick_size=tick_size,
                root_symbol=root_symbol,
                extra_quality_flags=zone_extra_flags,
            )
            payload_text = format_bt7h_telegram_message(
                event_id=event_id,
                symbol=root_symbol,
                contract_id=contract_id,
                live_mode=live_mode,
                zone=zone,
                case_type=case_type,
                curr_135m=curr_135m,
                trigger_close_utc=trigger_close_utc,
                snapshot=snapshot,
                gate_405m_closed_corrupted=closed_corrupted_405m,
            )
            created_at_utc = self._clock()
            effective_ttl = max(1, int(self._settings.alert_ttl_seconds))
            expires_at_utc = created_at_utc + effective_ttl
            max_attempts = 1 + self._settings.alert_max_retries

            if not self._is_bt7h_write_eligible(contract_id, entry_toggle_seq):
                return enqueued_results

            claim_res = await self._sqlite.record_bt7h_live_event_and_claim_outbox(
                event_id=event_id,
                provider="topstepx",
                live_mode=live_mode,
                symbol=root_symbol,
                contract_id=contract_id,
                zone=zone,
                case_type=case_type,
                curr_135m=curr_135m,
                bar_135m_close_utc=trigger_close_utc,
                snapshot=snapshot,
                strategy_id=BT7H_STRATEGY_ID,
                strategy_version=zone.calculation_version,
                direction=direction,
                payload_text=payload_text,
                created_at_utc=created_at_utc,
                expires_at_utc=expires_at_utc,
                max_attempts=max_attempts,
            )
            if claim_res.outbox_result is not None:
                enqueued_results.append(claim_res.outbox_result)
        return enqueued_results

    async def enqueue_candidate(
        self,
        candidate: AlertCandidate,
        *,
        created_at_utc: int | None = None,
    ) -> EnqueueAlertResult:
        """Normalize and persist an AlertCandidate transactionally into SQLite alert_outbox."""
        normalized = normalize_candidate(candidate)
        eff_created = self._clock() if created_at_utc is None else int(created_at_utc)
        ttl = (
            normalized.ttl_seconds
            if normalized.ttl_seconds is not None
            else self._settings.alert_ttl_seconds
        )
        effective_ttl = max(1, int(ttl))
        expires_at_utc = eff_created + effective_ttl
        max_attempts = 1 + self._settings.alert_max_retries
        payload_text = (
            normalized.message_text
            if normalized.message_text is not None
            else format_entry_alert_message(normalized, eff_created)
        )
        return await self._sqlite.enqueue_alert_outbox(
            strategy_id=normalized.strategy_id,
            strategy_version=normalized.strategy_version,
            live_mode=normalized.live_mode,
            contract_id=normalized.contract_id,
            timeframe=normalized.timeframe,
            bar_time=normalized.bar_time,
            direction=normalized.direction,
            payload_text=payload_text,
            created_at_utc=eff_created,
            expires_at_utc=expires_at_utc,
            alert_kind=normalized.alert_kind,
            max_attempts=max_attempts,
        )

    def _compute_retry_delay_sec(
        self,
        attempt_count: int,
        retry_after_sec: float | None,
    ) -> int:
        schedule = self._settings.alert_retry_backoff_sec
        if schedule:
            idx = min(max(0, attempt_count), len(schedule) - 1)
            backoff = float(schedule[idx])
        else:
            backoff = 1.0
        if retry_after_sec is not None and math.isfinite(retry_after_sec):
            backoff = max(backoff, float(retry_after_sec))
        return max(1, math.ceil(backoff))

    async def _dispatch_record_locked(self, record: AlertOutboxRecord) -> AlertStatus | None:
        """Dispatch a single PENDING outbox record under self._dispatch_lock."""
        fresh = await self._sqlite.acquire_pending_outbox_for_dispatch(record.id)
        if fresh is None:
            return None

        try:
            send_now = self._clock()
            if send_now >= fresh.expires_at_utc:
                if await self._sqlite.mark_outbox_expired(fresh.id, send_now):
                    return "EXPIRED"
                current = await self._sqlite.get_outbox_alert(fresh.id)
                return current.status if current is not None else "EXPIRED"

            use_html = (
                fresh.strategy_id == BT7H_STRATEGY_ID or fresh.alert_kind == "TEST"
            ) and ("<pre>" in fresh.payload_text or "<b>" in fresh.payload_text)
            result = await self._telegram.send_message(
                fresh.payload_text,
                parse_mode="HTML" if use_html else None,
            )
            done_now = self._clock()

            if result.ok:
                await self._sqlite.mark_outbox_delivered(
                    fresh.id,
                    done_now,
                    delivered_direction=fresh.direction,
                    delivered_payload_text=fresh.payload_text,
                )
                self._last_error = None
                return "DELIVERED"

            if result.permanent_failure:
                safe_err = self._redact(
                    result.error or f"Telegram permanent failure ({result.status_code})"
                )
                marked = await self._sqlite.mark_outbox_failed(
                    fresh.id,
                    done_now,
                    safe_err,
                    increment_attempt=True,
                    expected_payload_text=fresh.payload_text,
                )
                if not marked:
                    current = await self._sqlite.get_outbox_alert(fresh.id)
                    return current.status if current is not None else "PENDING"
                self._last_error = safe_err
                return "FAILED"

            safe_err = self._redact(
                result.error or f"Telegram transient failure ({result.status_code})"
            )
            self._last_error = safe_err
            delay_sec = self._compute_retry_delay_sec(
                fresh.attempt_count,
                result.retry_after_sec,
            )
            remaining = max(0, fresh.expires_at_utc - done_now)
            next_attempt_at_utc = done_now + min(delay_sec, remaining)
            new_status = await self._sqlite.mark_outbox_retry(
                fresh.id,
                done_now,
                next_attempt_at_utc,
                safe_err,
            )
            if new_status is not None:
                return new_status
            current = await self._sqlite.get_outbox_alert(fresh.id)
            return current.status if current is not None else "FAILED"
        finally:
            self._sqlite.clear_outbox_in_flight(fresh.id)

    async def process_once(self, limit: int = 20) -> DispatchCycleStats:
        """Expire stale rows and deliver due PENDING outbox alerts without holding batch lock."""
        batch_token = object()
        async with self._dispatch_lock:
            now_utc = self._clock()
            expired_count = await self._sqlite.expire_stale_outbox_alerts(now_utc)
            due_alerts = await self._sqlite.claim_due_outbox_alerts(
                now_utc,
                limit=limit,
                exclude_ids=self._in_flight_owners.keys(),
            )
            claimed_ids = [record.id for record in due_alerts]
            for cid in claimed_ids:
                self._in_flight_owners[cid] = batch_token

        delivered = 0
        retried = 0
        failed = 0
        try:
            for record in due_alerts:
                async with self._dispatch_lock:
                    try:
                        outcome = await self._dispatch_record_locked(record)
                    finally:
                        if self._in_flight_owners.get(record.id) is batch_token:
                            self._in_flight_owners.pop(record.id, None)
                if outcome == "DELIVERED":
                    delivered += 1
                elif outcome == "EXPIRED":
                    expired_count += 1
                elif outcome == "FAILED":
                    failed += 1
                elif outcome == "PENDING":
                    retried += 1
        finally:
            for cid in claimed_ids:
                if self._in_flight_owners.get(cid) is batch_token:
                    self._in_flight_owners.pop(cid, None)

        return DispatchCycleStats(
            expired=expired_count,
            claimed=len(due_alerts),
            delivered=delivered,
            retried=retried,
            failed=failed,
        )

    async def check_key_rotation_reminder(self) -> EnqueueAlertResult | None:
        """Enqueue a weekend-only TopstepX API key rotation reminder when due."""
        now = self._clock()
        rotation = self._auth.compute_key_rotation(now=datetime.fromtimestamp(now, tz=UTC))
        if (
            not rotation.key_rotation_due
            or rotation.key_age_days is None
            or not is_cme_weekend_window(now)
            or not self._telegram.is_configured
        ):
            return None

        candidate = build_key_rotation_reminder_candidate(
            key_age_days=rotation.key_age_days,
            rotation_days=self._settings.key_rotation_days,
            enforced=rotation.key_rotation_enforced,
            now_utc=now,
        )
        if candidate is None:
            return None
        res = await self.enqueue_candidate(candidate, created_at_utc=now)
        if res.inserted:
            self._wakeup.set()
        return res

    async def send_test_alert(self) -> AlertOutboxRecord:
        """Enqueue and immediately dispatch a unique manual Telegram connectivity test alert."""
        if not self._telegram.is_configured:
            raise TelegramNotConfiguredError("Telegram bot token or chat ID is not configured")

        async with self._dispatch_lock:
            now_utc = self._clock()
            candidate = AlertCandidate(
                strategy_id=f"__manual_test__:{secrets.token_hex(8)}",
                strategy_version="1",
                live_mode=self._auth.live,
                contract_id="__SYSTEM__",
                root_symbol=None,
                timeframe="1m",
                bar_time=now_utc,
                direction="INFO",
                alert_kind="TEST",
                reason="Manual Telegram connectivity test",
                message_text=format_bt7h_test_telegram_message(
                    live_mode=self._auth.live,
                    now_utc=now_utc,
                ),
                ttl_seconds=self._settings.alert_ttl_seconds,
            )
            enqueued = await self.enqueue_candidate(candidate, created_at_utc=now_utc)
            await self._dispatch_record_locked(enqueued.record)
        updated = await self._sqlite.get_outbox_alert(enqueued.record.id)
        return updated or enqueued.record

    async def _worker_loop(self) -> None:
        while self._running:
            try:
                await self.check_key_rotation_reminder()
                if self._settings.alert_dispatcher_enabled:
                    await self.process_once()
                else:
                    await self._sqlite.expire_stale_outbox_alerts(self._clock())
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_error = self._redact(str(exc))
                logger.warning("Alert outbox worker error: %s", self._last_error)

            if not self._running:
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._wakeup.wait(),
                    timeout=self._settings.alert_dispatch_poll_interval_sec,
                )
            self._wakeup.clear()

    async def start(self) -> None:
        """Start the background outbox dispatcher non-blockingly (R03)."""
        if self._running:
            return
        self._running = True
        self._wakeup.clear()
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(
                self._worker_loop(),
                name="alert-outbox-worker",
            )

    async def stop(self) -> None:
        """Stop the background outbox dispatcher cleanly on shutdown."""
        self._running = False
        self._wakeup.set()
        if self._worker_task is not None and not self._worker_task.done():
            self._worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._worker_task
        self._worker_task = None
        if self._scanner_toggle_task is not None and not self._scanner_toggle_task.done():
            self._scanner_toggle_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._scanner_toggle_task
        self._scanner_toggle_task = None

    async def get_status_snapshot(self) -> dict[str, Any]:
        """Return strictly redacted alert engine and outbox telemetry."""
        outbox = await self._sqlite.get_outbox_summary()
        return {
            "telegram_configured": self._telegram.is_configured,
            "scanner_enabled": self._engine.scanner_enabled,
            "alert_ttl_seconds": self._settings.alert_ttl_seconds,
            "outbox": outbox,
            "suppressed_signals": self._engine.suppressed_signals,
            "recovered_historical_skipped": self._engine.recovered_historical_skipped,
            "last_error": self._last_error,
        }

    async def list_history(
        self,
        *,
        status: AlertStatus | None = None,
        limit: int = 50,
    ) -> list[AlertOutboxRecord]:
        """List recent alert_outbox entries with optional status filter."""
        return await self._sqlite.list_outbox_alerts(status=status, limit=limit)
