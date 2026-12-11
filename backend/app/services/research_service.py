"""WP4: Read-only TTL-cached DuckDB research & ML monitor service (F01, R05, SEC-001, SEC-002)."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import math
import os
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from app.config import Settings
from app.engine.session_calendar import session_trading_date
from app.security import redact_secrets
from app.storage.executor_arbiter import PriorityClass, _SharedExecutorArbiter, run_in_arbiter

if os.name == "nt":
    import msvcrt
else:
    import fcntl

try:
    import duckdb as _duckdb_mod
except ImportError:  # pragma: no cover - optional import guard
    _duckdb_mod = None

DEFAULT_BT7H_WAREHOUSE_DIR = Path(r"D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse")
INSPECTED_OCT_DEC_2026_LABEL = "INSPECTED_OCT_DEC_2026"
INSPECTED_OCT_DEC_2026_START_UTC = int(datetime(2026, 10, 1, 0, 0, 0, tzinfo=UTC).timestamp())
INSPECTED_OCT_DEC_2026_END_UTC = int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())
MAX_VALID_TS_UTC = 4_102_444_800  # 2100-01-01T00:00:00Z

REQUIRED_WP5A_TABLES = frozenset(
    {
        "evaluation_campaigns",
        "policy_definitions",
        "strategy_registry",
        "evaluation_runs",
        "action_outcomes",
        "contract_rollover_ledger",
    }
)
MILESTONE_TARGETS = {"s01": 30, "wp5b": 60, "wp5c": 200}

_ALLOWED_EVAL_SUMMARY_KEYS = frozenset(
    {
        "claim_id",
        "provenance_label",
        "reproduction_status",
        "blocks_fresh_shadow_capture",
        "legacy_filled",
        "legacy_net_pnl",
        "active_filled",
        "active_net_pnl",
        "cutoff_divergence_count",
        "mismatch_reasons",
        "report_sha256",
        "source_bundle_sha256",
        "status",
        "k_allowance",
        "h_threshold",
        "target_arl0",
        "estimated_arl0",
        "estimated_arl1_neg_1sigma",
        "first_alert_index",
        "max_c_pos",
        "max_c_neg",
        "auto_mutate_strategy",
        "requires_owner_review",
        "confirmatory_look_number",
        "holm_alpha",
        "n_paired_blocks",
        "mean_block_diff_dollars",
        "raw_p_value",
        "holm_adjusted_p_value",
        "holm_significant",
        "reasons",
    }
)


class _WarehouseLockHeldError(OSError):
    """Raised when <warehouse>/locks/warehouse.lock is currently held by a writer."""


def _safe_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    if not isinstance(val, (int, float)):
        return None
    try:
        num = float(val)
    except (OverflowError, ValueError, TypeError):
        return None
    if not math.isfinite(num):
        return None
    try:
        return int(num) if isinstance(val, float) else int(val)
    except (OverflowError, ValueError, TypeError):
        return None


def _safe_float(val: Any, *, digits: int | None = None) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if not isinstance(val, (int, float)):
        return None
    try:
        num = float(val)
    except (OverflowError, ValueError, TypeError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, digits) if digits is not None else num


def _read_json_file(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return raw if isinstance(raw, dict) else None


def _read_latest_daily_receipt(ops_dir: Path) -> dict[str, Any] | None:
    receipts_dir = ops_dir / "daily_receipts"
    if not receipts_dir.is_dir():
        return None
    try:
        candidates = sorted(
            (p for p in receipts_dir.glob("daily_*.json") if p.is_file()),
            key=lambda p: p.name,
            reverse=True,
        )
    except OSError:
        return None
    for cand in candidates:
        parsed = _read_json_file(cand)
        if parsed is not None:
            return parsed
    return None


def _is_duckdb_lock_error(exc: Exception) -> bool:
    if isinstance(exc, _WarehouseLockHeldError):
        return True
    msg = str(exc).lower()
    return any(
        marker in msg
        for marker in (
            "conflicting lock",
            "could not set lock",
            "cannot open file",
            "being used by another process",
            "lock",
            "busy",
        )
    )


def _globex_iso_week(ts_utc: int) -> tuple[str, str] | None:
    if ts_utc < 0 or ts_utc > MAX_VALID_TS_UTC:
        return None
    try:
        td = session_trading_date(ts_utc)
    except (OverflowError, OSError, ValueError):
        return None
    iso = td.isocalendar()
    return td.isoformat(), f"{iso.year:04d}-W{iso.week:02d}"


def _probe_warehouse_lock_free(wh_dir: Path) -> None:
    """Zero-hold non-blocking probe of <warehouse>/locks/warehouse.lock (WP4-REL-01)."""
    lock_path = wh_dir / "locks" / "warehouse.lock"
    if not lock_path.is_file():
        return

    try:
        fd = os.open(lock_path, os.O_RDWR)
    except OSError as exc:
        raise _WarehouseLockHeldError(f"Warehouse lock unavailable: {exc}") from exc

    locked = False
    try:
        file_size = os.fstat(fd).st_size
        if file_size >= 1:
            os.lseek(fd, 0, os.SEEK_SET)
            if os.name == "nt":
                try:
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    raise _WarehouseLockHeldError(
                        f"Warehouse lock held by writer: {lock_path}"
                    ) from exc
            else:
                try:
                    fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                except OSError as exc:
                    raise _WarehouseLockHeldError(
                        f"Warehouse lock held by writer: {lock_path}"
                    ) from exc
            locked = True
    finally:
        if locked:
            with contextlib.suppress(OSError):
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_UN)
        with contextlib.suppress(OSError):
            os.close(fd)


def _empty_campaign_payload(alerts_sent: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "campaign_id": None,
        "campaign_name": None,
        "status": None,
        "champion_policy_id": None,
        "eligibility_policy_sha256": None,
        "excluded_windows": [INSPECTED_OCT_DEC_2026_LABEL],
        "n_groups": 0,
        "targets": dict(MILESTONE_TARGETS),
        "active_weeks": 0,
        "globex_days": 0,
        "wins": 0,
        "losses": 0,
        "minority_class_count": 0,
        "rolls_completed": 0,
        "excluded_oct_dec_2026_count": 0,
        "milestones_ready": {
            "S01_READY": False,
            "WP5B_READY": False,
            "WP5C_READY": False,
        },
        "milestone_alerts_sent": alerts_sent or {},
    }


def _build_rolling_window_summary(
    pnls: list[float],
    win_size: int,
    *,
    wr_warning_floor: float = 0.40,
) -> dict[str, Any]:
    n_obs = len(pnls)
    if n_obs < win_size:
        return {
            "window_size": win_size,
            "observed_trades": n_obs,
            "rolling_wr_fraction": None,
            "win_rate_pct": None,
            "rolling_net_pnl_dollars": None,
            "status": "INSUFFICIENT_TRADES",
            "warning_codes": [],
            "auto_mutate_strategy": False,
        }
    tail = pnls[-win_size:]
    wr_frac = sum(1 for x in tail if x > 0.0) / float(win_size)
    net_sum = sum(tail)
    codes: list[str] = []
    if wr_frac < wr_warning_floor:
        codes.append(f"ROLLING_{win_size}_WR_BELOW_{int(round(wr_warning_floor * 100))}PCT")
    if net_sum < 0.0:
        codes.append(f"ROLLING_{win_size}_NEGATIVE_NET_PNL")
    return {
        "window_size": win_size,
        "observed_trades": win_size,
        "rolling_wr_fraction": round(wr_frac, 6),
        "win_rate_pct": round(wr_frac * 100.0, 2),
        "rolling_net_pnl_dollars": round(net_sum, 4),
        "status": "DESCRIPTIVE_WARNING" if codes else "OK",
        "warning_codes": codes,
        "auto_mutate_strategy": False,
    }


def _empty_evaluations_payload() -> dict[str, Any]:
    w20 = _build_rolling_window_summary([], 20)
    w25 = _build_rolling_window_summary([], 25)
    return {
        "latest_runs": [],
        "v09_replay": None,
        "rolling_20_25": {
            "status": "INSUFFICIENT_TRADES",
            "sample_size": 0,
            "window_size": 25,
            "min_sample": 20,
            "win_rate_pct": None,
            "net_pnl_dollars": 0.0,
            "warning_codes": [],
            "window_20": w20,
            "window_25": w25,
            "auto_mutate_strategy": False,
        },
        "wp5b_cusum": {
            "status": "DATA_GATED",
            "detail_status": "DATA_GATED",
            "observed_count": 0,
            "required_n_groups": 60,
            "max_c_pos": 0.0,
            "max_c_neg": 0.0,
            "first_alert_index": None,
            "h_threshold": None,
            "k_allowance": None,
            "auto_mutate_strategy": False,
            "requires_owner_review": True,
        },
        "auto_mutate_strategy": False,
    }


def _outcome_query_sql(
    *,
    has_scope: bool,
    has_exit_bar: bool,
    filter_profile: bool,
    filter_policy_sha: bool,
) -> str:
    """Return a static deduplicated action_outcomes SQL query matching schema columns."""
    scope_key = (has_scope, has_exit_bar, filter_profile, filter_policy_sha)
    queries: dict[tuple[bool, bool, bool, bool], str] = {
        (True, True, True, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND profile_id = ? AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (True, True, True, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND profile_id = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (True, True, False, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (True, True, False, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (True, False, True, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND profile_id = ? AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
        (True, False, True, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND profile_id = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
        (True, False, False, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
        (True, False, False, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND provider = ? AND live_mode = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
        (False, True, True, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND profile_id = ? AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (False, True, True, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND profile_id = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (False, True, False, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (False, True, False, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       exit_bar_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
        """,
        (False, False, True, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND profile_id = ? AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
        (False, False, True, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND profile_id = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
        (False, False, False, True): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND policy_spec_sha256 = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
        (False, False, False, False): """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc,
                       CAST(NULL AS BIGINT) AS exit_bar_utc,
                       outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                  AND decision_time_utc <= ?
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            )
            SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                   outcome_status, net_pnl_dollars
            FROM deduped
            ORDER BY decision_time_utc ASC
        """,
    }
    return queries[scope_key]


class ResearchStatusService:
    """Thread-safe, TTL-cached, read-only DuckDB + warehouse telemetry reader."""

    def __init__(
        self,
        settings: Settings,
        *,
        clock: Callable[[], int] | None = None,
        monotonic_clock: Callable[[], float] | None = None,
        arbiter: _SharedExecutorArbiter | None = None,
    ) -> None:
        self._settings = settings
        self._clock = clock or (lambda: int(datetime.now(UTC).timestamp()))
        self._monotonic = monotonic_clock or time.monotonic
        self._arbiter = arbiter
        self._cache_lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._cached_snapshot: dict[str, Any] | None = None
        self._cached_at_mono: float | None = None
        self._last_ok_snapshot: dict[str, Any] | None = None
        self._inflight_loop: asyncio.AbstractEventLoop | None = None
        self._inflight_task: asyncio.Task[dict[str, Any]] | None = None

    @property
    def warehouse_dir(self) -> Path:
        return self._settings.bt7h_warehouse_dir or DEFAULT_BT7H_WAREHOUSE_DIR

    def _extra_secrets(self) -> tuple[str, ...]:
        return (
            self._settings.topstepx_api_key,
            self._settings.app_password_hash,
            self._settings.app_session_secret,
            self._settings.telegram_bot_token,
            self._settings.telegram_chat_id,
        )

    def _redact(self, text: str | None) -> str | None:
        if text is None:
            return None
        return redact_secrets(text, self._extra_secrets())

    def _redact_payload(self, obj: Any) -> Any:
        if obj is None or isinstance(obj, bool):
            return obj
        if isinstance(obj, int):
            return _safe_int(obj)
        if isinstance(obj, float):
            return _safe_float(obj)
        if isinstance(obj, str):
            return self._redact(obj)
        if isinstance(obj, list):
            return [self._redact_payload(item) for item in obj]
        if isinstance(obj, dict):
            return {
                self._redact(str(k)): self._redact_payload(v)
                for k, v in obj.items()
            }
        return self._redact(str(obj))

    def _sanitize_summary_value(self, value: Any) -> Any:
        if value is None or isinstance(value, bool):
            return value
        if isinstance(value, int):
            return _safe_int(value)
        if isinstance(value, float):
            return _safe_float(value)
        if isinstance(value, str):
            return self._redact(value)
        if isinstance(value, list):
            return [self._sanitize_summary_value(item) for item in value]
        if isinstance(value, dict):
            cleaned: dict[str, Any] = {}
            for k, v in value.items():
                key_s = str(k)
                if key_s not in _ALLOWED_EVAL_SUMMARY_KEYS:
                    continue
                if key_s == "auto_mutate_strategy":
                    cleaned[key_s] = False
                else:
                    cleaned[key_s] = self._sanitize_summary_value(v)
            return cleaned
        return self._redact(str(value))

    def _sanitize_eval_summary(self, raw_json: str | None) -> dict[str, Any]:
        if not raw_json:
            return {}
        try:
            parsed = json.loads(raw_json)
        except ValueError:
            return {}
        if not isinstance(parsed, dict):
            return {}
        sanitized = self._sanitize_summary_value(parsed)
        if not isinstance(sanitized, dict):
            return {}
        if "auto_mutate_strategy" in sanitized:
            sanitized["auto_mutate_strategy"] = False
        return sanitized

    async def get_status(self, *, force_refresh: bool = False) -> dict[str, Any]:
        """Return redacted read-only research snapshot coalescing concurrent callers."""
        ttl = float(self._settings.research_status_cache_ttl_sec)
        if not force_refresh and ttl > 0.0:
            with self._cache_lock:
                if (
                    self._cached_snapshot is not None
                    and self._cached_at_mono is not None
                    and (self._monotonic() - self._cached_at_mono) < ttl
                ):
                    return copy.deepcopy(self._cached_snapshot)

        loop = asyncio.get_running_loop()
        task = self._inflight_task if self._inflight_loop is loop else None
        if task is None or task.done():
            task = loop.create_task(
                run_in_arbiter(
                    self.get_status_sync,
                    force_refresh=force_refresh,
                    arbiter=self._arbiter,
                    op_default_class=PriorityClass.P2,
                )
            )
            self._inflight_loop = loop
            self._inflight_task = task

            def _clear_inflight(done_task: asyncio.Task[dict[str, Any]]) -> None:
                if self._inflight_task is done_task:
                    self._inflight_task = None
                    self._inflight_loop = None

            task.add_done_callback(_clear_inflight)

        shared = await asyncio.shield(task)
        return copy.deepcopy(shared)

    def get_status_sync(self, *, force_refresh: bool = False) -> dict[str, Any]:
        """Synchronously resolve cached or refreshed read-only research snapshot."""
        ttl = float(self._settings.research_status_cache_ttl_sec)
        if not force_refresh and ttl > 0.0:
            with self._cache_lock:
                if (
                    self._cached_snapshot is not None
                    and self._cached_at_mono is not None
                    and (self._monotonic() - self._cached_at_mono) < ttl
                ):
                    return copy.deepcopy(self._cached_snapshot)

        with self._refresh_lock:
            if not force_refresh and ttl > 0.0:
                with self._cache_lock:
                    if (
                        self._cached_snapshot is not None
                        and self._cached_at_mono is not None
                        and (self._monotonic() - self._cached_at_mono) < ttl
                    ):
                        return copy.deepcopy(self._cached_snapshot)

            snapshot = self._safe_build_snapshot_sync()
            snapshot = self._redact_payload(snapshot)
            with self._cache_lock:
                wh_status = snapshot["heartbeat"]["warehouse_status"]
                if wh_status == "OK":
                    self._last_ok_snapshot = copy.deepcopy(snapshot)
                elif wh_status == "LOCK_BUSY" and self._last_ok_snapshot is not None:
                    merged = copy.deepcopy(self._last_ok_snapshot)
                    merged["heartbeat"] = {
                        **snapshot["heartbeat"],
                        "active_generation_id": (
                            snapshot["heartbeat"]["active_generation_id"]
                            or self._last_ok_snapshot["heartbeat"]["active_generation_id"]
                        ),
                        "stale_cache": True,
                    }
                    self._cached_snapshot = copy.deepcopy(merged)
                    self._cached_at_mono = self._monotonic()
                    return merged

                self._cached_snapshot = copy.deepcopy(snapshot)
                self._cached_at_mono = self._monotonic()
            return snapshot

    def _safe_build_snapshot_sync(self) -> dict[str, Any]:
        try:
            return self._build_snapshot_sync()
        except Exception as exc:
            now_ts = int(self._clock())
            base_hb, _ = self._safe_read_heartbeat_artifacts(self.warehouse_dir, None)
            return {
                "heartbeat": {
                    **base_hb,
                    "warehouse_status": "DEGRADED",
                    "stale_cache": False,
                    "checked_at_utc": now_ts,
                    "error": self._redact(f"Unexpected research snapshot error: {exc}"),
                },
                "campaign": _empty_campaign_payload(),
                "policies": [],
                "evaluations": _empty_evaluations_payload(),
            }

    def _read_heartbeat_artifacts(
        self,
        wh_dir: Path,
        db_active_gen_id: str | None,
    ) -> dict[str, Any]:
        current_ptr = _read_json_file(wh_dir / "CURRENT.json") or {}
        raw_ptr_gen = current_ptr.get("generation_id")
        active_gen_id = db_active_gen_id or (
            str(raw_ptr_gen) if isinstance(raw_ptr_gen, str) and raw_ptr_gen.strip() else None
        )
        receipt = _read_latest_daily_receipt(wh_dir / "ops")
        offdevice = _read_json_file(wh_dir / "manifests" / "offdevice_backup_state.json") or {}

        last_sync_utc: int | None = None
        last_sync_status: str | None = None
        peak_rss_mb: float | None = None
        mirror_tier: dict[str, Any] = {
            "status": "UNCONFIGURED",
            "generation_id": None,
            "verified_files": None,
            "retained_count": 0,
            "topology_class": None,
        }
        receipt_gdrive: dict[str, Any] = {}
        if isinstance(receipt, dict):
            last_sync_utc = _safe_int(receipt.get("finished_at_utc"))
            if receipt.get("status") is not None:
                last_sync_status = str(receipt["status"])
            rss_num = _safe_float(receipt.get("peak_rss_bytes"))
            if rss_num is not None and rss_num >= 0.0:
                peak_rss_mb = round(rss_num / (1024.0 * 1024.0), 2)

            mirror_stage = receipt.get("mirror")
            if isinstance(mirror_stage, dict):
                m_meta = mirror_stage.get("metadata")
                m_meta_dict = m_meta if isinstance(m_meta, dict) else {}
                retained = m_meta_dict.get("retained_generations")
                mirror_tier = {
                    "status": str(mirror_stage.get("status") or "UNKNOWN"),
                    "generation_id": (
                        str(m_meta_dict["mirrored_generation_id"])
                        if m_meta_dict.get("mirrored_generation_id")
                        else None
                    ),
                    "verified_files": _safe_int(m_meta_dict.get("verified_files")),
                    "retained_count": len(retained) if isinstance(retained, list) else 0,
                    "topology_class": (
                        str(m_meta_dict["topology_class"])
                        if m_meta_dict.get("topology_class")
                        else None
                    ),
                }

            gdrive_stage = receipt.get("gdrive_export")
            if isinstance(gdrive_stage, dict):
                receipt_gdrive = gdrive_stage

        exports = offdevice.get("exports")
        exports_dict = exports if isinstance(exports, dict) else {}
        last_remote = offdevice.get("last_remote_confirmed")
        last_remote_dict = last_remote if isinstance(last_remote, dict) else None

        active_export = exports_dict.get(active_gen_id) if active_gen_id else None
        latest_exported_gen: str | None = None
        if exports_dict:
            latest_key = sorted(str(k) for k in exports_dict.keys())[-1]
            cand = exports_dict.get(latest_key)
            if isinstance(cand, dict) and cand.get("generation_id"):
                latest_exported_gen = str(cand["generation_id"])
            else:
                latest_exported_gen = latest_key
        elif last_remote_dict and last_remote_dict.get("generation_id"):
            latest_exported_gen = str(last_remote_dict["generation_id"])

        local_sync_gen: str | None = None
        local_sync_stage = receipt.get("local_sync") if isinstance(receipt, dict) else None
        if isinstance(local_sync_stage, dict):
            ls_meta = local_sync_stage.get("metadata")
            if isinstance(ls_meta, dict) and ls_meta.get("generation_id"):
                local_sync_gen = str(ls_meta["generation_id"])

        if isinstance(active_export, dict) and active_export.get("state"):
            g_status = str(active_export["state"])
            g_protected = (
                g_status == "REMOTE_CONFIRMED"
                and bool(active_export.get("off_device_protected", False))
            )
            g_gen_id = active_gen_id
            exported_gen_id = (
                str(active_export["generation_id"])
                if active_export.get("generation_id")
                else active_gen_id
            )
        elif (
            receipt_gdrive.get("status") in {"LOCAL_EXPORT_READY", "REMOTE_CONFIRMED"}
            and active_gen_id is not None
            and (local_sync_gen is None or local_sync_gen == active_gen_id)
        ):
            g_status = str(receipt_gdrive["status"])
            g_meta = receipt_gdrive.get("metadata")
            g_protected = (
                g_status == "REMOTE_CONFIRMED"
                and isinstance(g_meta, dict)
                and bool(g_meta.get("off_device_protected", False))
            )
            g_gen_id = active_gen_id
            exported_gen_id = active_gen_id
        elif active_gen_id is not None and latest_exported_gen is not None:
            g_status = "STALE_EXPORT"
            g_protected = False
            g_gen_id = active_gen_id
            exported_gen_id = latest_exported_gen
        elif active_gen_id is not None and receipt_gdrive.get("status") == "SKIPPED_UNCONFIGURED":
            g_status = "UNCONFIGURED"
            g_protected = False
            g_gen_id = active_gen_id
            exported_gen_id = None
        elif active_gen_id is not None:
            g_status = "NOT_EXPORTED"
            g_protected = False
            g_gen_id = active_gen_id
            exported_gen_id = None
        else:
            g_status = "UNCONFIGURED"
            g_protected = False
            g_gen_id = None
            exported_gen_id = latest_exported_gen

        d_local_tier = {
            "status": "OK" if active_gen_id else "EMPTY",
            "generation_id": active_gen_id,
            "updated_at_utc": _safe_int(current_ptr.get("updated_at_utc")),
        }
        gdrive_tier = {
            "status": g_status,
            "off_device_protected": g_protected,
            "generation_id": g_gen_id,
            "exported_generation_id": exported_gen_id,
            "last_remote_confirmed_generation_id": (
                str(last_remote_dict["generation_id"])
                if last_remote_dict and last_remote_dict.get("generation_id")
                else None
            ),
            "last_remote_confirmed_at_utc": (
                _safe_int(last_remote_dict.get("confirmed_at_utc"))
                if last_remote_dict
                else None
            ),
        }

        return {
            "active_generation_id": active_gen_id,
            "last_daily_sync_utc": last_sync_utc,
            "last_daily_sync_status": last_sync_status,
            "peak_rss_mb": peak_rss_mb,
            "storage_tiers": {
                "d_local": d_local_tier,
                "e_mirror": mirror_tier,
                "gdrive": gdrive_tier,
            },
        }

    def _safe_read_heartbeat_artifacts(
        self,
        wh_dir: Path,
        db_active_gen_id: str | None,
    ) -> tuple[dict[str, Any], str | None]:
        try:
            return self._read_heartbeat_artifacts(wh_dir, db_active_gen_id), None
        except Exception as exc:
            fallback = {
                "active_generation_id": db_active_gen_id,
                "last_daily_sync_utc": None,
                "last_daily_sync_status": None,
                "peak_rss_mb": None,
                "storage_tiers": {
                    "d_local": {
                        "status": "DEGRADED",
                        "generation_id": db_active_gen_id,
                        "updated_at_utc": None,
                    },
                    "e_mirror": {
                        "status": "UNCONFIGURED",
                        "generation_id": None,
                        "verified_files": None,
                        "retained_count": 0,
                        "topology_class": None,
                    },
                    "gdrive": {
                        "status": "UNCONFIGURED",
                        "off_device_protected": False,
                        "generation_id": db_active_gen_id,
                        "exported_generation_id": None,
                        "last_remote_confirmed_generation_id": None,
                        "last_remote_confirmed_at_utc": None,
                    },
                },
            }
            return fallback, self._redact(f"Artifact read error: {exc}")

    def _extract_duckdb_rows(self, wh_dir: Path, duckdb_path: Path) -> dict[str, Any]:
        """Probe warehouse lock non-blockingly, read DuckDB read_only=True, and close."""
        _probe_warehouse_lock_free(wh_dir)
        conn = _duckdb_mod.connect(str(duckdb_path), read_only=True)
        try:
            tables = {
                str(r[0])
                for r in conn.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'main'"
                ).fetchall()
            }

            db_active_gen: str | None = None
            if "archive_generations" in tables:
                gen_row = conn.execute(
                    """
                    SELECT generation_id
                    FROM archive_generations
                    WHERE is_active = TRUE
                    ORDER BY created_at_utc DESC
                    LIMIT 1
                    """
                ).fetchone()
                if gen_row is not None:
                    db_active_gen = str(gen_row[0])

            camp_row = None
            campaign_profile_id = ""
            campaign_policy_sha = ""
            if "evaluation_campaigns" in tables:
                camp_cols = {
                    str(r[0])
                    for r in conn.execute(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'main'
                          AND table_name = 'evaluation_campaigns'
                        """
                    ).fetchall()
                }
                if {"profile_id", "champion_policy_sha256"} <= camp_cols:
                    camp_sql = """
                        SELECT campaign_id, campaign_name, status, champion_policy_id,
                               eligibility_policy_sha256, excluded_windows_json,
                               profile_id, champion_policy_sha256
                        FROM evaluation_campaigns
                        WHERE status = 'FROZEN'
                        ORDER BY
                            (CASE WHEN campaign_id = 'camp_bt7h_oos_2027q1' THEN 0 ELSE 1 END) ASC,
                            frozen_at_utc DESC NULLS LAST,
                            created_at_utc DESC
                        LIMIT 1
                    """
                else:
                    camp_sql = """
                        SELECT campaign_id, campaign_name, status, champion_policy_id,
                               eligibility_policy_sha256, excluded_windows_json,
                               NULL AS profile_id, NULL AS champion_policy_sha256
                        FROM evaluation_campaigns
                        WHERE status = 'FROZEN'
                        ORDER BY
                            (CASE WHEN campaign_id = 'camp_bt7h_oos_2027q1' THEN 0 ELSE 1 END) ASC,
                            frozen_at_utc DESC NULLS LAST,
                            created_at_utc DESC
                        LIMIT 1
                    """
                camp_row = conn.execute(camp_sql).fetchone()
                if camp_row is not None:
                    campaign_profile_id = str(camp_row[6]).strip() if camp_row[6] else ""
                    campaign_policy_sha = str(camp_row[7]).strip() if camp_row[7] else ""

            campaign_id = str(camp_row[0]) if camp_row is not None else None
            champion_policy_id = str(camp_row[3]) if camp_row is not None else None

            campaign_provider = "topstepx"
            campaign_live_mode = False
            outcome_rows: list[tuple[Any, ...]] = []
            schema_degraded = False
            schema_errors: list[str] = []
            if "action_outcomes" in tables and campaign_id and champion_policy_id:
                outcome_cols = {
                    str(r[0])
                    for r in conn.execute(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'main' AND table_name = 'action_outcomes'
                        """
                    ).fetchall()
                }
                has_scope_cols = {"provider", "live_mode"} <= outcome_cols
                has_dedup_cols = {"created_at_utc", "run_id"} <= outcome_cols
                has_exit_bar = "exit_bar_utc" in outcome_cols
                filter_profile = ("profile_id" in outcome_cols) and bool(campaign_profile_id)
                filter_policy_sha = (
                    "policy_spec_sha256" in outcome_cols
                ) and bool(campaign_policy_sha)

                if not has_dedup_cols:
                    outcome_rows = []
                    schema_degraded = True
                    schema_errors.append(
                        "action_outcomes missing required deduplication columns "
                        "(created_at_utc, run_id)"
                    )
                else:
                    outcome_sql = _outcome_query_sql(
                        has_scope=has_scope_cols,
                        has_exit_bar=has_exit_bar,
                        filter_profile=filter_profile,
                        filter_policy_sha=filter_policy_sha,
                    )
                    outcome_params: list[Any] = [campaign_id, champion_policy_id]
                    if has_scope_cols:
                        outcome_params.extend([campaign_provider, campaign_live_mode])
                    if filter_profile:
                        outcome_params.append(campaign_profile_id)
                    if filter_policy_sha:
                        outcome_params.append(campaign_policy_sha)
                    outcome_params.append(MAX_VALID_TS_UTC)

                    outcome_rows = conn.execute(outcome_sql, outcome_params).fetchall()

            rolls_completed = 0
            if "contract_rollover_ledger" in tables:
                roll_cols = {
                    str(r[0])
                    for r in conn.execute(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'main'
                          AND table_name = 'contract_rollover_ledger'
                        """
                    ).fetchall()
                }
                required_roll_cols = {
                    "provider",
                    "live_mode",
                    "root_symbol",
                    "timeframe",
                    "source_kind",
                    "roll_seq",
                    "revision_seq",
                    "roll_status",
                    "roll_decision_utc",
                }
                if required_roll_cols <= roll_cols:
                    roll_sql = """
                        WITH latest_rolls AS (
                            SELECT provider, live_mode, root_symbol, timeframe,
                                   source_kind, roll_seq, roll_status, roll_decision_utc
                            FROM contract_rollover_ledger
                            WHERE provider = ? AND live_mode = ?
                            QUALIFY ROW_NUMBER() OVER (
                                PARTITION BY provider, live_mode, root_symbol,
                                             timeframe, source_kind, roll_seq
                                ORDER BY revision_seq DESC
                            ) = 1
                        )
                        SELECT COUNT(
                            DISTINCT (provider, live_mode, root_symbol,
                                      timeframe, source_kind, roll_seq)
                        )
                        FROM latest_rolls
                        WHERE roll_status IN ('COMPLETED', 'COMMITTED')
                          AND roll_decision_utc > ?
                    """
                    roll_row = conn.execute(
                        roll_sql,
                        [
                            campaign_provider,
                            campaign_live_mode,
                            INSPECTED_OCT_DEC_2026_END_UTC,
                        ],
                    ).fetchone()
                    if roll_row is not None and roll_row[0] is not None:
                        rolls_completed = int(roll_row[0])
                else:
                    rolls_completed = 0
                    schema_degraded = True
                    schema_errors.append(
                        "contract_rollover_ledger missing required revision/scope columns"
                    )

            registry_rows: list[tuple[Any, ...]] = []
            if "strategy_registry" in tables:
                if campaign_id:
                    registry_rows = conn.execute(
                        """
                        SELECT policy_id, state, transition_reason, updated_at_utc
                        FROM strategy_registry
                        WHERE campaign_id = ?
                        ORDER BY updated_at_utc DESC
                        """,
                        [campaign_id],
                    ).fetchall()
                else:
                    registry_rows = conn.execute(
                        """
                        SELECT policy_id, state, transition_reason, updated_at_utc
                        FROM strategy_registry
                        ORDER BY updated_at_utc DESC
                        """
                    ).fetchall()

            policy_rows: list[tuple[Any, ...]] = []
            if "policy_definitions" in tables:
                policy_rows = conn.execute(
                    """
                    SELECT policy_id, policy_version, policy_status, is_executable,
                           spec_completeness_status, mgc_role, incompleteness_reason,
                           updated_at_utc
                    FROM policy_definitions
                    ORDER BY policy_id ASC
                    """
                ).fetchall()

            eval_runs: list[tuple[Any, ...]] = []
            v09_row: tuple[Any, ...] | None = None
            cusum_row: tuple[Any, ...] | None = None
            if "evaluation_runs" in tables:
                base_select = """
                    SELECT eval_run_id, campaign_id, run_kind, champion_policy_id,
                           challenger_policy_id, outcome_status, n_groups, pbo_value,
                           pbo_status, psi_value, psi_status, summary_json, created_at_utc
                    FROM evaluation_runs
                """
                if campaign_id:
                    eval_runs = conn.execute(
                        base_select
                        + " WHERE campaign_id = ?"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 10",
                        [campaign_id],
                    ).fetchall()
                    v09_row = conn.execute(
                        base_select
                        + " WHERE campaign_id = ? AND run_kind = 'V09_HISTORICAL_REPLAY'"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 1",
                        [campaign_id],
                    ).fetchone()
                    cusum_row = conn.execute(
                        base_select
                        + " WHERE campaign_id = ? AND run_kind = 'S05_CUSUM_MONITOR'"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 1",
                        [campaign_id],
                    ).fetchone()
                else:
                    eval_runs = conn.execute(
                        base_select + " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 10"
                    ).fetchall()
                    v09_row = conn.execute(
                        base_select
                        + " WHERE run_kind = 'V09_HISTORICAL_REPLAY'"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 1"
                    ).fetchone()
                    cusum_row = conn.execute(
                        base_select
                        + " WHERE run_kind = 'S05_CUSUM_MONITOR'"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 1"
                    ).fetchone()

            return {
                "tables": tables,
                "db_active_gen": db_active_gen,
                "camp_row": camp_row,
                "outcome_rows": outcome_rows,
                "rolls_completed": rolls_completed,
                "schema_degraded": schema_degraded,
                "schema_errors": schema_errors,
                "registry_rows": registry_rows,
                "policy_rows": policy_rows,
                "eval_runs": eval_runs,
                "v09_row": v09_row,
                "cusum_row": cusum_row,
            }
        finally:
            try:
                conn.close()
            except Exception as close_exc:  # pragma: no cover - defensive close
                _ = self._redact(str(close_exc))

    def _build_snapshot_sync(self) -> dict[str, Any]:
        now_ts = int(self._clock())
        wh_dir = self.warehouse_dir
        duckdb_path = wh_dir / "catalog" / "warehouse.duckdb"

        if not duckdb_path.is_file():
            base_hb, hb_err = self._safe_read_heartbeat_artifacts(wh_dir, None)
            err_msg = self._redact(f"Warehouse DuckDB not found at {duckdb_path}")
            if hb_err:
                err_msg = f"{err_msg}; {hb_err}"
            return {
                "heartbeat": {
                    **base_hb,
                    "warehouse_status": "NOT_FOUND",
                    "storage_tiers": {
                        **base_hb["storage_tiers"],
                        "d_local": {**base_hb["storage_tiers"]["d_local"], "status": "NOT_FOUND"},
                    },
                    "stale_cache": False,
                    "checked_at_utc": now_ts,
                    "error": err_msg,
                },
                "campaign": _empty_campaign_payload(),
                "policies": [],
                "evaluations": _empty_evaluations_payload(),
            }

        if _duckdb_mod is None:
            base_hb, _ = self._safe_read_heartbeat_artifacts(wh_dir, None)
            return {
                "heartbeat": {
                    **base_hb,
                    "warehouse_status": "DEGRADED",
                    "stale_cache": False,
                    "checked_at_utc": now_ts,
                    "error": "duckdb package unavailable in backend runtime",
                },
                "campaign": _empty_campaign_payload(),
                "policies": [],
                "evaluations": _empty_evaluations_payload(),
            }

        # Step 1 (P1-08 / P1-001): Acquire non-blocking OS lock, extract SQL rows,
        # close DuckDB & release OS lock BEFORE reading JSON artifacts.
        try:
            db_data = self._extract_duckdb_rows(wh_dir, duckdb_path)
        except Exception as exc:
            base_hb, _ = self._safe_read_heartbeat_artifacts(wh_dir, None)
            is_lock = _is_duckdb_lock_error(exc)
            return {
                "heartbeat": {
                    **base_hb,
                    "warehouse_status": "LOCK_BUSY" if is_lock else "DEGRADED",
                    "stale_cache": False,
                    "checked_at_utc": now_ts,
                    "error": self._redact(str(exc)),
                },
                "campaign": _empty_campaign_payload(),
                "policies": [],
                "evaluations": _empty_evaluations_payload(),
            }

        # Step 2: Read disk JSON artifacts after DuckDB connection is already closed.
        hb, hb_err = self._safe_read_heartbeat_artifacts(wh_dir, db_data["db_active_gen"])
        ledger = _read_json_file(wh_dir / "ops" / "milestone_alerts_sent.json") or {}
        ledger_campaigns = ledger.get("campaigns")
        ledger_campaigns_dict = ledger_campaigns if isinstance(ledger_campaigns, dict) else {}

        tables: set[str] = db_data["tables"]
        missing_tables = sorted(REQUIRED_WP5A_TABLES - tables)
        schema_errors: list[str] = list(db_data.get("schema_errors") or [])
        warehouse_status = (
            "DEGRADED"
            if (missing_tables or db_data.get("schema_degraded") or hb_err)
            else "OK"
        )
        err_parts: list[str] = []
        if missing_tables:
            err_parts.append(f"Missing warehouse tables: {', '.join(missing_tables)}")
        err_parts.extend(schema_errors)
        if hb_err:
            err_parts.append(hb_err)

        campaign_payload, clean_filled_pnls = self._build_campaign_payload(
            db_data["camp_row"],
            db_data["outcome_rows"],
            db_data["rolls_completed"],
            ledger_campaigns_dict,
        )
        policies_payload = self._build_policies_payload(
            db_data["policy_rows"],
            db_data["registry_rows"],
            champion_policy_id=campaign_payload["champion_policy_id"],
        )
        evaluations_payload = self._build_evaluations_payload(
            db_data["eval_runs"],
            db_data["v09_row"],
            db_data["cusum_row"],
            n_groups=int(campaign_payload["n_groups"]),
            clean_filled_pnls=clean_filled_pnls,
        )

        return {
            "heartbeat": {
                **hb,
                "warehouse_status": warehouse_status,
                "stale_cache": False,
                "checked_at_utc": now_ts,
                "error": "; ".join(err_parts) if err_parts else None,
            },
            "campaign": campaign_payload,
            "policies": policies_payload,
            "evaluations": evaluations_payload,
        }

    def _build_campaign_payload(
        self,
        camp_row: tuple[Any, ...] | None,
        outcome_rows: list[tuple[Any, ...]],
        rolls_completed: int,
        ledger_campaigns: dict[str, Any],
    ) -> tuple[dict[str, Any], list[float]]:
        if camp_row is None:
            return _empty_campaign_payload(), []

        campaign_id = str(camp_row[0])
        campaign_name = str(camp_row[1])
        camp_status = str(camp_row[2])
        champion_policy_id = str(camp_row[3])
        elig_sha = str(camp_row[4])
        try:
            excluded_windows_raw = json.loads(str(camp_row[5] or "[]"))
            excluded_windows = (
                [str(w) for w in excluded_windows_raw]
                if isinstance(excluded_windows_raw, list)
                else [INSPECTED_OCT_DEC_2026_LABEL]
            )
        except ValueError:
            excluded_windows = [INSPECTED_OCT_DEC_2026_LABEL]
        if INSPECTED_OCT_DEC_2026_LABEL not in excluded_windows:
            excluded_windows.insert(0, INSPECTED_OCT_DEC_2026_LABEL)

        opp_ids: set[str] = set()
        globex_days_set: set[str] = set()
        active_weeks_set: set[str] = set()
        wins = 0
        losses = 0
        excluded_count = 0
        clean_filled_entries: list[tuple[int, int, float]] = []

        for opp_id, decision_ts_raw, exit_bar_raw, out_status, net_pnl in outcome_rows:
            ts = _safe_int(decision_ts_raw)
            if ts is None:
                continue
            if ts <= INSPECTED_OCT_DEC_2026_END_UTC:
                if ts >= INSPECTED_OCT_DEC_2026_START_UTC:
                    excluded_count += 1
                continue
            day_week = _globex_iso_week(ts)
            if day_week is None:
                continue
            day_str, week_str = day_week
            opp_ids.add(str(opp_id))
            globex_days_set.add(day_str)
            active_weeks_set.add(week_str)
            if str(out_status) in {"FILLED", "FILLED_CLOSED"} and net_pnl is not None:
                pnl_val = _safe_float(net_pnl)
                if pnl_val is None:
                    continue
                exit_ts = _safe_int(exit_bar_raw)
                close_ts = exit_ts if exit_ts is not None else ts
                clean_filled_entries.append((close_ts, ts, pnl_val))
                if pnl_val > 0.0:
                    wins += 1
                else:
                    losses += 1

        clean_filled_entries.sort(key=lambda item: (item[0], item[1]))
        clean_filled_pnls = [item[2] for item in clean_filled_entries]

        n_groups = len(opp_ids)
        globex_days = len(globex_days_set)
        active_weeks = len(active_weeks_set)
        minority_class = min(wins, losses)

        s01_ready = (
            n_groups >= 30
            and active_weeks >= 8
            and globex_days >= 10
            and wins >= 8
            and losses >= 8
        )
        wp5b_ready = n_groups >= 60 and active_weeks >= 16 and minority_class >= 15
        wp5c_ready = n_groups >= 200 and active_weeks >= 45 and rolls_completed >= 2

        raw_sent = ledger_campaigns.get(campaign_id)
        alerts_sent: dict[str, Any] = {}
        if isinstance(raw_sent, dict):
            for milestone_key, rec in raw_sent.items():
                if not isinstance(rec, dict):
                    continue
                channels = rec.get("channels")
                safe_channels: dict[str, Any] = {}
                if isinstance(channels, dict):
                    for ch_name, ch_val in channels.items():
                        if isinstance(ch_val, dict):
                            safe_channels[str(ch_name)] = {
                                "status": str(ch_val.get("status") or "UNKNOWN"),
                            }
                alerts_sent[str(milestone_key)] = {
                    "milestone": str(rec.get("milestone") or milestone_key),
                    "sent_at_utc": _safe_int(rec.get("sent_at_utc")),
                    "channels": safe_channels,
                }

        return (
            {
                "campaign_id": campaign_id,
                "campaign_name": campaign_name,
                "status": camp_status,
                "champion_policy_id": champion_policy_id,
                "eligibility_policy_sha256": elig_sha,
                "excluded_windows": excluded_windows,
                "n_groups": n_groups,
                "targets": dict(MILESTONE_TARGETS),
                "active_weeks": active_weeks,
                "globex_days": globex_days,
                "wins": wins,
                "losses": losses,
                "minority_class_count": minority_class,
                "rolls_completed": rolls_completed,
                "excluded_oct_dec_2026_count": excluded_count,
                "milestones_ready": {
                    "S01_READY": s01_ready,
                    "WP5B_READY": wp5b_ready,
                    "WP5C_READY": wp5c_ready,
                },
                "milestone_alerts_sent": alerts_sent,
            },
            clean_filled_pnls,
        )

    def _build_policies_payload(
        self,
        policy_rows: list[tuple[Any, ...]],
        registry_rows: list[tuple[Any, ...]],
        *,
        champion_policy_id: str | None,
    ) -> list[dict[str, Any]]:
        registry_map: dict[str, tuple[str, str | None, int]] = {}
        for pid, st, reason, upd in registry_rows:
            pid_s = str(pid)
            if pid_s not in registry_map:
                registry_map[pid_s] = (
                    str(st),
                    self._redact(str(reason)) if reason is not None else None,
                    int(upd) if upd is not None else 0,
                )

        out: list[dict[str, Any]] = []
        for (
            policy_id,
            policy_version,
            policy_status,
            is_executable,
            spec_status,
            mgc_role,
            incomp_reason,
            updated_at,
        ) in policy_rows:
            pid = str(policy_id)
            exec_bool = bool(is_executable)
            comp_str = str(spec_status)
            barred = (not exec_bool) or (comp_str == "INCOMPLETE_POLICY_SPEC")
            reg = registry_map.get(pid)
            if reg is not None:
                promo_state, trans_reason, reg_upd = reg
            elif barred:
                promo_state = "INSUFFICIENT_EVIDENCE"
                trans_reason = (
                    self._redact(str(incomp_reason))
                    if incomp_reason
                    else "Barred incomplete policy spec"
                )
                reg_upd = int(updated_at)
            elif champion_policy_id and pid == champion_policy_id:
                promo_state = "ACTIVE"
                trans_reason = "Campaign baseline champion"
                reg_upd = int(updated_at)
            else:
                promo_state = "EVALUATING"
                trans_reason = None
                reg_upd = int(updated_at)

            out.append(
                {
                    "policy_id": pid,
                    "policy_version": str(policy_version),
                    "policy_status": str(policy_status),
                    "is_executable": exec_bool,
                    "spec_completeness_status": comp_str,
                    "mgc_role": str(mgc_role),
                    "incompleteness_reason": (
                        self._redact(str(incomp_reason))
                        if incomp_reason is not None
                        else None
                    ),
                    "barred": barred,
                    "state": promo_state,
                    "transition_reason": trans_reason,
                    "updated_at_utc": max(int(updated_at), reg_upd),
                }
            )
        return out

    def _serialize_eval_row(self, row: tuple[Any, ...]) -> dict[str, Any]:
        (
            eval_run_id,
            run_campaign_id,
            run_kind,
            champ_pid,
            chal_pid,
            out_status,
            run_n_groups,
            pbo_val,
            pbo_stat,
            psi_val,
            psi_stat,
            summary_raw,
            created_ts,
        ) = row
        summary = self._sanitize_eval_summary(str(summary_raw or "{}"))
        return {
            "eval_run_id": str(eval_run_id),
            "campaign_id": str(run_campaign_id),
            "run_kind": str(run_kind),
            "champion_policy_id": str(champ_pid),
            "challenger_policy_id": str(chal_pid) if chal_pid is not None else None,
            "outcome_status": str(out_status),
            "n_groups": int(run_n_groups),
            "pbo_value": _safe_float(pbo_val),
            "pbo_status": str(pbo_stat),
            "psi_value": _safe_float(psi_val),
            "psi_status": str(psi_stat),
            "summary": summary,
            "created_at_utc": int(created_ts),
        }

    def _build_evaluations_payload(
        self,
        eval_runs: list[tuple[Any, ...]],
        v09_row: tuple[Any, ...] | None,
        cusum_row: tuple[Any, ...] | None,
        *,
        n_groups: int,
        clean_filled_pnls: list[float],
    ) -> dict[str, Any]:
        payload = _empty_evaluations_payload()

        # Rolling 20-trade and 25-trade independent descriptive alerts (splits.py:219-258)
        w20 = _build_rolling_window_summary(clean_filled_pnls, 20)
        w25 = _build_rolling_window_summary(clean_filled_pnls, 25)
        combined_codes = list(dict.fromkeys([*w20["warning_codes"], *w25["warning_codes"]]))
        if w20["status"] == "DESCRIPTIVE_WARNING" or w25["status"] == "DESCRIPTIVE_WARNING":
            rolling_status = "DESCRIPTIVE_WARNING"
        elif w20["status"] == "OK":
            rolling_status = "OK"
        else:
            rolling_status = "INSUFFICIENT_TRADES"

        tail_for_display = w25 if w25["status"] != "INSUFFICIENT_TRADES" else w20
        if tail_for_display["status"] == "INSUFFICIENT_TRADES":
            sample_size = len(clean_filled_pnls[-25:])
            disp_wr = (
                round(
                    100.0
                    * sum(1 for x in clean_filled_pnls[-25:] if x > 0.0)
                    / sample_size,
                    2,
                )
                if sample_size > 0
                else None
            )
            disp_pnl = round(sum(clean_filled_pnls[-25:]), 2)
        else:
            sample_size = int(tail_for_display["observed_trades"])
            disp_wr = tail_for_display["win_rate_pct"]
            disp_pnl = round(float(tail_for_display["rolling_net_pnl_dollars"]), 2)

        payload["rolling_20_25"] = {
            "status": rolling_status,
            "sample_size": sample_size,
            "window_size": 25,
            "min_sample": 20,
            "win_rate_pct": disp_wr,
            "net_pnl_dollars": disp_pnl,
            "warning_codes": combined_codes,
            "window_20": w20,
            "window_25": w25,
            "auto_mutate_strategy": False,
        }

        latest_runs = [self._serialize_eval_row(row) for row in eval_runs[:10]]
        v09_replay: dict[str, Any] | None = None
        if v09_row is not None:
            v09_entry = self._serialize_eval_row(v09_row)
            v09_sum = v09_entry["summary"]
            v09_replay = {
                "eval_run_id": v09_entry["eval_run_id"],
                "outcome_status": v09_entry["outcome_status"],
                "claim_id": v09_sum.get("claim_id"),
                "provenance_label": v09_sum.get("provenance_label"),
                "blocks_fresh_shadow_capture": bool(
                    v09_sum.get("blocks_fresh_shadow_capture", False)
                ),
                "legacy_filled": v09_sum.get("legacy_filled"),
                "legacy_net_pnl": v09_sum.get("legacy_net_pnl"),
                "active_filled": v09_sum.get("active_filled"),
                "active_net_pnl": v09_sum.get("active_net_pnl"),
                "cutoff_divergence_count": v09_sum.get("cutoff_divergence_count"),
                "mismatch_reasons": (
                    list(v09_sum["mismatch_reasons"])
                    if isinstance(v09_sum.get("mismatch_reasons"), list)
                    else []
                ),
                "created_at_utc": v09_entry["created_at_utc"],
            }

        if n_groups < 60:
            cusum_block = {
                "status": "DATA_GATED",
                "detail_status": "DATA_GATED",
                "observed_count": n_groups,
                "required_n_groups": 60,
                "max_c_pos": 0.0,
                "max_c_neg": 0.0,
                "first_alert_index": None,
                "h_threshold": None,
                "k_allowance": None,
                "auto_mutate_strategy": False,
                "requires_owner_review": True,
            }
        elif cusum_row is not None:
            cusum_entry = self._serialize_eval_row(cusum_row)
            raw_cusum_status = str(cusum_entry["outcome_status"])
            csum = cusum_entry["summary"]
            if raw_cusum_status.startswith("DRIFT_ALERT"):
                ui_cusum_status = "DRIFT_ALERT"
            elif raw_cusum_status == "IN_CONTROL":
                ui_cusum_status = "IN_CONTROL"
            else:
                ui_cusum_status = "DATA_GATED"
            cusum_block = {
                "status": ui_cusum_status,
                "detail_status": raw_cusum_status,
                "observed_count": int(cusum_entry["n_groups"]),
                "required_n_groups": 60,
                "max_c_pos": _safe_float(csum.get("max_c_pos")) or 0.0,
                "max_c_neg": _safe_float(csum.get("max_c_neg")) or 0.0,
                "first_alert_index": _safe_int(csum.get("first_alert_index")),
                "h_threshold": _safe_float(csum.get("h_threshold")),
                "k_allowance": _safe_float(csum.get("k_allowance")),
                "auto_mutate_strategy": False,
                "requires_owner_review": True,
            }
        else:
            cusum_block = {
                "status": "DATA_GATED",
                "detail_status": "PENDING_RUN",
                "observed_count": n_groups,
                "required_n_groups": 60,
                "max_c_pos": 0.0,
                "max_c_neg": 0.0,
                "first_alert_index": None,
                "h_threshold": None,
                "k_allowance": None,
                "auto_mutate_strategy": False,
                "requires_owner_review": True,
            }

        payload["latest_runs"] = latest_runs
        payload["v09_replay"] = v09_replay
        payload["wp5b_cusum"] = cusum_block
        payload["auto_mutate_strategy"] = False
        return payload
