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
CAMPAIGN_ID_LEGACY_V2 = "camp_bt7h_oos_2027q1"
CAMPAIGN_ID_V3_FUT = "camp_bt7h_v3_fut_2027q1"
CAMPAIGN_ID_V3_FX = "camp_bt7h_v3_fx_2027q1"
DEFAULT_FUT_ROOTS: tuple[str, ...] = ("MES", "MNQ", "MYM", "MGC")
DEFAULT_FX_ROOTS: tuple[str, ...] = ("6E", "6B", "6A")
INSPECTED_OCT_DEC_2026_LABEL = "INSPECTED_OCT_DEC_2026"
INSPECTED_OCT_DEC_2026_START_UTC = int(datetime(2026, 10, 1, 0, 0, 0, tzinfo=UTC).timestamp())
INSPECTED_OCT_DEC_2026_END_UTC = int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())
INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC = int(
    datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC).timestamp()
)
MAX_VALID_TS_UTC = 4_102_444_800  # 2100-01-01T00:00:00Z
_STICKY_INSPECTED_TAGS = frozenset({INSPECTED_OCT_DEC_2026_LABEL, "INSPECTED_AD_HOC"})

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


def _empty_campaigns_by_asset() -> dict[str, dict[str, Any] | None]:
    return {"fut": None, "fx": None, "legacy_v2": None}


def _empty_shadow_capture_heartbeat(active_gen_id: str | None = None) -> dict[str, Any]:
    return {
        "enabled": False,
        "status": None,
        "lifecycle_mode": None,
        "post_restore_dispatch_armed": False,
        "active_generation_id": active_gen_id,
        "last_attempt_utc": None,
        "last_attempt_status": None,
        "last_successful_capture_utc": None,
        "fut_rows_written": 0,
        "fx_rows_written": 0,
        "inspected_rows_total": 0,
        "clean_oos_rows_total": 0,
        "per_campaign_verified": {},
        "per_root_degraded_count": 0,
    }


def _parse_excluded_windows(
    raw_json: str | None,
) -> tuple[list[str], list[tuple[str, int, int]]]:
    labels: list[str] = []
    ranges: list[tuple[str, int, int]] = [
        (
            INSPECTED_OCT_DEC_2026_LABEL,
            INSPECTED_OCT_DEC_2026_START_UTC,
            INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
        )
    ]
    try:
        raw = json.loads(str(raw_json or "[]"))
    except ValueError:
        raw = []
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, str):
                lbl = item.strip()
                if lbl and lbl not in labels:
                    labels.append(lbl)
            elif isinstance(item, (list, tuple)) and len(item) >= 3:
                lbl = str(item[0]).strip()
                start_ts = _safe_int(item[1])
                end_ts = _safe_int(item[2])
                if lbl and lbl not in labels:
                    labels.append(lbl)
                if lbl and start_ts is not None and end_ts is not None and start_ts < end_ts:
                    ranges.append((lbl, start_ts, end_ts))
    if INSPECTED_OCT_DEC_2026_LABEL not in labels:
        labels.insert(0, INSPECTED_OCT_DEC_2026_LABEL)
    return labels, ranges


def _classify_campaign_window(
    ts_utc: int,
    *,
    existing_window_tag: str | None = None,
    frozen_at_utc: int | None = None,
    activated_at_utc: int | None = None,
    campaign_end_utc: int | None = None,
    observation_cutoff_utc: int = MAX_VALID_TS_UTC,
    excluded_ranges: list[tuple[str, int, int]] | None = None,
) -> str:
    """Unified 6-state UTC eligibility classifier matching research/eval/campaign.py (DR-005)."""
    if existing_window_tag in _STICKY_INSPECTED_TAGS:
        return str(existing_window_tag)
    ranges = excluded_ranges or [
        (
            INSPECTED_OCT_DEC_2026_LABEL,
            INSPECTED_OCT_DEC_2026_START_UTC,
            INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
        )
    ]
    for lbl, start_ts, end_excl_ts in ranges:
        if start_ts <= ts_utc < end_excl_ts:
            return (
                INSPECTED_OCT_DEC_2026_LABEL
                if lbl == INSPECTED_OCT_DEC_2026_LABEL
                else "INSPECTED_AD_HOC"
            )
    if ts_utc < INSPECTED_OCT_DEC_2026_START_UTC:
        return "PRE_WINDOW"
    clean_start_utc = max(
        INSPECTED_OCT_DEC_2026_END_EXCLUSIVE_UTC,
        frozen_at_utc if frozen_at_utc is not None else 0,
        activated_at_utc if activated_at_utc is not None else 0,
    )
    if ts_utc < clean_start_utc:
        return "PRE_ACTIVATION"
    if ts_utc > observation_cutoff_utc or (
        campaign_end_utc is not None and ts_utc >= campaign_end_utc
    ):
        return "POST_WINDOW"
    return "CLEAN_OOS_2027"


def _default_roots_for_campaign(campaign_id: str) -> tuple[str, ...]:
    if campaign_id == CAMPAIGN_ID_V3_FX:
        return DEFAULT_FX_ROOTS
    if campaign_id in {CAMPAIGN_ID_V3_FUT, CAMPAIGN_ID_LEGACY_V2}:
        return DEFAULT_FUT_ROOTS
    return ()


def _parse_json_str_list(raw_json: Any) -> list[str]:
    if not raw_json:
        return []
    try:
        parsed = json.loads(str(raw_json))
    except ValueError:
        return []
    if not isinstance(parsed, list):
        return []
    return [str(x).strip() for x in parsed if str(x).strip()]


def _fetch_campaign_outcomes(
    conn: Any,
    *,
    campaign_id: str,
    policy_id: str,
    provider: str,
    live_mode: bool,
    profile_id: str,
    policy_spec_sha256: str,
    capture_horizon_utc: int,
    outcome_cols: set[str],
) -> list[tuple[Any, ...]]:
    """Fetch deduplicated action_outcomes using static parameterized SQL (zero S608)."""
    has_scope = {"provider", "live_mode"} <= outcome_cols
    has_exit_bar = "exit_bar_utc" in outcome_cols
    has_window_tag = "window_tag" in outcome_cols
    has_outcome_avail = "outcome_available_at_utc" in outcome_cols
    filter_profile = ("profile_id" in outcome_cols) and bool(profile_id)
    filter_policy_sha = ("policy_spec_sha256" in outcome_cols) and bool(policy_spec_sha256)

    if (
        has_scope
        and has_exit_bar
        and has_window_tag
        and has_outcome_avail
        and filter_profile
        and filter_policy_sha
    ):
        return conn.execute(
            """
            WITH deduped AS (
                SELECT opportunity_id, decision_time_utc, exit_bar_utc,
                       outcome_status, net_pnl_dollars, window_tag,
                       outcome_available_at_utc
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
                   outcome_status, net_pnl_dollars, window_tag,
                   outcome_available_at_utc
            FROM deduped
            ORDER BY COALESCE(exit_bar_utc, decision_time_utc) ASC,
                     decision_time_utc ASC
            """,
            [
                campaign_id,
                policy_id,
                provider,
                live_mode,
                profile_id,
                policy_spec_sha256,
                capture_horizon_utc,
            ],
        ).fetchall()

    cur = conn.execute(
        "SELECT * FROM action_outcomes WHERE campaign_id = ? AND policy_id = ?",
        [campaign_id, policy_id],
    )
    col_names = [str(desc[0]) for desc in (cur.description or ())]
    col_idx = {name: i for i, name in enumerate(col_names)}

    opp_i = col_idx["opportunity_id"]
    dec_i = col_idx["decision_time_utc"]
    stat_i = col_idx["outcome_status"]
    pnl_i = col_idx["net_pnl_dollars"]
    created_i = col_idx["created_at_utc"]
    run_i = col_idx["run_id"]
    prov_i = col_idx.get("provider")
    live_i = col_idx.get("live_mode")
    prof_i = col_idx.get("profile_id")
    sha_i = col_idx.get("policy_spec_sha256")
    exit_i = col_idx.get("exit_bar_utc")
    tag_i = col_idx.get("window_tag")
    avail_i = col_idx.get("outcome_available_at_utc")

    latest_by_opp: dict[str, tuple[tuple[int, str], tuple[Any, ...]]] = {}
    for raw_row in cur.fetchall():
        if has_scope and prov_i is not None and live_i is not None:
            if str(raw_row[prov_i]) != provider or bool(raw_row[live_i]) != live_mode:
                continue
        if filter_profile and prof_i is not None and str(raw_row[prof_i]) != profile_id:
            continue
        if filter_policy_sha and sha_i is not None and str(raw_row[sha_i]) != policy_spec_sha256:
            continue
        dec_ts = _safe_int(raw_row[dec_i])
        if dec_ts is None or dec_ts > capture_horizon_utc:
            continue
        opp_key = str(raw_row[opp_i])
        sort_key = (_safe_int(raw_row[created_i]) or 0, str(raw_row[run_i] or ""))
        prev = latest_by_opp.get(opp_key)
        if prev is None or sort_key > prev[0]:
            projected = (
                raw_row[opp_i],
                raw_row[dec_i],
                raw_row[exit_i] if exit_i is not None else None,
                raw_row[stat_i],
                raw_row[pnl_i],
                raw_row[tag_i] if tag_i is not None else None,
                raw_row[avail_i] if avail_i is not None else None,
            )
            latest_by_opp[opp_key] = (sort_key, projected)

    rows = [entry[1] for entry in latest_by_opp.values()]
    rows.sort(
        key=lambda r: (
            _safe_int(r[2]) if r[2] is not None else (_safe_int(r[1]) or 0),
            _safe_int(r[1]) or 0,
        )
    )
    return rows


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
                    last_sc = merged.get("heartbeat", {}).get("shadow_capture")
                    merged["heartbeat"] = {
                        **snapshot["heartbeat"],
                        "active_generation_id": (
                            snapshot["heartbeat"]["active_generation_id"]
                            or self._last_ok_snapshot["heartbeat"]["active_generation_id"]
                        ),
                        "shadow_capture": (
                            last_sc
                            if isinstance(last_sc, dict)
                            else snapshot["heartbeat"].get("shadow_capture")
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
                "campaigns_by_asset": _empty_campaigns_by_asset(),
            }

    def _read_shadow_capture_telemetry(
        self,
        wh_dir: Path,
        active_gen_id: str | None,
        receipt: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Read allowlisted shadow-capture state from ops/shadow_capture_state.json + receipt."""
        sc = _empty_shadow_capture_heartbeat(active_gen_id)
        state = _read_json_file(wh_dir / "ops" / "shadow_capture_state.json") or {}

        receipt_stage = receipt.get("shadow_capture") if isinstance(receipt, dict) else None
        receipt_status: str | None = None
        receipt_campaigns: dict[str, Any] = {}
        if isinstance(receipt_stage, dict):
            raw_rs = receipt_stage.get("status")
            if raw_rs is not None:
                receipt_status = str(raw_rs)
            meta = receipt_stage.get("metadata")
            if isinstance(meta, dict) and isinstance(meta.get("campaigns"), dict):
                receipt_campaigns = meta["campaigns"]

        raw_lifecycle = state.get("lifecycle_mode")
        if isinstance(raw_lifecycle, str) and raw_lifecycle.strip():
            sc["lifecycle_mode"] = raw_lifecycle.strip()
        sc["post_restore_dispatch_armed"] = bool(state.get("post_restore_dispatch_armed", False))

        raw_state_gen = state.get("active_generation_id")
        if active_gen_id is None and isinstance(raw_state_gen, str) and raw_state_gen.strip():
            sc["active_generation_id"] = raw_state_gen.strip()

        sc["last_attempt_utc"] = _safe_int(state.get("last_attempt_utc"))
        raw_last_attempt_status = state.get("last_attempt_status")
        if isinstance(raw_last_attempt_status, str) and raw_last_attempt_status.strip():
            sc["last_attempt_status"] = raw_last_attempt_status.strip()
        sc["last_successful_capture_utc"] = _safe_int(state.get("last_successful_capture_utc"))

        if receipt_status is not None:
            sc["status"] = receipt_status
            sc["enabled"] = receipt_status != "SKIPPED_DISABLED"
        else:
            sc["status"] = sc["last_attempt_status"]
            if "enabled" in state:
                sc["enabled"] = bool(state.get("enabled"))
            elif sc["last_attempt_status"] is not None:
                sc["enabled"] = sc["last_attempt_status"] != "SKIPPED_DISABLED"

        per_campaign_verified: dict[str, bool] = {}
        state_campaigns = state.get("campaigns")
        if isinstance(state_campaigns, dict):
            for cid, cinfo in state_campaigns.items():
                if isinstance(cinfo, dict) and "verified" in cinfo:
                    per_campaign_verified[str(cid)] = bool(cinfo["verified"])
        for cid, cinfo in receipt_campaigns.items():
            if isinstance(cinfo, dict) and "verified" in cinfo:
                per_campaign_verified[str(cid)] = bool(cinfo["verified"])
        sc["per_campaign_verified"] = per_campaign_verified

        degraded_count = 0
        if receipt_campaigns:
            for cinfo in receipt_campaigns.values():
                if isinstance(cinfo, dict) and isinstance(cinfo.get("degraded_roots"), dict):
                    degraded_count += len(cinfo["degraded_roots"])
        elif isinstance(state_campaigns, dict):
            for cinfo in state_campaigns.values():
                if isinstance(cinfo, dict) and isinstance(cinfo.get("degraded_roots"), dict):
                    degraded_count += len(cinfo["degraded_roots"])
        if degraded_count == 0 and _safe_int(state.get("per_root_degraded_count")):
            degraded_count = max(0, _safe_int(state.get("per_root_degraded_count")) or 0)
        sc["per_root_degraded_count"] = degraded_count

        fut_rc = receipt_campaigns.get(CAMPAIGN_ID_V3_FUT)
        fx_rc = receipt_campaigns.get(CAMPAIGN_ID_V3_FX)
        sc["fut_rows_written"] = (
            max(0, _safe_int(fut_rc.get("outcome_row_count")) or 0)
            if isinstance(fut_rc, dict) and fut_rc.get("outcome_row_count") is not None
            else max(0, _safe_int(state.get("fut_rows_written")) or 0)
        )
        sc["fx_rows_written"] = (
            max(0, _safe_int(fx_rc.get("outcome_row_count")) or 0)
            if isinstance(fx_rc, dict) and fx_rc.get("outcome_row_count") is not None
            else max(0, _safe_int(state.get("fx_rows_written")) or 0)
        )
        sc["inspected_rows_total"] = max(0, _safe_int(state.get("inspected_rows_total")) or 0)
        sc["clean_oos_rows_total"] = max(0, _safe_int(state.get("clean_oos_rows_total")) or 0)
        return sc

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

        shadow_capture = self._read_shadow_capture_telemetry(wh_dir, active_gen_id, receipt)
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
            "shadow_capture": shadow_capture,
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
                "shadow_capture": _empty_shadow_capture_heartbeat(db_active_gen_id),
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
            capture_horizon_utc = MAX_VALID_TS_UTC
            if "archive_generations" in tables:
                gen_cols = {
                    str(r[0])
                    for r in conn.execute(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'main'
                          AND table_name = 'archive_generations'
                        """
                    ).fetchall()
                }
                if "capture_horizon_utc" in gen_cols:
                    gen_row = conn.execute(
                        """
                        SELECT generation_id, capture_horizon_utc
                        FROM archive_generations
                        WHERE is_active = TRUE
                        ORDER BY created_at_utc DESC
                        LIMIT 1
                        """
                    ).fetchone()
                    if gen_row is not None:
                        db_active_gen = str(gen_row[0])
                        gen_horizon = _safe_int(gen_row[1])
                        if gen_horizon is not None and gen_horizon > 0:
                            capture_horizon_utc = gen_horizon
                else:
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

            camp_rows: list[tuple[Any, ...]] = []
            camp_col_order = (
                "campaign_id",
                "campaign_name",
                "status",
                "champion_policy_id",
                "eligibility_policy_sha256",
                "excluded_windows_json",
                "profile_id",
                "champion_policy_sha256",
                "root_symbols_json",
                "frozen_at_utc",
                "activated_at_utc",
                "campaign_end_utc",
                "provider",
                "live_mode",
                "source_kind",
                "archive_timeframe",
                "challenger_policy_ids_json",
            )
            if "evaluation_campaigns" in tables:
                camp_cur = conn.execute(
                    """
                    SELECT *
                    FROM evaluation_campaigns
                    WHERE status = 'FROZEN'
                    ORDER BY
                        (CASE WHEN campaign_id = 'camp_bt7h_oos_2027q1' THEN 0 ELSE 1 END) ASC,
                        frozen_at_utc DESC NULLS LAST,
                        created_at_utc DESC
                    """
                )
                camp_desc = [str(d[0]) for d in (camp_cur.description or ())]
                camp_idx = {name: i for i, name in enumerate(camp_desc)}
                for raw_camp in camp_cur.fetchall():
                    camp_rows.append(
                        tuple(
                            raw_camp[camp_idx[col]] if col in camp_idx else None
                            for col in camp_col_order
                        )
                    )

            camp_by_id: dict[str, tuple[Any, ...]] = {}
            for row in camp_rows:
                cid = str(row[0])
                if cid not in camp_by_id:
                    camp_by_id[cid] = row

            primary_camp_row = camp_rows[0] if camp_rows else None
            target_camp_rows: dict[str, tuple[Any, ...]] = {}
            if primary_camp_row is not None:
                target_camp_rows[str(primary_camp_row[0])] = primary_camp_row
            for known_cid in (CAMPAIGN_ID_V3_FUT, CAMPAIGN_ID_V3_FX, CAMPAIGN_ID_LEGACY_V2):
                if known_cid in camp_by_id:
                    target_camp_rows[known_cid] = camp_by_id[known_cid]

            schema_degraded = False
            schema_errors: list[str] = []

            outcome_cols: set[str] = set()
            has_dedup_cols = False
            if "action_outcomes" in tables:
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
                has_dedup_cols = {"created_at_utc", "run_id"} <= outcome_cols
                if not has_dedup_cols and target_camp_rows:
                    schema_degraded = True
                    schema_errors.append(
                        "action_outcomes missing required deduplication columns "
                        "(created_at_utc, run_id)"
                    )

            roll_cols: set[str] = set()
            has_required_roll_cols = False
            has_v3_roll_cols = False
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
                has_required_roll_cols = required_roll_cols <= roll_cols
                has_v3_roll_cols = {
                    "old_contract_id",
                    "new_contract_id",
                    "ledger_available_at_utc",
                } <= roll_cols
                if not has_required_roll_cols:
                    schema_degraded = True
                    schema_errors.append(
                        "contract_rollover_ledger missing required revision/scope columns"
                    )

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

            def _extract_campaign_bundle(
                c_row: tuple[Any, ...],
            ) -> dict[str, Any]:
                cid = str(c_row[0])
                champ_pid = str(c_row[3])
                c_profile_id = str(c_row[6]).strip() if c_row[6] else ""
                c_policy_sha = str(c_row[7]).strip() if c_row[7] else ""
                c_roots = _parse_json_str_list(c_row[8]) or list(_default_roots_for_campaign(cid))
                c_frozen_at = _safe_int(c_row[9])
                c_activated_at = _safe_int(c_row[10])
                c_end_utc = _safe_int(c_row[11])
                c_provider = str(c_row[12]).strip() if c_row[12] else "topstepx"
                c_live_mode = bool(c_row[13]) if c_row[13] is not None else False
                c_source_kind = str(c_row[14]).strip() if c_row[14] else "native"
                c_challengers = _parse_json_str_list(c_row[16])
                _excl_labels, excl_ranges = _parse_excluded_windows(
                    str(c_row[5]) if c_row[5] is not None else "[]"
                )

                c_outcomes: list[tuple[Any, ...]] = []
                if "action_outcomes" in tables and has_dedup_cols and champ_pid:
                    c_outcomes = _fetch_campaign_outcomes(
                        conn,
                        campaign_id=cid,
                        policy_id=champ_pid,
                        provider=c_provider,
                        live_mode=c_live_mode,
                        profile_id=c_profile_id,
                        policy_spec_sha256=c_policy_sha,
                        capture_horizon_utc=capture_horizon_utc,
                        outcome_cols=outcome_cols,
                    )

                c_rolls = 0
                if "contract_rollover_ledger" in tables and has_required_roll_cols:
                    roots_set = set(c_roots)
                    if has_v3_roll_cols:
                        roll_sql = """
                            WITH latest_rolls AS (
                                SELECT provider, live_mode, root_symbol, timeframe,
                                       source_kind, roll_seq, roll_status, roll_decision_utc,
                                       old_contract_id, new_contract_id, ledger_available_at_utc
                                FROM contract_rollover_ledger
                                WHERE provider = ? AND live_mode = ?
                                  AND source_kind = ? AND timeframe = '15m'
                                  AND roll_decision_utc <= ?
                                  AND ledger_available_at_utc <= ?
                                QUALIFY ROW_NUMBER() OVER (
                                    PARTITION BY provider, live_mode, root_symbol,
                                                 timeframe, source_kind, roll_seq
                                    ORDER BY revision_seq DESC
                                ) = 1
                            )
                            SELECT root_symbol, old_contract_id, new_contract_id,
                                   roll_decision_utc
                            FROM latest_rolls
                            WHERE roll_status IN ('COMPLETED', 'COMMITTED')
                        """
                        v3_rows = conn.execute(
                            roll_sql,
                            [
                                c_provider,
                                c_live_mode,
                                c_source_kind,
                                capture_horizon_utc,
                                capture_horizon_utc,
                            ],
                        ).fetchall()
                        uniq_rolls: set[tuple[str, str, str]] = set()
                        for r_sym, old_cid, new_cid, dec_ts_raw in v3_rows:
                            r_sym_s = str(r_sym)
                            if roots_set and r_sym_s not in roots_set:
                                continue
                            dec_ts = _safe_int(dec_ts_raw)
                            if dec_ts is None:
                                continue
                            if (
                                _classify_campaign_window(
                                    dec_ts,
                                    frozen_at_utc=c_frozen_at,
                                    activated_at_utc=c_activated_at,
                                    campaign_end_utc=c_end_utc,
                                    observation_cutoff_utc=capture_horizon_utc,
                                    excluded_ranges=excl_ranges,
                                )
                                != "CLEAN_OOS_2027"
                            ):
                                continue
                            uniq_rolls.add((r_sym_s, str(old_cid), str(new_cid)))
                        c_rolls = len(uniq_rolls)
                    else:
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
                            SELECT root_symbol, timeframe, source_kind, roll_seq, roll_decision_utc
                            FROM latest_rolls
                            WHERE roll_status IN ('COMPLETED', 'COMMITTED')
                        """
                        legacy_rows = conn.execute(
                            roll_sql, [c_provider, c_live_mode]
                        ).fetchall()
                        uniq_legacy: set[tuple[str, str, str, int]] = set()
                        for r_sym, r_tf, r_src, r_seq, dec_ts_raw in legacy_rows:
                            r_sym_s = str(r_sym)
                            if roots_set and r_sym_s not in roots_set:
                                continue
                            dec_ts = _safe_int(dec_ts_raw)
                            if dec_ts is None:
                                continue
                            if (
                                _classify_campaign_window(
                                    dec_ts,
                                    frozen_at_utc=c_frozen_at,
                                    activated_at_utc=c_activated_at,
                                    campaign_end_utc=c_end_utc,
                                    observation_cutoff_utc=capture_horizon_utc,
                                    excluded_ranges=excl_ranges,
                                )
                                != "CLEAN_OOS_2027"
                            ):
                                continue
                            uniq_legacy.add((r_sym_s, str(r_tf), str(r_src), int(r_seq)))
                        c_rolls = len(uniq_legacy)

                c_registry: list[tuple[Any, ...]] = []
                if "strategy_registry" in tables:
                    c_registry = conn.execute(
                        """
                        SELECT policy_id, state, transition_reason, updated_at_utc
                        FROM strategy_registry
                        WHERE campaign_id = ?
                        ORDER BY updated_at_utc DESC
                        """,
                        [cid],
                    ).fetchall()

                c_eval_runs: list[tuple[Any, ...]] = []
                c_v09_row: tuple[Any, ...] | None = None
                c_cusum_row: tuple[Any, ...] | None = None
                if "evaluation_runs" in tables:
                    base_select = """
                        SELECT eval_run_id, campaign_id, run_kind, champion_policy_id,
                               challenger_policy_id, outcome_status, n_groups, pbo_value,
                               pbo_status, psi_value, psi_status, summary_json, created_at_utc
                        FROM evaluation_runs
                    """
                    c_eval_runs = conn.execute(
                        base_select
                        + " WHERE campaign_id = ?"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 10",
                        [cid],
                    ).fetchall()
                    c_v09_row = conn.execute(
                        base_select
                        + " WHERE campaign_id = ? AND run_kind = 'V09_HISTORICAL_REPLAY'"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 1",
                        [cid],
                    ).fetchone()
                    c_cusum_row = conn.execute(
                        base_select
                        + " WHERE campaign_id = ? AND run_kind = 'S05_CUSUM_MONITOR'"
                        " ORDER BY created_at_utc DESC, eval_run_id DESC LIMIT 1",
                        [cid],
                    ).fetchone()

                return {
                    "camp_row": c_row,
                    "outcome_rows": c_outcomes,
                    "rolls_completed": c_rolls,
                    "registry_rows": c_registry,
                    "eval_runs": c_eval_runs,
                    "v09_row": c_v09_row,
                    "cusum_row": c_cusum_row,
                    "challenger_policy_ids": c_challengers,
                }

            campaign_bundles: dict[str, dict[str, Any]] = {
                cid: _extract_campaign_bundle(row) for cid, row in target_camp_rows.items()
            }

            primary_cid = str(primary_camp_row[0]) if primary_camp_row is not None else None
            if primary_cid is not None:
                p_bundle = campaign_bundles[primary_cid]
                outcome_rows = p_bundle["outcome_rows"]
                rolls_completed = p_bundle["rolls_completed"]
                registry_rows = p_bundle["registry_rows"]
                eval_runs = p_bundle["eval_runs"]
                v09_row = p_bundle["v09_row"]
                cusum_row = p_bundle["cusum_row"]
            else:
                outcome_rows = []
                rolls_completed = 0
                registry_rows = (
                    conn.execute(
                        """
                        SELECT policy_id, state, transition_reason, updated_at_utc
                        FROM strategy_registry
                        ORDER BY updated_at_utc DESC
                        """
                    ).fetchall()
                    if "strategy_registry" in tables
                    else []
                )
                eval_runs = []
                v09_row = None
                cusum_row = None
                if "evaluation_runs" in tables:
                    base_select = """
                        SELECT eval_run_id, campaign_id, run_kind, champion_policy_id,
                               challenger_policy_id, outcome_status, n_groups, pbo_value,
                               pbo_status, psi_value, psi_status, summary_json, created_at_utc
                        FROM evaluation_runs
                    """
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
                "capture_horizon_utc": capture_horizon_utc,
                "camp_row": primary_camp_row,
                "outcome_rows": outcome_rows,
                "rolls_completed": rolls_completed,
                "schema_degraded": schema_degraded,
                "schema_errors": schema_errors,
                "registry_rows": registry_rows,
                "policy_rows": policy_rows,
                "eval_runs": eval_runs,
                "v09_row": v09_row,
                "cusum_row": cusum_row,
                "campaign_bundles": campaign_bundles,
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
                "campaigns_by_asset": _empty_campaigns_by_asset(),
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
                "campaigns_by_asset": _empty_campaigns_by_asset(),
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
                "campaigns_by_asset": _empty_campaigns_by_asset(),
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

        capture_horizon_utc = int(db_data.get("capture_horizon_utc") or MAX_VALID_TS_UTC)
        all_policy_rows: list[tuple[Any, ...]] = db_data["policy_rows"]
        bundles: dict[str, dict[str, Any]] = db_data.get("campaign_bundles") or {}

        v3_exclusive_policy_ids: set[str] = set()
        legacy_known_policy_ids: set[str] = set()
        for cid, b in bundles.items():
            b_row = b["camp_row"]
            b_ids = {str(b_row[3])}
            b_ids.update(b.get("challenger_policy_ids") or [])
            b_ids.update(str(r[0]) for r in b.get("registry_rows") or [])
            if cid in {CAMPAIGN_ID_V3_FUT, CAMPAIGN_ID_V3_FX}:
                v3_exclusive_policy_ids.update(b_ids)
            elif cid == CAMPAIGN_ID_LEGACY_V2:
                legacy_known_policy_ids.update(b_ids)
        v3_only_policy_ids = v3_exclusive_policy_ids - legacy_known_policy_ids

        def _filter_policies_for_campaign(
            cid: str | None,
            b: dict[str, Any] | None,
        ) -> list[tuple[Any, ...]]:
            if cid in {CAMPAIGN_ID_V3_FUT, CAMPAIGN_ID_V3_FX} and b is not None:
                allowed_ids = {str(b["camp_row"][3])}
                allowed_ids.update(b.get("challenger_policy_ids") or [])
                allowed_ids.update(str(r[0]) for r in b.get("registry_rows") or [])
                return [row for row in all_policy_rows if str(row[0]) in allowed_ids]
            if cid == CAMPAIGN_ID_LEGACY_V2 and v3_only_policy_ids:
                return [row for row in all_policy_rows if str(row[0]) not in v3_only_policy_ids]
            return all_policy_rows

        def _build_scope_from_bundle(cid: str, b: dict[str, Any]) -> dict[str, Any]:
            c_payload, c_pnls = self._build_campaign_payload(
                b["camp_row"],
                b["outcome_rows"],
                int(b["rolls_completed"]),
                ledger_campaigns_dict,
                capture_horizon_utc=capture_horizon_utc,
            )
            p_payload = self._build_policies_payload(
                _filter_policies_for_campaign(cid, b),
                b["registry_rows"],
                champion_policy_id=c_payload["champion_policy_id"],
            )
            e_payload = self._build_evaluations_payload(
                b["eval_runs"],
                b["v09_row"],
                b["cusum_row"],
                n_groups=int(c_payload["n_groups"]),
                clean_filled_pnls=c_pnls,
            )
            return {
                "campaign": c_payload,
                "policies": p_payload,
                "evaluations": e_payload,
            }

        scopes_by_cid: dict[str, dict[str, Any]] = {
            cid: _build_scope_from_bundle(cid, b) for cid, b in bundles.items()
        }

        primary_camp_row = db_data["camp_row"]
        if primary_camp_row is not None and str(primary_camp_row[0]) in scopes_by_cid:
            primary_scope = scopes_by_cid[str(primary_camp_row[0])]
            campaign_payload = copy.deepcopy(primary_scope["campaign"])
            policies_payload = copy.deepcopy(primary_scope["policies"])
            evaluations_payload = copy.deepcopy(primary_scope["evaluations"])
        else:
            campaign_payload, clean_filled_pnls = self._build_campaign_payload(
                primary_camp_row,
                db_data["outcome_rows"],
                db_data["rolls_completed"],
                ledger_campaigns_dict,
                capture_horizon_utc=capture_horizon_utc,
            )
            policies_payload = self._build_policies_payload(
                all_policy_rows,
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

        campaigns_by_asset: dict[str, dict[str, Any] | None] = {
            "fut": scopes_by_cid.get(CAMPAIGN_ID_V3_FUT),
            "fx": scopes_by_cid.get(CAMPAIGN_ID_V3_FX),
            "legacy_v2": scopes_by_cid.get(CAMPAIGN_ID_LEGACY_V2),
        }

        # Enrich shadow_capture row totals from the read-only scopes when available.
        sc_hb = hb.get("shadow_capture")
        if isinstance(sc_hb, dict):
            fut_scope = campaigns_by_asset["fut"]
            fx_scope = campaigns_by_asset["fx"]
            v3_scopes = [s for s in (fut_scope, fx_scope) if s is not None]
            if v3_scopes:
                sc_hb["clean_oos_rows_total"] = sum(
                    int(s["campaign"]["n_groups"]) for s in v3_scopes
                )
                sc_hb["inspected_rows_total"] = max(
                    int(sc_hb.get("inspected_rows_total") or 0),
                    sum(int(s["campaign"]["excluded_oct_dec_2026_count"]) for s in v3_scopes),
                )
            elif sc_hb.get("clean_oos_rows_total", 0) == 0:
                sc_hb["clean_oos_rows_total"] = int(campaign_payload["n_groups"])
                sc_hb["inspected_rows_total"] = max(
                    int(sc_hb.get("inspected_rows_total") or 0),
                    int(campaign_payload["excluded_oct_dec_2026_count"]),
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
            "campaigns_by_asset": campaigns_by_asset,
        }

    def _build_campaign_payload(
        self,
        camp_row: tuple[Any, ...] | None,
        outcome_rows: list[tuple[Any, ...]],
        rolls_completed: int,
        ledger_campaigns: dict[str, Any],
        *,
        capture_horizon_utc: int = MAX_VALID_TS_UTC,
    ) -> tuple[dict[str, Any], list[float]]:
        if camp_row is None:
            return _empty_campaign_payload(), []

        campaign_id = str(camp_row[0])
        campaign_name = str(camp_row[1])
        camp_status = str(camp_row[2])
        champion_policy_id = str(camp_row[3])
        elig_sha = str(camp_row[4])
        excluded_windows, excluded_ranges = _parse_excluded_windows(
            str(camp_row[5]) if camp_row[5] is not None else "[]"
        )
        frozen_at_utc = _safe_int(camp_row[9]) if len(camp_row) > 9 else None
        activated_at_utc = _safe_int(camp_row[10]) if len(camp_row) > 10 else None
        campaign_end_utc = _safe_int(camp_row[11]) if len(camp_row) > 11 else None

        opp_ids: set[str] = set()
        globex_days_set: set[str] = set()
        active_weeks_set: set[str] = set()
        wins = 0
        losses = 0
        excluded_count = 0
        clean_filled_entries: list[tuple[int, int, float]] = []

        for row in outcome_rows:
            opp_id = row[0]
            decision_ts_raw = row[1]
            exit_bar_raw = row[2]
            out_status = row[3]
            net_pnl = row[4]
            existing_tag = str(row[5]).strip() if len(row) > 5 and row[5] is not None else None
            outcome_avail_raw = row[6] if len(row) > 6 else None

            ts = _safe_int(decision_ts_raw)
            if ts is None:
                continue
            window_class = _classify_campaign_window(
                ts,
                existing_window_tag=existing_tag or None,
                frozen_at_utc=frozen_at_utc,
                activated_at_utc=activated_at_utc,
                campaign_end_utc=campaign_end_utc,
                observation_cutoff_utc=capture_horizon_utc,
                excluded_ranges=excluded_ranges,
            )
            if window_class != "CLEAN_OOS_2027":
                if window_class == INSPECTED_OCT_DEC_2026_LABEL:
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
                avail_ts = _safe_int(outcome_avail_raw)
                eff_avail_ts = (
                    avail_ts
                    if avail_ts is not None
                    else (exit_ts + 60 if exit_ts is not None else None)
                )
                if eff_avail_ts is not None and eff_avail_ts > capture_horizon_utc:
                    continue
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
