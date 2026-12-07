"""WP4: Read-only TTL-cached DuckDB research & ML monitor service (F01, R05, SEC-001, SEC-002)."""

from __future__ import annotations

import asyncio
import copy
import json
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from app.config import Settings
from app.engine.session_calendar import session_trading_date
from app.security import redact_secrets

try:
    import duckdb as _duckdb_mod
except ImportError:  # pragma: no cover - optional import guard
    _duckdb_mod = None

DEFAULT_BT7H_WAREHOUSE_DIR = Path(r"D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse")
INSPECTED_OCT_DEC_2026_LABEL = "INSPECTED_OCT_DEC_2026"
INSPECTED_OCT_DEC_2026_START_UTC = int(datetime(2026, 10, 1, 0, 0, 0, tzinfo=UTC).timestamp())
INSPECTED_OCT_DEC_2026_END_UTC = int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())

REQUIRED_WP5A_TABLES = frozenset(
    {
        "evaluation_campaigns",
        "policy_definitions",
        "strategy_registry",
        "evaluation_runs",
        "action_outcomes",
    }
)
MILESTONE_TARGETS = {"s01": 30, "wp5b": 60, "wp5c": 200}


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
    candidates = sorted(
        (p for p in receipts_dir.glob("daily_*.json") if p.is_file()),
        key=lambda p: p.name,
        reverse=True,
    )
    for cand in candidates:
        parsed = _read_json_file(cand)
        if parsed is not None:
            return parsed
    return None


def _is_duckdb_lock_error(exc: Exception) -> bool:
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


def _globex_iso_week(ts_utc: int) -> tuple[str, str]:
    td = session_trading_date(ts_utc)
    iso = td.isocalendar()
    return td.isoformat(), f"{iso.year:04d}-W{iso.week:02d}"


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


def _empty_evaluations_payload() -> dict[str, Any]:
    return {
        "latest_runs": [],
        "v09_replay": None,
        "rolling_20_25": {
            "status": "INSUFFICIENT_SAMPLE",
            "sample_size": 0,
            "window_size": 25,
            "min_sample": 20,
            "win_rate_pct": None,
            "net_pnl_dollars": 0.0,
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


class ResearchStatusService:
    """Thread-safe, TTL-cached, read-only DuckDB + warehouse telemetry reader."""

    def __init__(
        self,
        settings: Settings,
        *,
        clock: Callable[[], int] | None = None,
        monotonic_clock: Callable[[], float] | None = None,
    ) -> None:
        self._settings = settings
        self._clock = clock or (lambda: int(datetime.now(UTC).timestamp()))
        self._monotonic = monotonic_clock or time.monotonic
        self._cache_lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._cached_snapshot: dict[str, Any] | None = None
        self._cached_at_mono: float | None = None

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

    async def get_status(self, *, force_refresh: bool = False) -> dict[str, Any]:
        """Return redacted read-only research monitor snapshot offloaded from the event loop."""
        return await asyncio.to_thread(self.get_status_sync, force_refresh=force_refresh)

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

            snapshot = self._build_snapshot_sync()
            with self._cache_lock:
                if (
                    snapshot["heartbeat"]["warehouse_status"] == "LOCK_BUSY"
                    and self._cached_snapshot is not None
                    and self._cached_snapshot["heartbeat"]["warehouse_status"] == "OK"
                ):
                    merged = copy.deepcopy(self._cached_snapshot)
                    merged["heartbeat"] = {
                        **snapshot["heartbeat"],
                        "active_generation_id": (
                            snapshot["heartbeat"]["active_generation_id"]
                            or self._cached_snapshot["heartbeat"]["active_generation_id"]
                        ),
                        "stale_cache": True,
                    }
                    self._cached_snapshot = copy.deepcopy(merged)
                    self._cached_at_mono = self._monotonic()
                    return merged

                self._cached_snapshot = copy.deepcopy(snapshot)
                self._cached_at_mono = self._monotonic()
            return snapshot

    def _read_heartbeat_artifacts(
        self,
        wh_dir: Path,
        db_active_gen_id: str | None,
    ) -> dict[str, Any]:
        current_ptr = _read_json_file(wh_dir / "CURRENT.json") or {}
        active_gen_id = db_active_gen_id or (
            str(current_ptr["generation_id"]) if current_ptr.get("generation_id") else None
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
            finished_raw = receipt.get("finished_at_utc")
            if isinstance(finished_raw, (int, float)):
                last_sync_utc = int(finished_raw)
            if receipt.get("status") is not None:
                last_sync_status = str(receipt["status"])
            rss_raw = receipt.get("peak_rss_bytes")
            if isinstance(rss_raw, (int, float)) and rss_raw >= 0:
                peak_rss_mb = round(float(rss_raw) / (1024.0 * 1024.0), 2)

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
                    "verified_files": (
                        int(m_meta_dict["verified_files"])
                        if isinstance(m_meta_dict.get("verified_files"), (int, float))
                        else None
                    ),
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
        if not isinstance(active_export, dict) and exports_dict:
            latest_key = sorted(exports_dict.keys())[-1]
            cand = exports_dict.get(latest_key)
            if isinstance(cand, dict):
                active_export = cand

        if isinstance(active_export, dict) and active_export.get("state"):
            g_status = str(active_export["state"])
            g_protected = bool(active_export.get("off_device_protected", False))
            g_gen_id = (
                str(active_export["generation_id"])
                if active_export.get("generation_id")
                else active_gen_id
            )
        elif receipt_gdrive.get("status") in {"LOCAL_EXPORT_READY", "REMOTE_CONFIRMED"}:
            g_status = str(receipt_gdrive["status"])
            g_meta = receipt_gdrive.get("metadata")
            g_protected = (
                bool(g_meta.get("off_device_protected", False))
                if isinstance(g_meta, dict)
                else False
            )
            g_gen_id = active_gen_id
        elif last_remote_dict is not None:
            g_status = str(last_remote_dict.get("state") or "REMOTE_CONFIRMED")
            g_protected = bool(last_remote_dict.get("off_device_protected", True))
            g_gen_id = (
                str(last_remote_dict["generation_id"])
                if last_remote_dict.get("generation_id")
                else active_gen_id
            )
        else:
            g_status = "UNCONFIGURED"
            g_protected = False
            g_gen_id = active_gen_id

        d_updated = current_ptr.get("updated_at_utc")
        d_local_tier = {
            "status": "OK" if active_gen_id else "EMPTY",
            "generation_id": active_gen_id,
            "updated_at_utc": int(d_updated) if isinstance(d_updated, (int, float)) else None,
        }
        gdrive_tier = {
            "status": g_status,
            "off_device_protected": g_protected,
            "generation_id": g_gen_id,
            "last_remote_confirmed_generation_id": (
                str(last_remote_dict["generation_id"])
                if last_remote_dict and last_remote_dict.get("generation_id")
                else None
            ),
            "last_remote_confirmed_at_utc": (
                int(last_remote_dict["confirmed_at_utc"])
                if last_remote_dict
                and isinstance(last_remote_dict.get("confirmed_at_utc"), (int, float))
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

    def _build_snapshot_sync(self) -> dict[str, Any]:
        now_ts = int(self._clock())
        wh_dir = self.warehouse_dir
        duckdb_path = wh_dir / "catalog" / "warehouse.duckdb"
        ledger = _read_json_file(wh_dir / "ops" / "milestone_alerts_sent.json") or {}
        ledger_campaigns = ledger.get("campaigns")
        ledger_campaigns_dict = ledger_campaigns if isinstance(ledger_campaigns, dict) else {}

        base_hb = self._read_heartbeat_artifacts(wh_dir, None)

        if not duckdb_path.is_file():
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
                    "error": self._redact(f"Warehouse DuckDB not found at {duckdb_path}"),
                },
                "campaign": _empty_campaign_payload(),
                "policies": [],
                "evaluations": _empty_evaluations_payload(),
            }

        if _duckdb_mod is None:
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

        conn = None
        try:
            conn = _duckdb_mod.connect(str(duckdb_path), read_only=True)
            tables = {
                str(r[0])
                for r in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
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

            hb = self._read_heartbeat_artifacts(wh_dir, db_active_gen)
            missing_tables = sorted(REQUIRED_WP5A_TABLES - tables)
            warehouse_status = "DEGRADED" if missing_tables else "OK"

            campaign_payload, clean_filled_rows = self._query_campaign_and_outcomes(
                conn, tables, ledger_campaigns_dict
            )
            policies_payload = self._query_policies(
                conn,
                tables,
                campaign_id=campaign_payload["campaign_id"],
                champion_policy_id=campaign_payload["champion_policy_id"],
            )
            evaluations_payload = self._query_evaluations(
                conn,
                tables,
                campaign_id=campaign_payload["campaign_id"],
                n_groups=int(campaign_payload["n_groups"]),
                clean_filled_rows=clean_filled_rows,
            )

            return {
                "heartbeat": {
                    **hb,
                    "warehouse_status": warehouse_status,
                    "stale_cache": False,
                    "checked_at_utc": now_ts,
                    "error": (
                        f"Missing warehouse tables: {', '.join(missing_tables)}"
                        if missing_tables
                        else None
                    ),
                },
                "campaign": campaign_payload,
                "policies": policies_payload,
                "evaluations": evaluations_payload,
            }
        except Exception as exc:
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
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception as close_exc:  # pragma: no cover - defensive close
                    _ = self._redact(str(close_exc))

    def _query_campaign_and_outcomes(
        self,
        conn: Any,
        tables: set[str],
        ledger_campaigns: dict[str, Any],
    ) -> tuple[dict[str, Any], list[tuple[int, float]]]:
        if "evaluation_campaigns" not in tables:
            return _empty_campaign_payload(), []

        camp_row = conn.execute(
            """
            SELECT campaign_id, campaign_name, status, champion_policy_id,
                   eligibility_policy_sha256, excluded_windows_json
            FROM evaluation_campaigns
            WHERE status = 'FROZEN'
            ORDER BY
                (CASE WHEN campaign_id = 'camp_bt7h_oos_2027q1' THEN 0 ELSE 1 END) ASC,
                frozen_at_utc DESC NULLS LAST,
                created_at_utc DESC
            LIMIT 1
            """
        ).fetchone()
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
        clean_filled_rows: list[tuple[int, float]] = []

        if "action_outcomes" in tables:
            rows = conn.execute(
                """
                SELECT opportunity_id, decision_time_utc, outcome_status, net_pnl_dollars
                FROM action_outcomes
                WHERE campaign_id = ? AND policy_id = ?
                ORDER BY decision_time_utc ASC
                """,
                [campaign_id, champion_policy_id],
            ).fetchall()
            for opp_id, decision_ts_raw, out_status, net_pnl in rows:
                ts = int(decision_ts_raw)
                if INSPECTED_OCT_DEC_2026_START_UTC <= ts <= INSPECTED_OCT_DEC_2026_END_UTC:
                    excluded_count += 1
                    continue
                opp_ids.add(str(opp_id))
                day_str, week_str = _globex_iso_week(ts)
                globex_days_set.add(day_str)
                active_weeks_set.add(week_str)
                if str(out_status) == "FILLED" and net_pnl is not None:
                    pnl_val = float(net_pnl)
                    clean_filled_rows.append((ts, pnl_val))
                    if pnl_val > 0.0:
                        wins += 1
                    else:
                        losses += 1

        rolls_completed = 0
        if "contract_rollover_ledger" in tables:
            roll_row = conn.execute(
                """
                SELECT COUNT(DISTINCT (root_symbol || ':' || CAST(roll_seq AS VARCHAR)))
                FROM contract_rollover_ledger
                WHERE roll_status IN ('COMPLETED', 'COMMITTED')
                  AND roll_decision_utc > ?
                """,
                [INSPECTED_OCT_DEC_2026_END_UTC],
            ).fetchone()
            if roll_row is not None and roll_row[0] is not None:
                rolls_completed = int(roll_row[0])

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
                    "sent_at_utc": (
                        int(rec["sent_at_utc"])
                        if isinstance(rec.get("sent_at_utc"), (int, float))
                        else None
                    ),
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
            clean_filled_rows,
        )

    def _query_policies(
        self,
        conn: Any,
        tables: set[str],
        *,
        campaign_id: str | None,
        champion_policy_id: str | None,
    ) -> list[dict[str, Any]]:
        if "policy_definitions" not in tables:
            return []

        registry_map: dict[str, tuple[str, str | None, int]] = {}
        if "strategy_registry" in tables:
            if campaign_id:
                reg_rows = conn.execute(
                    """
                    SELECT policy_id, state, transition_reason, updated_at_utc
                    FROM strategy_registry
                    WHERE campaign_id = ?
                    ORDER BY updated_at_utc DESC
                    """,
                    [campaign_id],
                ).fetchall()
            else:
                reg_rows = conn.execute(
                    """
                    SELECT policy_id, state, transition_reason, updated_at_utc
                    FROM strategy_registry
                    ORDER BY updated_at_utc DESC
                    """
                ).fetchall()
            for pid, st, reason, upd in reg_rows:
                pid_s = str(pid)
                if pid_s not in registry_map:
                    registry_map[pid_s] = (
                        str(st),
                        str(reason) if reason is not None else None,
                        int(upd) if upd is not None else 0,
                    )

        pol_rows = conn.execute(
            """
            SELECT policy_id, policy_version, policy_status, is_executable,
                   spec_completeness_status, mgc_role, incompleteness_reason, updated_at_utc
            FROM policy_definitions
            ORDER BY policy_id ASC
            """
        ).fetchall()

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
        ) in pol_rows:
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
                    str(incomp_reason)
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
                        str(incomp_reason) if incomp_reason is not None else None
                    ),
                    "barred": barred,
                    "state": promo_state,
                    "transition_reason": trans_reason,
                    "updated_at_utc": max(int(updated_at), reg_upd),
                }
            )
        return out

    def _query_evaluations(
        self,
        conn: Any,
        tables: set[str],
        *,
        campaign_id: str | None,
        n_groups: int,
        clean_filled_rows: list[tuple[int, float]],
    ) -> dict[str, Any]:
        payload = _empty_evaluations_payload()

        # Rolling 20/25 descriptive monitor over clean OOS filled trades
        recent_25 = clean_filled_rows[-25:]
        sample_size = len(recent_25)
        recent_wins = sum(1 for _, pnl in recent_25 if pnl > 0.0)
        recent_pnl = round(sum(pnl for _, pnl in recent_25), 2)
        win_rate_pct = round(100.0 * recent_wins / sample_size, 2) if sample_size > 0 else None
        if sample_size < 20:
            rolling_status = "INSUFFICIENT_SAMPLE"
        elif recent_pnl < 0.0 or (win_rate_pct is not None and win_rate_pct < 40.0):
            rolling_status = "WARNING"
        else:
            rolling_status = "OK"

        payload["rolling_20_25"] = {
            "status": rolling_status,
            "sample_size": sample_size,
            "window_size": 25,
            "min_sample": 20,
            "win_rate_pct": win_rate_pct,
            "net_pnl_dollars": recent_pnl,
            "auto_mutate_strategy": False,
        }

        if "evaluation_runs" not in tables:
            return payload

        if campaign_id:
            run_rows = conn.execute(
                """
                SELECT eval_run_id, campaign_id, run_kind, champion_policy_id, challenger_policy_id,
                       outcome_status, n_groups, pbo_value, pbo_status, psi_value, psi_status,
                       summary_json, created_at_utc
                FROM evaluation_runs
                WHERE campaign_id = ?
                ORDER BY created_at_utc DESC, eval_run_id DESC
                LIMIT 20
                """,
                [campaign_id],
            ).fetchall()
        else:
            run_rows = conn.execute(
                """
                SELECT eval_run_id, campaign_id, run_kind, champion_policy_id, challenger_policy_id,
                       outcome_status, n_groups, pbo_value, pbo_status, psi_value, psi_status,
                       summary_json, created_at_utc
                FROM evaluation_runs
                ORDER BY created_at_utc DESC, eval_run_id DESC
                LIMIT 20
                """
            ).fetchall()

        latest_runs: list[dict[str, Any]] = []
        v09_replay: dict[str, Any] | None = None
        cusum_run: dict[str, Any] | None = None

        for (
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
        ) in run_rows:
            try:
                summary = json.loads(str(summary_raw or "{}"))
                if not isinstance(summary, dict):
                    summary = {}
            except ValueError:
                summary = {}

            entry = {
                "eval_run_id": str(eval_run_id),
                "campaign_id": str(run_campaign_id),
                "run_kind": str(run_kind),
                "champion_policy_id": str(champ_pid),
                "challenger_policy_id": str(chal_pid) if chal_pid is not None else None,
                "outcome_status": str(out_status),
                "n_groups": int(run_n_groups),
                "pbo_value": float(pbo_val) if pbo_val is not None else None,
                "pbo_status": str(pbo_stat),
                "psi_value": float(psi_val) if psi_val is not None else None,
                "psi_status": str(psi_stat),
                "summary": summary,
                "created_at_utc": int(created_ts),
            }
            latest_runs.append(entry)

            if v09_replay is None and str(run_kind) == "V09_HISTORICAL_REPLAY":
                v09_replay = {
                    "eval_run_id": str(eval_run_id),
                    "outcome_status": str(out_status),
                    "claim_id": summary.get("claim_id"),
                    "provenance_label": summary.get("provenance_label"),
                    "blocks_fresh_shadow_capture": bool(
                        summary.get("blocks_fresh_shadow_capture", False)
                    ),
                    "legacy_filled": summary.get("legacy_filled"),
                    "legacy_net_pnl": summary.get("legacy_net_pnl"),
                    "active_filled": summary.get("active_filled"),
                    "active_net_pnl": summary.get("active_net_pnl"),
                    "cutoff_divergence_count": summary.get("cutoff_divergence_count"),
                    "mismatch_reasons": (
                        list(summary["mismatch_reasons"])
                        if isinstance(summary.get("mismatch_reasons"), list)
                        else []
                    ),
                    "created_at_utc": int(created_ts),
                }

            if cusum_run is None and str(run_kind) == "S05_CUSUM_MONITOR":
                cusum_run = entry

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
        elif cusum_run is not None:
            raw_cusum_status = str(cusum_run["outcome_status"])
            csum = cusum_run["summary"]
            if raw_cusum_status.startswith("DRIFT_ALERT"):
                ui_cusum_status = "DRIFT_ALERT"
            elif raw_cusum_status == "IN_CONTROL":
                ui_cusum_status = "IN_CONTROL"
            else:
                ui_cusum_status = "DATA_GATED"
            cusum_block = {
                "status": ui_cusum_status,
                "detail_status": raw_cusum_status,
                "observed_count": int(cusum_run["n_groups"]),
                "required_n_groups": 60,
                "max_c_pos": csum.get("max_c_pos", 0.0),
                "max_c_neg": csum.get("max_c_neg", 0.0),
                "first_alert_index": csum.get("first_alert_index"),
                "h_threshold": csum.get("h_threshold"),
                "k_allowance": csum.get("k_allowance"),
                "auto_mutate_strategy": False,
                "requires_owner_review": True,
            }
        else:
            cusum_block = {
                "status": "IN_CONTROL",
                "detail_status": "IN_CONTROL",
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

        payload["latest_runs"] = latest_runs[:10]
        payload["v09_replay"] = v09_replay
        payload["wp5b_cusum"] = cusum_block
        payload["auto_mutate_strategy"] = False
        return payload
