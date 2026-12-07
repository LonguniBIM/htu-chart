"""WP4: Automatic idempotent OOS milestone alerts (S01_READY, WP5B_READY, WP5C_READY)."""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import duckdb

from research.archive.config import ArchiveConfig
from research.archive.lock import WarehouseLockBusyError, WarehouseWriterLock
from research.archive.publisher import _atomic_write_json
from research.eval.campaign import (
    INSPECTED_OCT_DEC_2026_END_UTC,
    INSPECTED_OCT_DEC_2026_START_UTC,
)

NY_TZ = ZoneInfo("America/New_York")
LEDGER_SCHEMA_VERSION = "bt7h.ops.milestone_alerts_sent.v1"
LEDGER_FILENAME = "milestone_alerts_sent.json"
ALERT_LOCK_FILENAME = "milestone_alerts.lock"

MILESTONE_S01 = "S01_READY"
MILESTONE_WP5B = "WP5B_READY"
MILESTONE_WP5C = "WP5C_READY"
MILESTONE_ORDER: tuple[str, ...] = (MILESTONE_S01, MILESTONE_WP5B, MILESTONE_WP5C)

DEFAULT_TELEGRAM_API_BASE_URL = "https://api.telegram.org"
MAX_TELEGRAM_TIMEOUT_SEC = 0.4
DEFAULT_TELEGRAM_TIMEOUT_SEC = 0.4
DEFAULT_ALERT_LOCK_TIMEOUT_SEC = 0.2
STAGE_BUDGET_SEC = 0.85
MIN_TELEGRAM_BUDGET_SEC = 0.05
MAX_TELEGRAM_RESPONSE_BYTES = 65536
MAX_VALID_TS_UTC = 4_102_444_800  # 2100-01-01T00:00:00Z
MAX_VALID_EPOCH_SEC = MAX_VALID_TS_UTC

_SECRET_ENV_KEYS = frozenset(
    {
        "TELEGRAM_BOT_TOKEN",
        "TELEGRAM_CHAT_ID",
        "TOPSTEPX_API_KEY",
        "APP_PASSWORD_HASH",
        "APP_SESSION_SECRET",
    }
)
_SECRET_ENV_SUBSTRINGS = ("TOKEN", "SECRET", "PASSWORD", "API_KEY")

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_TELEGRAM_BOT_URL_RE = re.compile(r"/bot\d+:[^/\s?#\"'<>\\]+", re.IGNORECASE)
_TOKEN_PARAM_RE = re.compile(
    r"(?i)\b(TELEGRAM_BOT_TOKEN|TELEGRAM_CHAT_ID|chat_id|botToken|token)\b(\s*[:=]\s*)([^\s,;'\"}\]]+)"
)


@dataclass(frozen=True)
class CleanOOSProgress:
    """Clean OOS readiness metrics for the active FROZEN evaluation campaign."""

    campaign_id: str
    campaign_name: str
    champion_policy_id: str
    n_groups: int
    globex_days: int
    active_weeks: int
    wins: int
    losses: int
    minority_class_count: int
    rolls_completed: int
    excluded_oct_dec_2026_count: int
    s01_ready: bool
    wp5b_ready: bool
    wp5c_ready: bool

    def ready_milestones(self) -> tuple[str, ...]:
        ready: list[str] = []
        if self.s01_ready:
            ready.append(MILESTONE_S01)
        if self.wp5b_ready:
            ready.append(MILESTONE_WP5B)
        if self.wp5c_ready:
            ready.append(MILESTONE_WP5C)
        return tuple(ready)

    def to_metrics_dict(self) -> dict[str, Any]:
        return {
            "n_groups": self.n_groups,
            "globex_days": self.globex_days,
            "active_weeks": self.active_weeks,
            "wins": self.wins,
            "losses": self.losses,
            "minority_class_count": self.minority_class_count,
            "rolls_completed": self.rolls_completed,
            "excluded_oct_dec_2026_count": self.excluded_oct_dec_2026_count,
        }


@dataclass(frozen=True)
class ChannelDispatchOutcome:
    """Result of dispatching one milestone alert through a single notification channel."""

    channel: str
    status: str
    detail: str | None = None


@dataclass(frozen=True)
class MilestoneAlertRunResult:
    """Summary of one milestone alert evaluation & idempotent dispatch run."""

    status: str
    campaign_id: str | None
    progress: CleanOOSProgress | None
    ready_milestones: tuple[str, ...]
    already_sent_milestones: tuple[str, ...]
    triggered_milestones: tuple[str, ...]
    dispatches: tuple[dict[str, Any], ...]
    errors: tuple[str, ...]
    ledger_path: Path
    duration_sec: float


TelegramSender = Callable[[str, str, str, str], ChannelDispatchOutcome]
ToastSender = Callable[[str, str], ChannelDispatchOutcome]


def globex_trading_date(ts_utc: int) -> date | None:
    """Compute CME Globex trading date in America/New_York (18:00 ET rolls to next day)."""
    try:
        ts = int(ts_utc)
    except (TypeError, ValueError, OverflowError):
        return None
    if ts < 0 or ts > MAX_VALID_TS_UTC:
        return None
    try:
        ny_dt = datetime.fromtimestamp(ts, tz=UTC).astimezone(NY_TZ)
    except (OverflowError, OSError, ValueError):
        return None
    if ny_dt.hour >= 18:
        return ny_dt.date() + timedelta(days=1)
    return ny_dt.date()


def globex_iso_week(trading_date: date) -> str:
    """Return canonical ISO calendar week string ``YYYY-Www`` for a Globex trading date."""
    iso = trading_date.isocalendar()
    return f"{iso.year:04d}-W{iso.week:02d}"


def _redact_text(text: str, *extra_secrets: str) -> str:
    redacted = _TELEGRAM_BOT_URL_RE.sub("/bot***REDACTED***", text)
    redacted = _TOKEN_PARAM_RE.sub(r"\1\2***REDACTED***", redacted)
    for secret in sorted({s.strip() for s in extra_secrets if s and s.strip()}, key=len, reverse=True):
        redacted = redacted.replace(secret, "***REDACTED***")
    return redacted


def _validate_telegram_api_base_url(raw_url: str) -> str:
    cleaned = raw_url.strip() or DEFAULT_TELEGRAM_API_BASE_URL
    parsed = urlparse(cleaned)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("TELEGRAM_API_BASE_URL must be a valid http:// or https:// URL")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("TELEGRAM_API_BASE_URL must not contain embedded credentials")
    if parsed.query or parsed.fragment:
        raise ValueError("TELEGRAM_API_BASE_URL must not contain query or fragment components")
    hostname = (parsed.hostname or "").lower()
    if not hostname:
        raise ValueError("TELEGRAM_API_BASE_URL must include a hostname")
    if scheme == "http" and hostname not in _LOOPBACK_HOSTS:
        raise ValueError("Non-loopback TELEGRAM_API_BASE_URL must use https://")
    return cleaned.rstrip("/")


def _parse_dotenv_file(env_path: Path) -> dict[str, str]:
    parsed: dict[str, str] = {}
    if not env_path.is_file():
        return parsed
    try:
        raw_lines = env_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return parsed
    for raw_line in raw_lines:
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        val = value.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in {"'", '"'}:
            val = val[1:-1]
        parsed[key] = val
    return parsed


def _load_telegram_credentials(
    repo_root: Path,
    env: Mapping[str, str] | None = None,
) -> tuple[str, str, str]:
    active_env = os.environ if env is None else env
    dotenv_cache: dict[str, str] | None = None

    def _get_val(name: str) -> str:
        nonlocal dotenv_cache
        direct = active_env.get(name)
        if direct is not None and direct.strip():
            return direct.strip()
        if dotenv_cache is None:
            dotenv_cache = _parse_dotenv_file(repo_root / ".env")
        return dotenv_cache.get(name, "").strip()

    token = _get_val("TELEGRAM_BOT_TOKEN")
    chat_id = _get_val("TELEGRAM_CHAT_ID")
    base_url = _get_val("TELEGRAM_API_BASE_URL") or DEFAULT_TELEGRAM_API_BASE_URL
    return token, chat_id, base_url


def _default_telegram_sender(
    bot_token: str,
    chat_id: str,
    text: str,
    api_base_url: str,
    *,
    timeout_sec: float = DEFAULT_TELEGRAM_TIMEOUT_SEC,
) -> ChannelDispatchOutcome:
    if not bot_token or not chat_id:
        return ChannelDispatchOutcome(
            channel="telegram",
            status="SKIPPED_UNCONFIGURED",
            detail="Telegram credentials not configured",
        )
    try:
        validated_base = _validate_telegram_api_base_url(api_base_url)
    except ValueError as exc:
        return ChannelDispatchOutcome(
            channel="telegram",
            status="FAILED",
            detail=_redact_text(str(exc), bot_token, chat_id),
        )

    url = f"{validated_base}/bot{bot_token}/sendMessage"
    parsed_url = urlparse(url)
    if parsed_url.scheme not in {"http", "https"}:
        return ChannelDispatchOutcome(
            channel="telegram",
            status="FAILED",
            detail="Rejected non-HTTP(S) Telegram URL",
        )
    body_bytes = json.dumps(
        {
            "chat_id": chat_id,
            "text": text,
            "disable_web_page_preview": True,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body_bytes,
        method="POST",
        headers={"Accept": "application/json", "Content-Type": "application/json"},
    )
    eff_timeout = min(MAX_TELEGRAM_TIMEOUT_SEC, max(0.05, float(timeout_sec)))
    try:
        # Stdlib urllib does not emit INFO logs containing the bot-token URL (WP4-S01).
        with urllib.request.urlopen(req, timeout=eff_timeout) as resp:  # noqa: S310
            status_code = int(getattr(resp, "status", 200))
            raw_resp = resp.read(MAX_TELEGRAM_RESPONSE_BYTES).decode("utf-8", errors="replace")
        if status_code == 200:
            try:
                body = json.loads(raw_resp)
            except ValueError:
                body = None
            if isinstance(body, dict) and body.get("ok") is True:
                return ChannelDispatchOutcome(channel="telegram", status="SENT", detail="HTTP 200")
        return ChannelDispatchOutcome(
            channel="telegram",
            status="FAILED",
            detail=_redact_text(f"Telegram HTTP {status_code}", bot_token, chat_id),
        )
    except urllib.error.HTTPError as exc:
        return ChannelDispatchOutcome(
            channel="telegram",
            status="FAILED",
            detail=_redact_text(f"Telegram HTTP {exc.code}", bot_token, chat_id),
        )
    except Exception as exc:
        return ChannelDispatchOutcome(
            channel="telegram",
            status="FAILED",
            detail=_redact_text(f"Telegram request failed: {exc}", bot_token, chat_id),
        )


def _sanitized_toast_env(title: str, message: str) -> dict[str, str]:
    """Build PowerShell child env stripped of all credential/secret keys (WP4-SEC-02)."""
    child_env: dict[str, str] = {}
    for k, v in os.environ.items():
        upper_k = k.upper()
        if upper_k in _SECRET_ENV_KEYS or any(sub in upper_k for sub in _SECRET_ENV_SUBSTRINGS):
            continue
        child_env[k] = v
    child_env["BT7H_TOAST_TITLE"] = title
    child_env["BT7H_TOAST_BODY"] = message
    return child_env


def _is_windows_toast_supported() -> bool:
    return os.name == "nt"


def _default_toast_sender(title: str, message: str) -> ChannelDispatchOutcome:
    if not _is_windows_toast_supported():
        return ChannelDispatchOutcome(
            channel="windows_toast",
            status="SKIPPED_UNSUPPORTED",
            detail="Windows Toast unavailable on non-Windows host",
        )
    ps_script = (
        "$ErrorActionPreference = 'Stop'; "
        "[Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] | Out-Null; "
        "[Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom.XmlDocument, ContentType = WindowsRuntime] | Out-Null; "
        "$t = [System.Security.SecurityElement]::Escape($env:BT7H_TOAST_TITLE); "
        "$m = [System.Security.SecurityElement]::Escape($env:BT7H_TOAST_BODY); "
        "$xml = New-Object Windows.Data.Xml.Dom.XmlDocument; "
        "$xml.LoadXml(\"<toast><visual><binding template='ToastGeneric'><text>$t</text><text>$m</text></binding></visual></toast>\"); "
        "$toast = [Windows.UI.Notifications.ToastNotification]::new($xml); "
        "[Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier('TopstepChartApp').Show($toast)"
    )
    child_env = _sanitized_toast_env(title, message)
    try:
        subprocess.Popen(
            [
                "powershell.exe",
                "-NoProfile",
                "-NonInteractive",
                "-WindowStyle",
                "Hidden",
                "-Command",
                ps_script,
            ],
            env=child_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        return ChannelDispatchOutcome(
            channel="windows_toast",
            status="DISPATCHED_ASYNC",
            detail="Dispatched non-blocking toast",
        )
    except Exception as exc:
        return ChannelDispatchOutcome(
            channel="windows_toast",
            status="FAILED",
            detail=f"Toast invocation failed: {exc}",
        )


def compute_clean_oos_progress(duckdb_path: Path) -> CleanOOSProgress | None:
    """Query active FROZEN campaign clean OOS metrics from DuckDB in read-only mode."""
    if not duckdb_path.is_file():
        return None
    conn = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        table_rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
        tables = {str(r[0]) for r in table_rows}
        if "evaluation_campaigns" not in tables:
            return None

        camp_row = conn.execute(
            """
            SELECT campaign_id, campaign_name, champion_policy_id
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
            return None

        campaign_id = str(camp_row[0])
        campaign_name = str(camp_row[1])
        champion_policy_id = str(camp_row[2])

        excluded_count = 0
        opp_ids: set[str] = set()
        globex_dates: set[date] = set()
        iso_weeks: set[str] = set()
        wins = 0
        losses = 0
        campaign_provider = "topstepx"
        campaign_live_mode = False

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
            has_scope_cols = {"provider", "live_mode"} <= outcome_cols
            has_dedup_cols = {"created_at_utc", "run_id"} <= outcome_cols

            if has_scope_cols:
                order_cols = (
                    "ORDER BY created_at_utc DESC, run_id DESC"
                    if has_dedup_cols
                    else ""
                )
                scope_row = conn.execute(
                    f"""
                    SELECT provider, live_mode
                    FROM action_outcomes
                    WHERE campaign_id = ? AND policy_id = ?
                      AND decision_time_utc > ?
                      AND decision_time_utc <= ?
                    {order_cols}
                    LIMIT 1
                    """,
                    [
                        campaign_id,
                        champion_policy_id,
                        INSPECTED_OCT_DEC_2026_END_UTC,
                        MAX_VALID_EPOCH_SEC,
                    ],
                ).fetchone()
                if scope_row is not None:
                    campaign_provider = str(scope_row[0])
                    campaign_live_mode = bool(scope_row[1])

            if has_scope_cols and has_dedup_cols:
                outcome_sql = """
                    SELECT opportunity_id, decision_time_utc, outcome_status, net_pnl_dollars
                    FROM action_outcomes
                    WHERE campaign_id = ? AND policy_id = ?
                      AND provider = ? AND live_mode = ?
                      AND decision_time_utc <= ?
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY opportunity_id
                        ORDER BY created_at_utc DESC, run_id DESC
                    ) = 1
                """
                outcome_params: list[Any] = [
                    campaign_id,
                    champion_policy_id,
                    campaign_provider,
                    campaign_live_mode,
                    MAX_VALID_EPOCH_SEC,
                ]
            elif has_dedup_cols:
                outcome_sql = """
                    SELECT opportunity_id, decision_time_utc, outcome_status, net_pnl_dollars
                    FROM action_outcomes
                    WHERE campaign_id = ? AND policy_id = ?
                      AND decision_time_utc <= ?
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY opportunity_id
                        ORDER BY created_at_utc DESC, run_id DESC
                    ) = 1
                """
                outcome_params = [campaign_id, champion_policy_id, MAX_VALID_EPOCH_SEC]
            elif has_scope_cols:
                outcome_sql = """
                    SELECT opportunity_id, decision_time_utc, outcome_status, net_pnl_dollars
                    FROM action_outcomes
                    WHERE campaign_id = ? AND policy_id = ?
                      AND provider = ? AND live_mode = ?
                      AND decision_time_utc <= ?
                """
                outcome_params = [
                    campaign_id,
                    champion_policy_id,
                    campaign_provider,
                    campaign_live_mode,
                    MAX_VALID_EPOCH_SEC,
                ]
            else:
                outcome_sql = """
                    SELECT opportunity_id, decision_time_utc, outcome_status, net_pnl_dollars
                    FROM action_outcomes
                    WHERE campaign_id = ? AND policy_id = ?
                      AND decision_time_utc <= ?
                """
                outcome_params = [campaign_id, champion_policy_id, MAX_VALID_EPOCH_SEC]

            outcome_rows = conn.execute(outcome_sql, outcome_params).fetchall()
            for opp_id, decision_utc_raw, outcome_status, net_pnl in outcome_rows:
                try:
                    ts = int(decision_utc_raw)
                except (TypeError, ValueError, OverflowError):
                    continue
                if ts <= INSPECTED_OCT_DEC_2026_END_UTC:
                    if ts >= INSPECTED_OCT_DEC_2026_START_UTC:
                        excluded_count += 1
                    continue
                g_date = globex_trading_date(ts)
                if g_date is None:
                    continue
                opp_ids.add(str(opp_id))
                globex_dates.add(g_date)
                iso_weeks.add(globex_iso_week(g_date))
                if str(outcome_status) in {"FILLED", "FILLED_CLOSED"} and net_pnl is not None:
                    try:
                        pnl_val = float(net_pnl)
                    except (TypeError, ValueError, OverflowError):
                        continue
                    if not math.isfinite(pnl_val):
                        continue
                    if pnl_val > 0.0:
                        wins += 1
                    else:
                        losses += 1

        rolls_completed = 0
        if "contract_rollover_ledger" in tables:
            roll_row = conn.execute(
                """
                WITH latest_rolls AS (
                    SELECT provider, live_mode, root_symbol, timeframe, source_kind,
                           roll_seq, roll_status, roll_decision_utc
                    FROM contract_rollover_ledger
                    WHERE provider = ? AND live_mode = ?
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY provider, live_mode, root_symbol, timeframe, source_kind, roll_seq
                        ORDER BY revision_seq DESC
                    ) = 1
                )
                SELECT COUNT(DISTINCT (provider, live_mode, root_symbol, timeframe, source_kind, roll_seq))
                FROM latest_rolls
                WHERE roll_status IN ('COMPLETED', 'COMMITTED')
                  AND roll_decision_utc > ?
                """,
                [campaign_provider, campaign_live_mode, INSPECTED_OCT_DEC_2026_END_UTC],
            ).fetchone()
            if roll_row is not None and roll_row[0] is not None:
                rolls_completed = int(roll_row[0])

        n_groups = len(opp_ids)
        globex_days = len(globex_dates)
        active_weeks = len(iso_weeks)
        minority_class_count = min(wins, losses)

        s01_ready = (
            n_groups >= 30
            and active_weeks >= 8
            and globex_days >= 10
            and wins >= 8
            and losses >= 8
        )
        wp5b_ready = (
            n_groups >= 60
            and active_weeks >= 16
            and minority_class_count >= 15
        )
        wp5c_ready = (
            n_groups >= 200
            and active_weeks >= 45
            and rolls_completed >= 2
        )

        return CleanOOSProgress(
            campaign_id=campaign_id,
            campaign_name=campaign_name,
            champion_policy_id=champion_policy_id,
            n_groups=n_groups,
            globex_days=globex_days,
            active_weeks=active_weeks,
            wins=wins,
            losses=losses,
            minority_class_count=minority_class_count,
            rolls_completed=rolls_completed,
            excluded_oct_dec_2026_count=excluded_count,
            s01_ready=s01_ready,
            wp5b_ready=wp5b_ready,
            wp5c_ready=wp5c_ready,
        )
    finally:
        conn.close()


def _load_ledger(ledger_path: Path) -> dict[str, Any]:
    if not ledger_path.is_file():
        return {"schema_version": LEDGER_SCHEMA_VERSION, "campaigns": {}}
    raw = json.loads(ledger_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("milestone_alerts_sent.json root must be a JSON object")
    campaigns = raw.get("campaigns")
    if campaigns is None:
        campaigns = {}
    if not isinstance(campaigns, dict):
        raise ValueError("milestone_alerts_sent.json 'campaigns' must be a JSON object")
    return {
        "schema_version": str(raw.get("schema_version") or LEDGER_SCHEMA_VERSION),
        "campaigns": campaigns,
    }


def _is_milestone_delivered(entry: Any) -> bool:
    if not isinstance(entry, dict):
        return False
    if entry.get("claimed_for_dispatch") is True or entry.get("delivered") is True:
        return True
    if "delivered" in entry or "claimed_for_dispatch" in entry:
        return False
    channels = entry.get("channels")
    if isinstance(channels, dict):
        return any(
            isinstance(ch, dict) and ch.get("status") in {"SENT", "DISPATCHED_ASYNC"}
            for ch in channels.values()
        )
    return False


def _format_milestone_message(milestone: str, progress: CleanOOSProgress) -> tuple[str, str]:
    title = f"BT_7H Research Milestone: {milestone}"
    body = (
        f"[{milestone}] Campaign {progress.campaign_id} ({progress.champion_policy_id})\n"
        f"Clean OOS (excl. Oct-Dec 2026): N_groups={progress.n_groups}, "
        f"weeks={progress.active_weeks}, globex_days={progress.globex_days}, "
        f"W/L={progress.wins}/{progress.losses}, rolls={progress.rolls_completed}"
    )
    return title, body


def _timeout_result(
    *,
    ledger_path: Path,
    t0: float,
    eff_budget: float,
    campaign_id: str | None = None,
    progress: CleanOOSProgress | None = None,
    ready_milestones: tuple[str, ...] = (),
    already_sent_milestones: tuple[str, ...] = (),
    detail: str | None = None,
) -> MilestoneAlertRunResult:
    msg = detail or f"Milestone alert stage exceeded {eff_budget:.2f}s wall-clock budget"
    return MilestoneAlertRunResult(
        status="TIMEOUT_BUDGET_EXCEEDED",
        campaign_id=campaign_id,
        progress=progress,
        ready_milestones=ready_milestones,
        already_sent_milestones=already_sent_milestones,
        triggered_milestones=(),
        dispatches=(),
        errors=(msg,),
        ledger_path=ledger_path,
        duration_sec=round(time.monotonic() - t0, 6),
    )


def _run_milestone_alerts_inner(
    config: ArchiveConfig,
    *,
    t0: float,
    deadline: float,
    env: Mapping[str, str] | None,
    telegram_sender: TelegramSender | None,
    toast_sender: ToastSender | None,
    ts: int,
    lock_timeout_sec: float,
    cancel_event: threading.Event | None = None,
) -> MilestoneAlertRunResult:
    ledger_path = config.ops_dir / LEDGER_FILENAME
    lock_path = config.ops_dir / ALERT_LOCK_FILENAME
    eff_budget = max(0.05, deadline - t0)

    if cancel_event is not None and cancel_event.is_set():
        return _timeout_result(ledger_path=ledger_path, t0=t0, eff_budget=eff_budget)

    try:
        progress = compute_clean_oos_progress(config.duckdb_path)
    except Exception as exc:
        return MilestoneAlertRunResult(
            status="READ_ERROR",
            campaign_id=None,
            progress=None,
            ready_milestones=(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(_redact_text(str(exc)),),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
        )

    if progress is None:
        return MilestoneAlertRunResult(
            status="NO_ACTIVE_CAMPAIGN",
            campaign_id=None,
            progress=None,
            ready_milestones=(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
        )

    ready = progress.ready_milestones()
    if cancel_event is not None and cancel_event.is_set():
        return _timeout_result(
            ledger_path=ledger_path,
            t0=t0,
            eff_budget=eff_budget,
            campaign_id=progress.campaign_id,
            progress=progress,
            ready_milestones=ready,
        )

    try:
        lock_ctx = WarehouseWriterLock(lock_path, timeout_sec=lock_timeout_sec)
        lock_ctx.acquire()
    except WarehouseLockBusyError as exc:
        return MilestoneAlertRunResult(
            status="LOCK_BUSY",
            campaign_id=progress.campaign_id,
            progress=progress,
            ready_milestones=ready,
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(_redact_text(str(exc)),),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
        )
    except Exception as exc:
        return MilestoneAlertRunResult(
            status="LEDGER_ERROR",
            campaign_id=progress.campaign_id,
            progress=progress,
            ready_milestones=ready,
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(_redact_text(str(exc)),),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
        )

    try:
        if cancel_event is not None and cancel_event.is_set():
            return _timeout_result(
                ledger_path=ledger_path,
                t0=t0,
                eff_budget=eff_budget,
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
            )

        try:
            ledger = _load_ledger(ledger_path)
        except Exception as exc:
            return MilestoneAlertRunResult(
                status="LEDGER_ERROR",
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
                already_sent_milestones=(),
                triggered_milestones=(),
                dispatches=(),
                errors=(_redact_text(str(exc)),),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
            )

        camp_entries = ledger["campaigns"].get(progress.campaign_id)
        if not isinstance(camp_entries, dict):
            camp_entries = {}
        already_sent = tuple(
            m for m in MILESTONE_ORDER if _is_milestone_delivered(camp_entries.get(m))
        )
        pending = tuple(
            m for m in ready if not _is_milestone_delivered(camp_entries.get(m))
        )

        if not pending:
            return MilestoneAlertRunResult(
                status="NO_NEW_MILESTONES",
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
                already_sent_milestones=already_sent,
                triggered_milestones=(),
                dispatches=(),
                errors=(),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
            )

        bot_token, chat_id, api_base_url = _load_telegram_credentials(config.repo_root, env=env)
        eff_toast_sender = toast_sender or _default_toast_sender
        has_telegram = bool(bot_token and chat_id)
        has_toast = toast_sender is not None or _is_windows_toast_supported()
        remaining_before_claim = deadline - time.monotonic()
        telegram_can_run = has_telegram and remaining_before_claim > MIN_TELEGRAM_BUDGET_SEC
        if not has_toast and not telegram_can_run:
            if has_telegram and remaining_before_claim <= MIN_TELEGRAM_BUDGET_SEC:
                return _timeout_result(
                    ledger_path=ledger_path,
                    t0=t0,
                    eff_budget=eff_budget,
                    campaign_id=progress.campaign_id,
                    progress=progress,
                    ready_milestones=ready,
                    already_sent_milestones=already_sent,
                    detail="Milestone alert stage budget exhausted before dispatch",
                )
            return MilestoneAlertRunResult(
                status="DISPATCH_ERROR",
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
                already_sent_milestones=already_sent,
                triggered_milestones=(),
                dispatches=(),
                errors=("No milestone alert dispatch channels configured or available",),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
            )

        if cancel_event is not None and cancel_event.is_set():
            return _timeout_result(
                ledger_path=ledger_path,
                t0=t0,
                eff_budget=eff_budget,
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
                already_sent_milestones=already_sent,
            )

        # Write-ahead claim-before-send locks in claimed_for_dispatch=True at-most-once
        # once at least one dispatch channel is usable and within budget (WP4-REL-01).
        claimed_records: dict[str, dict[str, Any]] = {}
        for milestone in pending:
            claimed_records[milestone] = {
                "milestone": milestone,
                "campaign_id": progress.campaign_id,
                "sent_at_utc": ts,
                "claimed_for_dispatch": True,
                "delivered": False,
                "metrics": progress.to_metrics_dict(),
                "channels": {
                    "telegram": {"status": "CLAIMED_PENDING"},
                    "windows_toast": {"status": "CLAIMED_PENDING"},
                },
            }

        claimed_camp = {**camp_entries, **claimed_records}
        claimed_ledger = {
            "schema_version": LEDGER_SCHEMA_VERSION,
            "campaigns": {
                **ledger["campaigns"],
                progress.campaign_id: claimed_camp,
            },
        }
        try:
            ledger_path.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write_json(ledger_path, claimed_ledger)
        except Exception as exc:
            return MilestoneAlertRunResult(
                status="LEDGER_ERROR",
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
                already_sent_milestones=already_sent,
                triggered_milestones=(),
                dispatches=(),
                errors=(_redact_text(f"Atomic ledger claim failed: {exc}", bot_token, chat_id),),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
            )

        dispatches: list[dict[str, Any]] = []
        errors: list[str] = []
        triggered: list[str] = []
        updated_records: dict[str, dict[str, Any]] = dict(claimed_records)

        for milestone in pending:
            if cancel_event is not None and cancel_event.is_set():
                return _timeout_result(
                    ledger_path=ledger_path,
                    t0=t0,
                    eff_budget=eff_budget,
                    campaign_id=progress.campaign_id,
                    progress=progress,
                    ready_milestones=ready,
                    already_sent_milestones=already_sent,
                )
            title, body = _format_milestone_message(milestone, progress)
            remaining = deadline - time.monotonic()
            if remaining <= MIN_TELEGRAM_BUDGET_SEC:
                tg_res = ChannelDispatchOutcome(
                    channel="telegram",
                    status="TIMEOUT_BUDGET_EXCEEDED",
                    detail="Milestone alert stage budget exhausted",
                )
            else:
                try:
                    if telegram_sender is not None:
                        tg_res = telegram_sender(bot_token, chat_id, body, api_base_url)
                    else:
                        tg_res = _default_telegram_sender(
                            bot_token,
                            chat_id,
                            body,
                            api_base_url,
                            timeout_sec=min(MAX_TELEGRAM_TIMEOUT_SEC, remaining),
                        )
                except Exception as exc:
                    tg_res = ChannelDispatchOutcome(
                        channel="telegram",
                        status="FAILED",
                        detail=_redact_text(str(exc), bot_token, chat_id),
                    )
            if cancel_event is not None and cancel_event.is_set():
                return _timeout_result(
                    ledger_path=ledger_path,
                    t0=t0,
                    eff_budget=eff_budget,
                    campaign_id=progress.campaign_id,
                    progress=progress,
                    ready_milestones=ready,
                    already_sent_milestones=already_sent,
                )
            try:
                toast_res = eff_toast_sender(title, body)
            except Exception as exc:
                toast_res = ChannelDispatchOutcome(
                    channel="windows_toast",
                    status="FAILED",
                    detail=_redact_text(str(exc), bot_token, chat_id),
                )

            channels_payload: dict[str, Any] = {
                "telegram": {
                    "status": tg_res.status,
                    **(
                        {"detail": _redact_text(tg_res.detail, bot_token, chat_id)}
                        if tg_res.detail
                        else {}
                    ),
                },
                "windows_toast": {
                    "status": toast_res.status,
                    **(
                        {"detail": _redact_text(toast_res.detail, bot_token, chat_id)}
                        if toast_res.detail
                        else {}
                    ),
                },
            }
            if tg_res.status in {"FAILED", "TIMEOUT_BUDGET_EXCEEDED"}:
                errors.append(
                    _redact_text(
                        f"{milestone} telegram {tg_res.status.lower()}: {tg_res.detail or 'unknown error'}",
                        bot_token,
                        chat_id,
                    )
                )
            if toast_res.status == "FAILED":
                errors.append(
                    _redact_text(
                        f"{milestone} windows_toast failed: {toast_res.detail or 'unknown error'}",
                        bot_token,
                        chat_id,
                    )
                )

            sent_any = tg_res.status == "SENT" or toast_res.status in {"SENT", "DISPATCHED_ASYNC"}
            dispatches.append(
                {
                    "milestone": milestone,
                    "sent_any": sent_any,
                    "channels": channels_payload,
                }
            )
            if sent_any:
                triggered.append(milestone)
            updated_records[milestone] = {
                **claimed_records[milestone],
                "claimed_for_dispatch": True,
                "delivered": bool(sent_any),
                "channels": channels_payload,
            }

        if cancel_event is not None and cancel_event.is_set():
            return _timeout_result(
                ledger_path=ledger_path,
                t0=t0,
                eff_budget=eff_budget,
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
                already_sent_milestones=already_sent,
            )

        # Best-effort channel outcome & delivered-flag update after write-ahead claim
        try:
            final_ledger = {
                "schema_version": LEDGER_SCHEMA_VERSION,
                "campaigns": {
                    **ledger["campaigns"],
                    progress.campaign_id: {**camp_entries, **updated_records},
                },
            }
            _atomic_write_json(ledger_path, final_ledger)
        except Exception as exc:
            errors.append(
                _redact_text(f"Post-dispatch ledger update failed: {exc}", bot_token, chat_id)
            )

        if triggered and not errors:
            final_status = "ALERTED"
        elif triggered and errors:
            final_status = "PARTIAL_ALERT"
        else:
            final_status = "DISPATCH_ERROR"

        return MilestoneAlertRunResult(
            status=final_status,
            campaign_id=progress.campaign_id,
            progress=progress,
            ready_milestones=ready,
            already_sent_milestones=already_sent,
            triggered_milestones=tuple(triggered),
            dispatches=tuple(dispatches),
            errors=tuple(errors),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
        )
    finally:
        lock_ctx.release()


def evaluate_and_dispatch_milestone_alerts(
    config: ArchiveConfig,
    *,
    env: Mapping[str, str] | None = None,
    telegram_sender: TelegramSender | None = None,
    toast_sender: ToastSender | None = None,
    now_utc: int | None = None,
    lock_timeout_sec: float = DEFAULT_ALERT_LOCK_TIMEOUT_SEC,
    stage_budget_sec: float = STAGE_BUDGET_SEC,
) -> MilestoneAlertRunResult:
    """Evaluate clean OOS readiness and dispatch newly crossed milestones within wall-clock budget."""
    t0 = time.monotonic()
    eff_budget = max(0.05, float(stage_budget_sec))
    deadline = t0 + eff_budget
    ledger_path = config.ops_dir / LEDGER_FILENAME
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)

    done_event = threading.Event()
    cancel_event = threading.Event()
    result_box: list[MilestoneAlertRunResult] = []
    exc_box: list[BaseException] = []

    def _worker() -> None:
        try:
            res = _run_milestone_alerts_inner(
                config,
                t0=t0,
                deadline=deadline,
                env=env,
                telegram_sender=telegram_sender,
                toast_sender=toast_sender,
                ts=ts,
                lock_timeout_sec=lock_timeout_sec,
                cancel_event=cancel_event,
            )
            result_box.append(res)
        except BaseException as exc:  # pragma: no cover - defensive worker guard
            exc_box.append(exc)
        finally:
            done_event.set()

    worker = threading.Thread(target=_worker, daemon=True, name="bt7h-milestone-alerts")
    worker.start()

    remaining = max(0.01, deadline - time.monotonic())
    if not done_event.wait(timeout=remaining):
        cancel_event.set()
        return _timeout_result(ledger_path=ledger_path, t0=t0, eff_budget=eff_budget)

    if exc_box:
        return MilestoneAlertRunResult(
            status="DISPATCH_ERROR",
            campaign_id=None,
            progress=None,
            ready_milestones=(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(_redact_text(str(exc_box[0])),),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
        )

    return result_box[0]
