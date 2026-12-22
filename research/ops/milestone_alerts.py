"""WP4 & R1B: Multi-campaign OOS milestone alerts, external dispatch fence, journal, and re-arm."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import duckdb

from research.archive.config import ArchiveConfig, load_archive_config
from research.archive.lock import WarehouseLockBusyError, WarehouseWriterLock
from research.archive.publisher import _atomic_write_json
from research.eval.campaign import (
    CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
    CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
    INSPECTED_OCT_DEC_2026_END_UTC,
    INSPECTED_OCT_DEC_2026_START_UTC,
    classify_campaign_window,
)

NY_TZ = ZoneInfo("America/New_York")
LEDGER_SCHEMA_VERSION = "bt7h.ops.milestone_alerts_sent.v1"
LEDGER_FILENAME = "milestone_alerts_sent.json"
ALERT_LOCK_FILENAME = "milestone_alerts.lock"

FENCE_LOCK_FILENAME = "dispatch_fence.lock"
FENCE_STATE_FILENAME = "dispatch_fence_state.json"
CLAIMS_JOURNAL_FILENAME = "milestone_claims_journal.jsonl"
REARM_RECEIPT_FILENAME = "rearm_reconciliation_receipt.json"
SHADOW_STATE_FILENAME = "shadow_capture_state.json"
SNAPSHOT_MANIFEST_FILENAME = "research_snapshot_manifest.json"

FENCE_STATE_SCHEMA_VERSION = "bt7h.ops.dispatch_fence_state.v1"
CLAIMS_JOURNAL_SCHEMA_VERSION = "bt7h.ops.milestone_claims_journal.v1"
REARM_RECEIPT_SCHEMA_VERSION = "bt7h.ops.rearm_reconciliation_receipt.v1"
GENESIS_HASH = "GENESIS"

MILESTONE_S01 = "S01_READY"
MILESTONE_WP5B = "WP5B_READY"
MILESTONE_WP5C = "WP5C_READY"
MILESTONE_ORDER: tuple[str, ...] = (MILESTONE_S01, MILESTONE_WP5B, MILESTONE_WP5C)
MILESTONE_SET: frozenset[str] = frozenset(MILESTONE_ORDER)

V3_CAMPAIGN_IDS: tuple[str, ...] = (
    CAMPAIGN_ID_BT7H_V3_FUT_2027Q1,
    CAMPAIGN_ID_BT7H_V3_FX_2027Q1,
)
DEFAULT_V3_CAMPAIGN_ROOTS: dict[str, tuple[str, ...]] = {
    CAMPAIGN_ID_BT7H_V3_FUT_2027Q1: ("MES", "MNQ", "MYM", "MGC"),
    CAMPAIGN_ID_BT7H_V3_FX_2027Q1: ("6E", "6B", "6A"),
}

JournalRecordType = Literal["INSTANCE_INIT", "CLAIM", "INSTANCE_HANDOFF"]
_VALID_JOURNAL_RECORD_TYPES: frozenset[str] = frozenset(
    {"INSTANCE_INIT", "CLAIM", "INSTANCE_HANDOFF"}
)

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


class FenceReconciliationError(RuntimeError):
    """Raised on corrupt/truncated journal, hash mismatch, or sequence gap (FENCE_RECONCILIATION_ERROR)."""


class RearmError(RuntimeError):
    """Raised when post-restore re-arm or first-activation dispatch validation fails closed."""


class ClaimDurabilityError(RuntimeError):
    """Raised when durable pre-send claim persistence fails before invoking senders."""


@dataclass(frozen=True)
class CleanOOSProgress:
    """Clean OOS readiness metrics for an active FROZEN evaluation campaign."""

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
    schema_degraded: bool = False
    schema_error: str | None = None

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
    per_campaign_results: dict[str, dict[str, Any]] | None = None


TelegramSender = Callable[[str, str, str, str], ChannelDispatchOutcome]
ToastSender = Callable[[str, str], ChannelDispatchOutcome]


# ---------------------------------------------------------------------------
# External dispatch fence & journal paths / helpers (SEC-002: zero secrets)
# ---------------------------------------------------------------------------


def external_alert_dir(config: ArchiveConfig) -> Path:
    """Return validated external alert fence directory strictly outside ``warehouse_dir``."""
    ext_dir = config.external_alert_dir
    if ext_dir is None:
        ext_dir = config.warehouse_dir.parent / f"{config.warehouse_dir.name}_external_alerts"
    return ext_dir


def dispatch_fence_lock_path(config: ArchiveConfig) -> Path:
    return external_alert_dir(config) / FENCE_LOCK_FILENAME


def dispatch_fence_state_path(config: ArchiveConfig) -> Path:
    return external_alert_dir(config) / FENCE_STATE_FILENAME


def claims_journal_path(config: ArchiveConfig) -> Path:
    return external_alert_dir(config) / CLAIMS_JOURNAL_FILENAME


def rearm_receipt_path(config: ArchiveConfig) -> Path:
    return config.ops_dir / REARM_RECEIPT_FILENAME


def _shadow_state_path(config: ArchiveConfig) -> Path:
    return config.ops_dir / SHADOW_STATE_FILENAME


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _default_fence_state() -> dict[str, Any]:
    return {
        "schema_version": FENCE_STATE_SCHEMA_VERSION,
        "fence_epoch": 0,
        "active_dispatch_instance_id": None,
        "active_warehouse_id": None,
        "active_rearm_receipt_sha256": None,
        "quiesced": False,
        "quiesced_at_utc": None,
        "terminal_global_claim_seq": 0,
        "terminal_entry_sha256": GENESIS_HASH,
    }


def _compute_journal_entry_sha256(entry_body: Mapping[str, Any]) -> str:
    clean = {k: v for k, v in entry_body.items() if k != "entry_sha256"}
    return _sha256_text(_canonical_json(clean))


def _assert_no_secrets_in_payload(payload: Mapping[str, Any]) -> None:
    for key, val in payload.items():
        uk = str(key).upper()
        if uk in _SECRET_ENV_KEYS or any(sub in uk for sub in _SECRET_ENV_SUBSTRINGS):
            raise ValueError(f"Refusing to persist secret-like key {key!r} to fence/journal")
        if isinstance(val, str) and _TELEGRAM_BOT_URL_RE.search(val):
            raise ValueError("Refusing to persist Telegram bot URL into fence/journal")


def _append_journal_entry(journal_path: Path, entry_body: Mapping[str, Any]) -> dict[str, Any]:
    _assert_no_secrets_in_payload(entry_body)
    body = {
        "schema_version": CLAIMS_JOURNAL_SCHEMA_VERSION,
        **entry_body,
    }
    entry_sha = _compute_journal_entry_sha256(body)
    full_entry = {**body, "entry_sha256": entry_sha}
    journal_path.parent.mkdir(parents=True, exist_ok=True)
    line = _canonical_json(full_entry) + "\n"
    with journal_path.open("a", encoding="utf-8", newline="\n") as fh:
        fh.write(line)
        fh.flush()
        os.fsync(fh.fileno())
    return full_entry


def _load_fence_state_raw(config: ArchiveConfig) -> dict[str, Any]:
    path = dispatch_fence_state_path(config)
    if not path.is_file():
        return _default_fence_state()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FenceReconciliationError(
            f"FENCE_RECONCILIATION_ERROR: corrupt dispatch_fence_state.json: {exc}"
        ) from exc
    if not isinstance(raw, dict):
        raise FenceReconciliationError(
            "FENCE_RECONCILIATION_ERROR: dispatch_fence_state.json root must be an object"
        )
    required = {
        "schema_version",
        "fence_epoch",
        "active_dispatch_instance_id",
        "active_warehouse_id",
        "active_rearm_receipt_sha256",
        "quiesced",
        "quiesced_at_utc",
        "terminal_global_claim_seq",
        "terminal_entry_sha256",
    }
    missing = required - set(raw.keys())
    if missing:
        raise FenceReconciliationError(
            f"FENCE_RECONCILIATION_ERROR: dispatch_fence_state.json missing keys: {sorted(missing)}"
        )
    seq = raw.get("terminal_global_claim_seq")
    epoch = raw.get("fence_epoch")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
        raise FenceReconciliationError(
            f"FENCE_RECONCILIATION_ERROR: invalid terminal_global_claim_seq={seq!r}"
        )
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
        raise FenceReconciliationError(
            f"FENCE_RECONCILIATION_ERROR: invalid fence_epoch={epoch!r}"
        )
    if not isinstance(raw.get("quiesced"), bool):
        raise FenceReconciliationError("FENCE_RECONCILIATION_ERROR: quiesced must be bool")
    if not isinstance(raw.get("terminal_entry_sha256"), str) or not raw["terminal_entry_sha256"]:
        raise FenceReconciliationError(
            "FENCE_RECONCILIATION_ERROR: invalid terminal_entry_sha256"
        )
    return dict(raw)


def _read_and_validate_journal(
    journal_path: Path,
) -> tuple[list[dict[str, Any]], dict[int, tuple[str | None, int, str]]]:
    """Validate unbroken +1 hash-chained journal from (None, 0, GENESIS).

    Returns ``(entries, verified_states_by_seq)`` where ``verified_states_by_seq[seq]``
    is ``(current_instance_id, seq, entry_sha256)``.
    """
    verified_states: dict[int, tuple[str | None, int, str]] = {0: (None, 0, GENESIS_HASH)}
    if not journal_path.is_file():
        return [], verified_states

    try:
        raw_bytes = journal_path.read_bytes()
    except OSError as exc:
        raise FenceReconciliationError(
            f"FENCE_RECONCILIATION_ERROR: failed reading claims journal: {exc}"
        ) from exc

    if not raw_bytes:
        return [], verified_states

    try:
        raw_text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise FenceReconciliationError(
            f"FENCE_RECONCILIATION_ERROR: invalid UTF-8 in claims journal: {exc}"
        ) from exc

    if not raw_text.endswith("\n"):
        raise FenceReconciliationError(
            "FENCE_RECONCILIATION_ERROR: truncated trailing line in claims journal"
        )

    lines = raw_text[:-1].split("\n")
    entries: list[dict[str, Any]] = []
    prev_seq = 0
    prev_sha = GENESIS_HASH
    current_instance: str | None = None

    for line_idx, line in enumerate(lines, start=1):
        if not line.strip():
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: blank line at journal line {line_idx}"
            )
        try:
            entry = json.loads(line)
        except json.JSONDecodeError as exc:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: corrupt JSON at journal line {line_idx}: {exc}"
            ) from exc
        if not isinstance(entry, dict):
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: journal line {line_idx} must be an object"
            )

        rec_type = entry.get("record_type")
        if rec_type not in _VALID_JOURNAL_RECORD_TYPES:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: invalid record_type={rec_type!r} at line {line_idx}"
            )

        seq = entry.get("global_claim_seq")
        if isinstance(seq, bool) or not isinstance(seq, int):
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: non-integer global_claim_seq={seq!r} at line {line_idx}"
            )
        expected_seq = prev_seq + 1
        if seq != expected_seq:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: sequence gap at line {line_idx}: "
                f"expected {expected_seq}, got {seq}"
            )

        prev_entry_sha = entry.get("prev_entry_sha256")
        if prev_entry_sha != prev_sha:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: prev_entry_sha256 mismatch at seq={seq}"
            )

        entry_sha = entry.get("entry_sha256")
        expected_sha = _compute_journal_entry_sha256(entry)
        if not isinstance(entry_sha, str) or entry_sha != expected_sha:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: entry_sha256 mismatch at seq={seq}"
            )

        if rec_type == "INSTANCE_INIT":
            if seq != 1:
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: INSTANCE_INIT forbidden at seq={seq} (must be 1)"
                )
            new_inst = entry.get("new_dispatch_instance_id")
            wh_id = entry.get("warehouse_id")
            if not isinstance(new_inst, str) or not new_inst.strip():
                raise FenceReconciliationError(
                    "FENCE_RECONCILIATION_ERROR: INSTANCE_INIT missing new_dispatch_instance_id"
                )
            if not isinstance(wh_id, str) or not wh_id.strip():
                raise FenceReconciliationError(
                    "FENCE_RECONCILIATION_ERROR: INSTANCE_INIT missing warehouse_id"
                )
            current_instance = new_inst
        elif seq == 1:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: seq=1 must be INSTANCE_INIT, got {rec_type!r}"
            )
        elif rec_type == "CLAIM":
            inst = entry.get("dispatch_instance_id")
            cid = entry.get("campaign_id")
            mid = entry.get("milestone_id")
            if inst != current_instance:
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: CLAIM seq={seq} dispatch_instance_id "
                    f"{inst!r} != current {current_instance!r}"
                )
            if not isinstance(cid, str) or not cid.strip():
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: CLAIM seq={seq} missing campaign_id"
                )
            if not isinstance(mid, str) or not mid.strip():
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: CLAIM seq={seq} missing milestone_id"
                )
        elif rec_type == "INSTANCE_HANDOFF":
            p_inst = entry.get("prev_dispatch_instance_id")
            n_inst = entry.get("new_dispatch_instance_id")
            r_wh = entry.get("restored_warehouse_id")
            r_sha = entry.get("rearm_receipt_sha256")
            if p_inst != current_instance:
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: INSTANCE_HANDOFF seq={seq} "
                    f"prev_dispatch_instance_id {p_inst!r} != current {current_instance!r}"
                )
            if not isinstance(n_inst, str) or not n_inst.strip():
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: INSTANCE_HANDOFF seq={seq} missing new_dispatch_instance_id"
                )
            if not isinstance(r_wh, str) or not r_wh.strip():
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: INSTANCE_HANDOFF seq={seq} missing restored_warehouse_id"
                )
            if not isinstance(r_sha, str) or not r_sha.strip():
                raise FenceReconciliationError(
                    f"FENCE_RECONCILIATION_ERROR: INSTANCE_HANDOFF seq={seq} missing rearm_receipt_sha256"
                )
            current_instance = n_inst

        prev_seq = seq
        prev_sha = entry_sha
        verified_states[seq] = (current_instance, seq, entry_sha)
        entries.append(entry)

    return entries, verified_states


def _ensure_local_ledger_claim(
    config: ArchiveConfig,
    *,
    campaign_id: str,
    milestone_id: str,
    global_claim_seq: int,
    claimed_at_utc: int,
    reconciled: bool = False,
) -> None:
    """Idempotently mark ``(campaign_id, milestone_id)`` as ``claimed_for_dispatch=True``."""
    ledger_path = config.ops_dir / LEDGER_FILENAME
    ledger = _load_ledger(ledger_path)
    campaigns = dict(ledger["campaigns"])
    camp_entries = dict(campaigns.get(campaign_id) or {})
    existing = camp_entries.get(milestone_id)
    if isinstance(existing, dict) and existing.get("claimed_for_dispatch") is True:
        return
    new_entry: dict[str, Any] = {
        **(existing if isinstance(existing, dict) else {}),
        "milestone": milestone_id,
        "campaign_id": campaign_id,
        "sent_at_utc": int((existing or {}).get("sent_at_utc") or claimed_at_utc),
        "claimed_for_dispatch": True,
        "delivered": bool((existing or {}).get("delivered", False)),
        "global_claim_seq": int(global_claim_seq),
    }
    if reconciled:
        new_entry["reconciled_from_journal"] = True
    camp_entries[milestone_id] = new_entry
    campaigns[campaign_id] = camp_entries
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_write_json(
        ledger_path,
        {"schema_version": LEDGER_SCHEMA_VERSION, "campaigns": campaigns},
    )


def sample_baseline_tuple(config: ArchiveConfig) -> tuple[str | None, int, str]:
    """Sample coherent baseline tuple ``(instance_id, global_claim_seq, entry_sha256)``."""
    fence = _load_fence_state_raw(config)
    seq = int(fence["terminal_global_claim_seq"])
    if seq == 0 and fence["active_dispatch_instance_id"] is None:
        return (None, 0, GENESIS_HASH)
    inst = fence["active_dispatch_instance_id"]
    return (str(inst) if inst is not None else None, seq, str(fence["terminal_entry_sha256"]))


def reconcile_fence_with_journal(
    config: ArchiveConfig,
    *,
    lock_timeout_sec: float = 5.0,
    _lock_held: bool = False,
) -> dict[str, Any]:
    """Reconcile external ``dispatch_fence_state.json`` with durable journal tail under lock."""

    def _do_reconcile() -> dict[str, Any]:
        fence = _load_fence_state_raw(config)
        j_path = claims_journal_path(config)
        entries, verified_states = _read_and_validate_journal(j_path)

        fence_seq = int(fence["terminal_global_claim_seq"])
        fence_sha = str(fence["terminal_entry_sha256"])

        if not entries:
            if fence_seq != 0 or fence_sha != GENESIS_HASH:
                raise FenceReconciliationError(
                    "FENCE_RECONCILIATION_ERROR: fence ahead of empty claims journal"
                )
            return fence

        if fence_seq > len(entries):
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: fence seq={fence_seq} ahead of journal len={len(entries)}"
            )

        expected_inst, _, expected_sha = verified_states[fence_seq]
        if fence_sha != expected_sha:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: fence terminal_entry_sha256 mismatch at seq={fence_seq}"
            )
        if fence_seq >= 1 and fence["active_dispatch_instance_id"] != expected_inst:
            raise FenceReconciliationError(
                f"FENCE_RECONCILIATION_ERROR: fence active_dispatch_instance_id "
                f"{fence['active_dispatch_instance_id']!r} != journal {expected_inst!r}"
            )

        f_path = dispatch_fence_state_path(config)
        f_path.parent.mkdir(parents=True, exist_ok=True)
        for entry in entries[fence_seq:]:
            seq = int(entry["global_claim_seq"])
            rec_type = entry["record_type"]
            if rec_type == "INSTANCE_INIT":
                receipt_sha_opt = entry.get("rearm_receipt_sha256")
                next_epoch = (
                    int(fence["fence_epoch"]) + 1
                    if receipt_sha_opt or fence.get("quiesced")
                    else 1
                )
                fence = {
                    "schema_version": FENCE_STATE_SCHEMA_VERSION,
                    "fence_epoch": next_epoch,
                    "active_dispatch_instance_id": str(entry["new_dispatch_instance_id"]),
                    "active_warehouse_id": str(entry["warehouse_id"]),
                    "active_rearm_receipt_sha256": (
                        str(receipt_sha_opt) if receipt_sha_opt is not None else None
                    ),
                    "quiesced": False,
                    "quiesced_at_utc": None,
                    "terminal_global_claim_seq": 1,
                    "terminal_entry_sha256": str(entry["entry_sha256"]),
                }
                _atomic_write_json(f_path, fence)
            elif rec_type == "CLAIM":
                fence = {
                    **fence,
                    "terminal_global_claim_seq": seq,
                    "terminal_entry_sha256": str(entry["entry_sha256"]),
                }
                _atomic_write_json(f_path, fence)
                _ensure_local_ledger_claim(
                    config,
                    campaign_id=str(entry["campaign_id"]),
                    milestone_id=str(entry["milestone_id"]),
                    global_claim_seq=seq,
                    claimed_at_utc=int(entry.get("claimed_at_utc") or 0),
                    reconciled=True,
                )
            elif rec_type == "INSTANCE_HANDOFF":
                fence = {
                    "schema_version": FENCE_STATE_SCHEMA_VERSION,
                    "fence_epoch": int(fence["fence_epoch"]) + 1,
                    "active_dispatch_instance_id": str(entry["new_dispatch_instance_id"]),
                    "active_warehouse_id": str(entry["restored_warehouse_id"]),
                    "active_rearm_receipt_sha256": str(entry["rearm_receipt_sha256"]),
                    "quiesced": False,
                    "quiesced_at_utc": None,
                    "terminal_global_claim_seq": seq,
                    "terminal_entry_sha256": str(entry["entry_sha256"]),
                }
                _atomic_write_json(f_path, fence)
        return fence

    if _lock_held:
        return _do_reconcile()
    with WarehouseWriterLock(dispatch_fence_lock_path(config), timeout_sec=lock_timeout_sec):
        return _do_reconcile()


def initialize_first_activation_dispatch(
    config: ArchiveConfig,
    *,
    warehouse_id: str,
    activated_at_utc: int | None = None,
    dispatch_instance_id: str | None = None,
    lock_timeout_sec: float = 5.0,
    _lock_held: bool = False,
) -> dict[str, Any]:
    """Gate 3 First Activation: persist durable ``INSTANCE_INIT`` at seq=1 and publish fence."""
    wh_id = warehouse_id.strip()
    if not wh_id:
        raise RearmError("warehouse_id must be non-empty for first activation")
    ts = int(datetime.now(UTC).timestamp()) if activated_at_utc is None else int(activated_at_utc)

    def _do_init() -> dict[str, Any]:
        fence = reconcile_fence_with_journal(config, _lock_held=True)
        if int(fence["terminal_global_claim_seq"]) != 0 or fence["active_dispatch_instance_id"] is not None:
            raise RearmError(
                "First activation denied: dispatch fence already initialized at "
                f"seq={fence['terminal_global_claim_seq']}"
            )
        inst_id = (
            dispatch_instance_id.strip()
            if dispatch_instance_id and dispatch_instance_id.strip()
            else f"inst_{uuid.uuid4().hex[:12]}"
        )
        init_entry = _append_journal_entry(
            claims_journal_path(config),
            {
                "record_type": "INSTANCE_INIT",
                "global_claim_seq": 1,
                "prev_entry_sha256": GENESIS_HASH,
                "new_dispatch_instance_id": inst_id,
                "warehouse_id": wh_id,
                "activated_at_utc": ts,
            },
        )
        new_fence = {
            "schema_version": FENCE_STATE_SCHEMA_VERSION,
            "fence_epoch": 1,
            "active_dispatch_instance_id": inst_id,
            "active_warehouse_id": wh_id,
            "active_rearm_receipt_sha256": None,
            "quiesced": False,
            "quiesced_at_utc": None,
            "terminal_global_claim_seq": 1,
            "terminal_entry_sha256": str(init_entry["entry_sha256"]),
        }
        _atomic_write_json(dispatch_fence_state_path(config), new_fence)
        shadow_state = _load_shadow_state_raw(config)
        updated_shadow_state = {
            **shadow_state,
            "lifecycle_mode": "FRESH_ACTIVE",
            "post_restore_dispatch_armed": True,
            "rearm_receipt_sha256": None,
        }
        _atomic_write_json(_shadow_state_path(config), updated_shadow_state)
        return new_fence

    if _lock_held:
        return _do_init()
    with WarehouseWriterLock(dispatch_fence_lock_path(config), timeout_sec=lock_timeout_sec):
        return _do_init()


def quiesce_dispatch_for_rollback(
    config: ArchiveConfig,
    *,
    now_utc: int | None = None,
    lock_timeout_sec: float = 5.0,
) -> dict[str, Any]:
    """Drain in-flight alert workers under ``dispatch_fence.lock``, quiesce, and bump epoch."""
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)
    with WarehouseWriterLock(dispatch_fence_lock_path(config), timeout_sec=lock_timeout_sec):
        fence = reconcile_fence_with_journal(config, _lock_held=True)
        updated = {
            **fence,
            "fence_epoch": int(fence["fence_epoch"]) + 1,
            "quiesced": True,
            "quiesced_at_utc": ts,
        }
        _atomic_write_json(dispatch_fence_state_path(config), updated)
        return updated


def _load_shadow_state_raw(config: ArchiveConfig) -> dict[str, Any]:
    path = _shadow_state_path(config)
    if not path.is_file():
        return {
            "schema_version": "bt7h.ops.shadow_capture_state.v1",
            "campaigns": {},
            "last_attempt_utc": None,
            "last_attempt_status": None,
            "last_successful_capture_utc": None,
            "lifecycle_mode": "RESTORED_DISARMED",
            "post_restore_dispatch_armed": False,
            "rearm_reconciliation_receipt": None,
            "rearm_receipt_sha256": None,
        }
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise RearmError("shadow_capture_state.json must be a JSON object")
    data.setdefault("campaigns", {})
    return data


def _read_snapshot_baseline_tuple(config: ArchiveConfig) -> tuple[str | None, int, str]:
    manifest_path = config.warehouse_dir / SNAPSHOT_MANIFEST_FILENAME
    if not manifest_path.is_file():
        raise RearmError(
            f"Snapshot manifest missing for baseline verification: {manifest_path}"
        )
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RearmError(f"Corrupt research_snapshot_manifest.json: {exc}") from exc
    if not isinstance(data, dict):
        raise RearmError("research_snapshot_manifest.json root must be an object")
    b_inst = data.get("baseline_dispatch_instance_id")
    b_seq = data.get("baseline_global_claim_seq")
    b_sha = data.get("baseline_entry_sha256")
    if b_inst is not None and (not isinstance(b_inst, str) or not b_inst.strip()):
        raise RearmError(f"Invalid baseline_dispatch_instance_id: {b_inst!r}")
    if isinstance(b_seq, bool) or not isinstance(b_seq, int) or b_seq < 0:
        raise RearmError(f"Invalid baseline_global_claim_seq: {b_seq!r}")
    if not isinstance(b_sha, str) or not b_sha.strip():
        raise RearmError(f"Invalid baseline_entry_sha256: {b_sha!r}")
    return (b_inst, b_seq, b_sha)


def _validate_owner_suppress_override(
    suppress_milestones: Iterable[str],
    restored_ledger: Mapping[str, Any],
    *,
    scope_campaigns: Sequence[str],
) -> set[str]:
    suppress_set = {str(m).strip() for m in suppress_milestones if str(m).strip()}
    unknown = suppress_set - MILESTONE_SET
    if unknown:
        raise RearmError(f"Unknown milestone names in suppress_milestones override: {sorted(unknown)}")
    campaigns_map = restored_ledger.get("campaigns")
    if not isinstance(campaigns_map, dict):
        campaigns_map = {}

    missing_required: set[str] = set()
    targets = list(scope_campaigns) or list(V3_CAMPAIGN_IDS)
    for milestone in MILESTONE_ORDER:
        proven_in_all = all(
            _is_milestone_delivered((campaigns_map.get(cid) or {}).get(milestone))
            for cid in targets
        )
        if not proven_in_all and milestone not in suppress_set:
            missing_required.add(milestone)

    if missing_required:
        raise RearmError(
            "Incomplete Owner --suppress-milestones override; missing uncovered milestones: "
            f"{sorted(missing_required)}"
        )
    return suppress_set


def rearm_post_restore_dispatch(
    config: ArchiveConfig,
    *,
    restored_snapshot_id: str,
    restored_warehouse_id: str,
    suppress_milestones: Iterable[str] | None = None,
    baseline_tuple: tuple[str | None, int, str] | None = None,
    now_utc: int | None = None,
    lock_timeout_sec: float = 5.0,
) -> dict[str, Any]:
    """Journal-only post-restore re-arm with resumable post-publication local arming."""
    snap_id = restored_snapshot_id.strip()
    wh_id = restored_warehouse_id.strip()
    if not snap_id or not wh_id:
        raise RearmError("restored_snapshot_id and restored_warehouse_id must be non-empty")
    ts = int(datetime.now(UTC).timestamp()) if now_utc is None else int(now_utc)

    with WarehouseWriterLock(dispatch_fence_lock_path(config), timeout_sec=lock_timeout_sec):
        fence = reconcile_fence_with_journal(config, _lock_held=True)
        shadow_state = _load_shadow_state_raw(config)
        r_path = rearm_receipt_path(config)
        local_receipt: dict[str, Any] | None = None
        if r_path.is_file():
            try:
                loaded = json.loads(r_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    local_receipt = loaded
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise RearmError(f"Corrupt local rearm_reconciliation_receipt.json: {exc}") from exc

        # Case 2: Resumable post-publication local arming recovery
        if fence["quiesced"] is False:
            active_sha = fence.get("active_rearm_receipt_sha256")
            if (
                active_sha
                and fence.get("active_warehouse_id") == wh_id
                and local_receipt is not None
                and local_receipt.get("rearm_receipt_sha256") == active_sha
                and local_receipt.get("restored_snapshot_id") == snap_id
                and shadow_state.get("post_restore_dispatch_armed") is False
            ):
                updated_state = {
                    **shadow_state,
                    "lifecycle_mode": "REARMED_ACTIVE",
                    "post_restore_dispatch_armed": True,
                    "rearm_receipt_sha256": str(active_sha),
                    "rearm_reconciliation_receipt": local_receipt,
                }
                _atomic_write_json(_shadow_state_path(config), updated_state)
                return {**local_receipt, "resumed_local_arming": True}
            raise RearmError(
                "Dispatch fence is not quiesced and does not match a resumable local re-arm receipt"
            )

        # Case 3: Normal quiesced re-arm (sole authoritative source = contiguous external journal)
        if shadow_state.get("post_restore_dispatch_armed") is True:
            raise RearmError("Restored shadow_capture_state is already armed; expected disarmed state")

        entries, verified_states = _read_and_validate_journal(claims_journal_path(config))
        term_seq = int(fence["terminal_global_claim_seq"])
        term_sha = str(fence["terminal_entry_sha256"])

        if term_seq != len(entries):
            raise RearmError(
                f"Journal length mismatch during re-arm: fence seq={term_seq}, journal len={len(entries)}"
            )
        cur_inst, _, cur_sha = verified_states[term_seq]
        if cur_sha != term_sha or cur_inst != fence["active_dispatch_instance_id"]:
            raise RearmError(
                "External fence does not match verified journal terminal state"
            )

        ledger_path = config.ops_dir / LEDGER_FILENAME
        restored_ledger = _load_ledger(ledger_path)

        journal_campaigns = {
            str(e["campaign_id"])
            for e in entries
            if e["record_type"] == "CLAIM" and int(e["global_claim_seq"]) <= term_seq
        }
        scope_campaigns = sorted(set(V3_CAMPAIGN_IDS) | set(restored_ledger["campaigns"].keys()) | journal_campaigns)

        suppress_set: set[str] | None = None
        if suppress_milestones is not None:
            suppress_set = _validate_owner_suppress_override(
                suppress_milestones,
                restored_ledger,
                scope_campaigns=scope_campaigns,
            )

        if baseline_tuple is not None:
            b_inst, b_seq, b_sha = baseline_tuple
        else:
            b_inst, b_seq, b_sha = _read_snapshot_baseline_tuple(config)

        verified_baseline = verified_states.get(b_seq)
        if verified_baseline is None or verified_baseline != (b_inst, b_seq, b_sha):
            raise RearmError(
                "Snapshot baseline tuple failed journal membership check: "
                f"got {(b_inst, b_seq, b_sha)!r}, verified={verified_baseline!r}"
            )

        # Monotonic union of restored ledger with ALL verified CLAIM entries in 1..term_seq
        merged_campaigns: dict[str, dict[str, Any]] = {
            cid: dict(val) if isinstance(val, dict) else {}
            for cid, val in restored_ledger["campaigns"].items()
        }
        for entry in entries:
            if entry["record_type"] != "CLAIM" or int(entry["global_claim_seq"]) > term_seq:
                continue
            cid = str(entry["campaign_id"])
            mid = str(entry["milestone_id"])
            camp_map = dict(merged_campaigns.get(cid) or {})
            existing = camp_map.get(mid)
            camp_map[mid] = {
                **(existing if isinstance(existing, dict) else {}),
                "milestone": mid,
                "campaign_id": cid,
                "sent_at_utc": int(
                    (existing or {}).get("sent_at_utc") or entry.get("claimed_at_utc") or ts
                ),
                "claimed_for_dispatch": True,
                "delivered": bool((existing or {}).get("delivered", False)),
                "global_claim_seq": int(entry["global_claim_seq"]),
                "reconciled_from_journal": True,
            }
            merged_campaigns[cid] = camp_map

        if suppress_set is not None:
            for cid in scope_campaigns:
                camp_map = dict(merged_campaigns.get(cid) or {})
                for mid in sorted(suppress_set):
                    existing = camp_map.get(mid)
                    if isinstance(existing, dict) and _is_milestone_delivered(existing):
                        continue
                    camp_map[mid] = {
                        **(existing if isinstance(existing, dict) else {}),
                        "milestone": mid,
                        "campaign_id": cid,
                        "sent_at_utc": int((existing or {}).get("sent_at_utc") or ts),
                        "claimed_for_dispatch": True,
                        "delivered": False,
                        "suppressed_by_owner_override": True,
                    }
                merged_campaigns[cid] = camp_map

        merged_ledger = {
            "schema_version": LEDGER_SCHEMA_VERSION,
            "campaigns": merged_campaigns,
        }
        ledger_path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write_json(ledger_path, merged_ledger)
        merged_ledger_sha = _sha256_file(ledger_path)

        new_instance_id = f"inst_{uuid.uuid4().hex[:12]}"
        receipt_body = {
            "schema_version": REARM_RECEIPT_SCHEMA_VERSION,
            "restored_snapshot_id": snap_id,
            "restored_warehouse_id": wh_id,
            "prev_dispatch_instance_id": fence["active_dispatch_instance_id"],
            "new_dispatch_instance_id": new_instance_id,
            "baseline_dispatch_instance_id": b_inst,
            "baseline_global_claim_seq": b_seq,
            "baseline_entry_sha256": b_sha,
            "terminal_global_claim_seq": term_seq,
            "terminal_entry_sha256": term_sha,
            "merged_ledger_sha256": merged_ledger_sha,
            "suppressed_milestones_override": sorted(suppress_set) if suppress_set else [],
            "rearmed_at_utc": ts,
        }
        receipt_sha = _sha256_text(_canonical_json(receipt_body))
        receipt = {**receipt_body, "rearm_receipt_sha256": receipt_sha}
        r_path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write_json(r_path, receipt)

        handoff_seq = term_seq + 1
        if term_seq == 0:
            handoff_entry = _append_journal_entry(
                claims_journal_path(config),
                {
                    "record_type": "INSTANCE_INIT",
                    "global_claim_seq": 1,
                    "prev_entry_sha256": GENESIS_HASH,
                    "new_dispatch_instance_id": new_instance_id,
                    "warehouse_id": wh_id,
                    "activated_at_utc": ts,
                    "restored_snapshot_id": snap_id,
                    "rearm_receipt_sha256": receipt_sha,
                },
            )
        else:
            handoff_entry = _append_journal_entry(
                claims_journal_path(config),
                {
                    "record_type": "INSTANCE_HANDOFF",
                    "global_claim_seq": handoff_seq,
                    "prev_entry_sha256": term_sha,
                    "prev_dispatch_instance_id": fence["active_dispatch_instance_id"],
                    "new_dispatch_instance_id": new_instance_id,
                    "restored_warehouse_id": wh_id,
                    "restored_snapshot_id": snap_id,
                    "rearm_receipt_sha256": receipt_sha,
                    "handoff_at_utc": ts,
                },
            )
        new_fence = {
            "schema_version": FENCE_STATE_SCHEMA_VERSION,
            "fence_epoch": int(fence["fence_epoch"]) + 1,
            "active_dispatch_instance_id": new_instance_id,
            "active_warehouse_id": wh_id,
            "active_rearm_receipt_sha256": receipt_sha,
            "quiesced": False,
            "quiesced_at_utc": None,
            "terminal_global_claim_seq": handoff_seq,
            "terminal_entry_sha256": str(handoff_entry["entry_sha256"]),
        }
        _atomic_write_json(dispatch_fence_state_path(config), new_fence)

        armed_state = {
            **shadow_state,
            "lifecycle_mode": "REARMED_ACTIVE",
            "post_restore_dispatch_armed": True,
            "rearm_receipt_sha256": receipt_sha,
            "rearm_reconciliation_receipt": receipt,
        }
        _atomic_write_json(_shadow_state_path(config), armed_state)
        return {**receipt, "resumed_local_arming": False}


# ---------------------------------------------------------------------------
# Calendar, redaction, and notification transports
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Campaign discovery & clean OOS progress computation
# ---------------------------------------------------------------------------


def has_active_v3_campaigns(duckdb_path: Path) -> bool:
    """Return True if DuckDB contains any FROZEN bt7h_v3 evaluation campaign."""
    if not duckdb_path.is_file():
        return False
    conn = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        tables = {
            str(r[0])
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
        if "evaluation_campaigns" not in tables:
            return False
        placeholders = ", ".join("?" for _ in V3_CAMPAIGN_IDS)
        row = conn.execute(
            f"SELECT COUNT(*) FROM evaluation_campaigns WHERE status = 'FROZEN' AND campaign_id IN ({placeholders})",
            list(V3_CAMPAIGN_IDS),
        ).fetchone()
        return row is not None and int(row[0]) > 0
    finally:
        conn.close()


def _parse_json_list(raw: Any) -> list[Any]:
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return parsed
        except json.JSONDecodeError:
            return []
    return []


def _parse_root_symbols(raw: Any, campaign_id: str) -> tuple[str, ...]:
    parsed = _parse_json_list(raw)
    if parsed:
        return tuple(str(r).strip().upper() for r in parsed if str(r).strip())
    return DEFAULT_V3_CAMPAIGN_ROOTS.get(campaign_id, ())


def _compute_progress_v3_on_conn(
    conn: duckdb.DuckDBPyConnection,
    *,
    tables: set[str],
    camp_row: tuple[Any, ...],
    camp_col_index: dict[str, int],
    observation_cutoff_utc: int | None,
) -> CleanOOSProgress:
    def _col(name: str, default: Any = None) -> Any:
        idx = camp_col_index.get(name)
        return default if idx is None else camp_row[idx]

    campaign_id = str(_col("campaign_id"))
    campaign_name = str(_col("campaign_name"))
    champion_policy_id = str(_col("champion_policy_id"))
    campaign_profile_id = str(_col("profile_id") or "").strip()
    campaign_policy_sha = str(_col("champion_policy_sha256") or "").strip()
    campaign_provider = str(_col("provider") or "topstepx").strip().lower()
    campaign_live_mode = bool(_col("live_mode") or False)
    frozen_at_utc = int(_col("frozen_at_utc") or 0)
    activated_at_utc = int(_col("activated_at_utc") or 0)
    raw_end = _col("campaign_end_utc")
    campaign_end_utc = int(raw_end) if raw_end is not None else None
    excluded_windows = tuple(_parse_json_list(_col("excluded_windows_json")))
    root_symbols = _parse_root_symbols(_col("root_symbols_json"), campaign_id)
    eff_cutoff = (
        MAX_VALID_EPOCH_SEC
        if observation_cutoff_utc is None
        else int(observation_cutoff_utc)
    )

    excluded_count = 0
    opp_ids: set[str] = set()
    globex_dates: set[date] = set()
    iso_weeks: set[str] = set()
    wins = 0
    losses = 0
    schema_degraded = False
    schema_error: str | None = None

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
        has_avail_col = "outcome_available_at_utc" in outcome_cols
        has_window_tag_col = "window_tag" in outcome_cols

        if not has_dedup_cols:
            schema_degraded = True
            schema_error = (
                "action_outcomes missing required deduplication columns "
                "(created_at_utc, run_id)"
            )
        else:
            where_parts = ["campaign_id = ?", "policy_id = ?"]
            outcome_params: list[Any] = [campaign_id, champion_policy_id]
            if has_scope_cols:
                where_parts.append("provider = ?")
                where_parts.append("live_mode = ?")
                outcome_params.extend([campaign_provider, campaign_live_mode])
            if "profile_id" in outcome_cols and campaign_profile_id:
                where_parts.append("profile_id = ?")
                outcome_params.append(campaign_profile_id)
            if "policy_spec_sha256" in outcome_cols and campaign_policy_sha:
                where_parts.append("policy_spec_sha256 = ?")
                outcome_params.append(campaign_policy_sha)
            where_parts.append("decision_time_utc <= ?")
            outcome_params.append(MAX_VALID_EPOCH_SEC)

            avail_expr = "outcome_available_at_utc" if has_avail_col else "NULL"
            wtag_expr = "window_tag" if has_window_tag_col else "NULL"
            outcome_sql = f"""
                SELECT opportunity_id, decision_time_utc, outcome_status, net_pnl_dollars,
                       {avail_expr}, {wtag_expr}
                FROM action_outcomes
                WHERE {' AND '.join(where_parts)}
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY opportunity_id
                    ORDER BY created_at_utc DESC, run_id DESC
                ) = 1
            """
            for opp_id, decision_utc_raw, outcome_status, net_pnl, avail_raw, wtag_raw in conn.execute(
                outcome_sql, outcome_params
            ).fetchall():
                try:
                    ts = int(decision_utc_raw)
                except (TypeError, ValueError, OverflowError):
                    continue
                wclass = classify_campaign_window(
                    ts,
                    frozen_at_utc=frozen_at_utc,
                    activated_at_utc=activated_at_utc,
                    observation_cutoff_utc=eff_cutoff,
                    campaign_end_utc=campaign_end_utc,
                    excluded_windows=excluded_windows,
                    existing_window_tag=str(wtag_raw) if wtag_raw is not None else None,
                )
                if wclass == "INSPECTED_OCT_DEC_2026":
                    excluded_count += 1
                    continue
                if wclass != "CLEAN_OOS_2027":
                    continue
                g_date = globex_trading_date(ts)
                if g_date is None:
                    continue
                opp_ids.add(str(opp_id))
                globex_dates.add(g_date)
                iso_weeks.add(globex_iso_week(g_date))
                if str(outcome_status) in {"FILLED", "FILLED_CLOSED"} and net_pnl is not None:
                    if has_avail_col and observation_cutoff_utc is not None:
                        if avail_raw is None:
                            continue
                        try:
                            avail_ts = int(avail_raw)
                        except (TypeError, ValueError, OverflowError):
                            continue
                        if avail_ts > eff_cutoff:
                            continue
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
    if not schema_degraded and "contract_rollover_ledger" in tables:
        roll_where = [
            "provider = ?",
            "live_mode = ?",
            "timeframe = '15m'",
            "source_kind = 'native'",
            "ledger_available_at_utc <= ?",
        ]
        roll_params: list[Any] = [campaign_provider, campaign_live_mode, eff_cutoff]
        if root_symbols:
            placeholders = ", ".join("?" for _ in root_symbols)
            roll_where.append(f"root_symbol IN ({placeholders})")
            roll_params.extend(root_symbols)

        roll_rows = conn.execute(
            f"""
            SELECT root_symbol, old_contract_id, new_contract_id, roll_status, roll_decision_utc
            FROM contract_rollover_ledger
            WHERE {' AND '.join(roll_where)}
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY provider, live_mode, root_symbol, timeframe, source_kind, roll_seq
                ORDER BY revision_seq DESC
            ) = 1
            """,
            roll_params,
        ).fetchall()
        distinct_rolls: set[tuple[str, str, str]] = set()
        for root_sym, old_cid, new_cid, r_status, r_decision_raw in roll_rows:
            if str(r_status) not in {"COMPLETED", "COMMITTED"}:
                continue
            try:
                r_ts = int(r_decision_raw)
            except (TypeError, ValueError, OverflowError):
                continue
            if (
                classify_campaign_window(
                    r_ts,
                    frozen_at_utc=frozen_at_utc,
                    activated_at_utc=activated_at_utc,
                    observation_cutoff_utc=eff_cutoff,
                    campaign_end_utc=campaign_end_utc,
                    excluded_windows=excluded_windows,
                )
                == "CLEAN_OOS_2027"
            ):
                distinct_rolls.add((str(root_sym), str(old_cid), str(new_cid)))
        rolls_completed = len(distinct_rolls)

    n_groups = len(opp_ids)
    globex_days = len(globex_dates)
    active_weeks = len(iso_weeks)
    minority_class_count = min(wins, losses)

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
        s01_ready=(
            (not schema_degraded)
            and n_groups >= 30
            and active_weeks >= 8
            and globex_days >= 10
            and wins >= 8
            and losses >= 8
        ),
        wp5b_ready=(
            (not schema_degraded)
            and n_groups >= 60
            and active_weeks >= 16
            and minority_class_count >= 15
        ),
        wp5c_ready=(
            (not schema_degraded)
            and n_groups >= 200
            and active_weeks >= 45
            and rolls_completed >= 2
        ),
        schema_degraded=schema_degraded,
        schema_error=schema_error,
    )


def compute_all_v3_campaign_progress(
    duckdb_path: Path,
    *,
    observation_cutoff_utc: int | None = None,
) -> list[CleanOOSProgress]:
    """Compute clean OOS readiness for all active FROZEN bt7h_v3 campaigns."""
    if not duckdb_path.is_file():
        return []
    conn = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        tables = {
            str(r[0])
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
        if "evaluation_campaigns" not in tables:
            return []
        camp_cols = [
            str(r[0])
            for r in conn.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'main' AND table_name = 'evaluation_campaigns'
                """
            ).fetchall()
        ]
        camp_col_set = set(camp_cols)
        select_cols = [
            "campaign_id",
            "campaign_name",
            "champion_policy_id",
            "profile_id" if "profile_id" in camp_col_set else "NULL AS profile_id",
            "champion_policy_sha256"
            if "champion_policy_sha256" in camp_col_set
            else "NULL AS champion_policy_sha256",
            "provider" if "provider" in camp_col_set else "'topstepx' AS provider",
            "live_mode" if "live_mode" in camp_col_set else "FALSE AS live_mode",
            "frozen_at_utc" if "frozen_at_utc" in camp_col_set else "0 AS frozen_at_utc",
            "activated_at_utc" if "activated_at_utc" in camp_col_set else "0 AS activated_at_utc",
            "campaign_end_utc" if "campaign_end_utc" in camp_col_set else "NULL AS campaign_end_utc",
            "excluded_windows_json"
            if "excluded_windows_json" in camp_col_set
            else "'[]' AS excluded_windows_json",
            "root_symbols_json"
            if "root_symbols_json" in camp_col_set
            else "'[]' AS root_symbols_json",
        ]
        col_names = [c.split(" AS ")[-1].strip() for c in select_cols]
        col_index = {name: i for i, name in enumerate(col_names)}
        placeholders = ", ".join("?" for _ in V3_CAMPAIGN_IDS)
        rows = conn.execute(
            f"""
            SELECT {', '.join(select_cols)}
            FROM evaluation_campaigns
            WHERE status = 'FROZEN' AND campaign_id IN ({placeholders})
            ORDER BY campaign_id ASC
            """,
            list(V3_CAMPAIGN_IDS),
        ).fetchall()
        return [
            _compute_progress_v3_on_conn(
                conn,
                tables=tables,
                camp_row=row,
                camp_col_index=col_index,
                observation_cutoff_utc=observation_cutoff_utc,
            )
            for row in rows
        ]
    finally:
        conn.close()


def compute_clean_oos_progress(
    duckdb_path: Path,
    *,
    campaign_id: str | None = None,
    observation_cutoff_utc: int | None = None,
) -> CleanOOSProgress | None:
    """Query active FROZEN campaign clean OOS metrics from DuckDB in read-only mode."""
    if not duckdb_path.is_file():
        return None
    if campaign_id is not None and campaign_id in V3_CAMPAIGN_IDS:
        all_v3 = compute_all_v3_campaign_progress(
            duckdb_path, observation_cutoff_utc=observation_cutoff_utc
        )
        return next((p for p in all_v3 if p.campaign_id == campaign_id), None)

    v3_list = compute_all_v3_campaign_progress(
        duckdb_path, observation_cutoff_utc=observation_cutoff_utc
    )
    if v3_list:
        if campaign_id is not None:
            match = next((p for p in v3_list if p.campaign_id == campaign_id), None)
            if match is not None:
                return match
        else:
            return v3_list[0]

    # Legacy single-campaign fallback for historical camp_bt7h_oos_2027q1 tests
    conn = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        table_rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
        tables = {str(r[0]) for r in table_rows}
        if "evaluation_campaigns" not in tables:
            return None

        camp_cols = {
            str(r[0])
            for r in conn.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'main' AND table_name = 'evaluation_campaigns'
                """
            ).fetchall()
        }
        profile_select = "profile_id" if "profile_id" in camp_cols else "NULL AS profile_id"
        policy_sha_select = (
            "champion_policy_sha256"
            if "champion_policy_sha256" in camp_cols
            else "NULL AS champion_policy_sha256"
        )
        camp_row = conn.execute(
            f"""
            SELECT campaign_id, campaign_name, champion_policy_id,
                   {profile_select}, {policy_sha_select}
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

        eff_cid = str(camp_row[0])
        campaign_name = str(camp_row[1])
        champion_policy_id = str(camp_row[2])
        campaign_profile_id = str(camp_row[3]).strip() if camp_row[3] is not None else ""
        campaign_policy_sha = str(camp_row[4]).strip() if camp_row[4] is not None else ""

        excluded_count = 0
        opp_ids: set[str] = set()
        globex_dates: set[date] = set()
        iso_weeks: set[str] = set()
        wins = 0
        losses = 0
        campaign_provider = "topstepx"
        campaign_live_mode = False
        schema_degraded = False
        schema_error: str | None = None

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

            if not has_dedup_cols:
                schema_degraded = True
                schema_error = (
                    "action_outcomes missing required deduplication columns "
                    "(created_at_utc, run_id)"
                )
            else:
                where_parts = ["campaign_id = ?", "policy_id = ?"]
                outcome_params: list[Any] = [eff_cid, champion_policy_id]
                if has_scope_cols:
                    where_parts.append("provider = ?")
                    where_parts.append("live_mode = ?")
                    outcome_params.extend([campaign_provider, campaign_live_mode])
                if "profile_id" in outcome_cols and campaign_profile_id:
                    where_parts.append("profile_id = ?")
                    outcome_params.append(campaign_profile_id)
                if "policy_spec_sha256" in outcome_cols and campaign_policy_sha:
                    where_parts.append("policy_spec_sha256 = ?")
                    outcome_params.append(campaign_policy_sha)
                where_parts.append("decision_time_utc <= ?")
                outcome_params.append(MAX_VALID_EPOCH_SEC)

                where_sql = " AND ".join(where_parts)
                outcome_sql = f"""
                    SELECT opportunity_id, decision_time_utc, outcome_status, net_pnl_dollars
                    FROM action_outcomes
                    WHERE {where_sql}
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY opportunity_id
                        ORDER BY created_at_utc DESC, run_id DESC
                    ) = 1
                """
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
        if not schema_degraded and "contract_rollover_ledger" in tables:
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
            (not schema_degraded)
            and n_groups >= 30
            and active_weeks >= 8
            and globex_days >= 10
            and wins >= 8
            and losses >= 8
        )
        wp5b_ready = (
            (not schema_degraded)
            and n_groups >= 60
            and active_weeks >= 16
            and minority_class_count >= 15
        )
        wp5c_ready = (
            (not schema_degraded)
            and n_groups >= 200
            and active_weeks >= 45
            and rolls_completed >= 2
        )

        return CleanOOSProgress(
            campaign_id=eff_cid,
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
            schema_degraded=schema_degraded,
            schema_error=schema_error,
        )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Ledger & formatting helpers
# ---------------------------------------------------------------------------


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


def _check_v3_five_conditions(
    *,
    campaign_id: str,
    enable_shadow_capture: bool | None,
    current_shadow_status: str | None,
    current_campaign_results: Mapping[str, Mapping[str, Any]] | None,
    active_generation_id: str | None,
    shadow_state: Mapping[str, Any],
) -> tuple[bool, str | None]:
    """Enforce strict DR-008 5-condition per-attempt alert dispatch gate."""
    if enable_shadow_capture is not True:
        return False, "SKIPPED_DISABLED"
    if current_shadow_status not in {"COMPLETED", "PARTIAL_DEGRADED"}:
        return False, "SUPPRESSED_SHADOW_STATUS"
    camp_res = (current_campaign_results or {}).get(campaign_id)
    if not isinstance(camp_res, dict) or camp_res.get("verified") is not True:
        return False, "SUPPRESSED_CAMPAIGN_UNVERIFIED"
    camp_state = (shadow_state.get("campaigns") or {}).get(campaign_id)
    if not isinstance(camp_state, dict):
        return False, "SUPPRESSED_NO_ACK_STATE"
    if (
        not active_generation_id
        or camp_state.get("acknowledged_generation_id") != active_generation_id
    ):
        return False, "SUPPRESSED_ACK_GENERATION_MISMATCH"
    expected_commit_id = camp_res.get("commit_id")
    if expected_commit_id is None or camp_state.get("acknowledged_commit_id") != expected_commit_id:
        return False, "SUPPRESSED_ACK_COMMIT_MISMATCH"
    if shadow_state.get("post_restore_dispatch_armed") is not True:
        return False, "SUPPRESSED_DISARMED"
    return True, None


def _dispatch_v3_fenced_campaigns(
    config: ArchiveConfig,
    *,
    v3_progress_list: Sequence[CleanOOSProgress],
    t0: float,
    deadline: float,
    env: Mapping[str, str] | None,
    telegram_sender: TelegramSender | None,
    toast_sender: ToastSender | None,
    ts: int,
    lock_timeout_sec: float,
    cancel_event: threading.Event | None,
    enable_shadow_capture: bool | None,
    current_shadow_status: str | None,
    current_campaign_results: Mapping[str, Mapping[str, Any]] | None,
    active_generation_id: str | None,
    expected_dispatch_instance_id: str | None,
    expected_fence_epoch: int | None,
    expected_warehouse_id: str | None,
    on_lock_acquired: Callable[[], None] | None,
) -> MilestoneAlertRunResult:
    ledger_path = config.ops_dir / LEDGER_FILENAME
    if enable_shadow_capture is False:
        return MilestoneAlertRunResult(
            status="SKIPPED_DISABLED",
            campaign_id=v3_progress_list[0].campaign_id if v3_progress_list else None,
            progress=v3_progress_list[0] if v3_progress_list else None,
            ready_milestones=(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
            per_campaign_results={
                p.campaign_id: {"status": "SKIPPED_DISABLED", "triggered": []}
                for p in v3_progress_list
            },
        )

    # Capture worker fence snapshot at start (before acquiring dispatch_fence.lock)
    try:
        initial_fence = _load_fence_state_raw(config)
    except FenceReconciliationError as exc:
        return MilestoneAlertRunResult(
            status="FENCE_RECONCILIATION_ERROR",
            campaign_id=v3_progress_list[0].campaign_id if v3_progress_list else None,
            progress=v3_progress_list[0] if v3_progress_list else None,
            ready_milestones=(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(_redact_text(str(exc)),),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
        )

    my_instance_id = (
        expected_dispatch_instance_id
        if expected_dispatch_instance_id is not None
        else initial_fence.get("active_dispatch_instance_id")
    )
    my_fence_epoch = (
        int(expected_fence_epoch)
        if expected_fence_epoch is not None
        else int(initial_fence.get("fence_epoch", 0))
    )
    my_warehouse_id = (
        expected_warehouse_id
        if expected_warehouse_id is not None
        else initial_fence.get("active_warehouse_id")
    )

    try:
        shadow_state_start = _load_shadow_state_raw(config)
    except Exception as exc:
        return MilestoneAlertRunResult(
            status="SUPPRESSED_DISARMED",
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

    eligible: list[CleanOOSProgress] = []
    per_campaign_results: dict[str, dict[str, Any]] = {}
    for prog in v3_progress_list:
        if prog.schema_degraded:
            per_campaign_results[prog.campaign_id] = {
                "status": "SCHEMA_DEGRADED",
                "error": prog.schema_error,
                "triggered": [],
            }
            continue
        ok, reason = _check_v3_five_conditions(
            campaign_id=prog.campaign_id,
            enable_shadow_capture=enable_shadow_capture,
            current_shadow_status=current_shadow_status,
            current_campaign_results=current_campaign_results,
            active_generation_id=active_generation_id,
            shadow_state=shadow_state_start,
        )
        if not ok:
            per_campaign_results[prog.campaign_id] = {
                "status": reason or "SUPPRESSED",
                "triggered": [],
            }
            continue
        eligible.append(prog)

    if not eligible:
        statuses = {v["status"] for v in per_campaign_results.values()}
        agg_status = next(iter(statuses)) if len(statuses) == 1 else "SUPPRESSED"
        return MilestoneAlertRunResult(
            status=agg_status,
            campaign_id=v3_progress_list[0].campaign_id if v3_progress_list else None,
            progress=v3_progress_list[0] if v3_progress_list else None,
            ready_milestones=(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
            per_campaign_results=per_campaign_results,
        )

    bot_token, chat_id, api_base_url = _load_telegram_credentials(config.repo_root, env=env)
    eff_toast_sender = toast_sender or _default_toast_sender
    has_telegram = bool(bot_token and chat_id)
    has_toast = toast_sender is not None or _is_windows_toast_supported()

    try:
        lock_ctx = WarehouseWriterLock(dispatch_fence_lock_path(config), timeout_sec=lock_timeout_sec)
        lock_ctx.acquire()
    except WarehouseLockBusyError as exc:
        return MilestoneAlertRunResult(
            status="LOCK_BUSY",
            campaign_id=eligible[0].campaign_id,
            progress=eligible[0],
            ready_milestones=eligible[0].ready_milestones(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(_redact_text(str(exc)),),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
            per_campaign_results=per_campaign_results,
        )

    all_dispatches: list[dict[str, Any]] = []
    all_errors: list[str] = []
    all_triggered: list[str] = []
    all_ready: list[str] = []
    all_already_sent: list[str] = []
    timed_out = False
    eff_budget = max(0.05, deadline - t0)

    try:
        if on_lock_acquired is not None:
            on_lock_acquired()

        # Hold dispatch_fence.lock continuously through reconcile -> re-verify -> claim -> BOTH senders
        try:
            fence = reconcile_fence_with_journal(config, _lock_held=True)
        except FenceReconciliationError as exc:
            return MilestoneAlertRunResult(
                status="FENCE_RECONCILIATION_ERROR",
                campaign_id=eligible[0].campaign_id,
                progress=eligible[0],
                ready_milestones=(),
                already_sent_milestones=(),
                triggered_milestones=(),
                dispatches=(),
                errors=(_redact_text(str(exc)),),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
                per_campaign_results=per_campaign_results,
            )

        try:
            shadow_state_now = _load_shadow_state_raw(config)
        except Exception as exc:
            return MilestoneAlertRunResult(
                status="STALE_FENCE_ABORT",
                campaign_id=eligible[0].campaign_id,
                progress=eligible[0],
                ready_milestones=(),
                already_sent_milestones=(),
                triggered_milestones=(),
                dispatches=(),
                errors=(_redact_text(f"STALE_FENCE_ABORT: {exc}"),),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
                per_campaign_results=per_campaign_results,
            )

        if (
            fence["quiesced"] is True
            or my_instance_id is None
            or fence["active_dispatch_instance_id"] != my_instance_id
            or int(fence["fence_epoch"]) != my_fence_epoch
            or my_warehouse_id is None
            or fence["active_warehouse_id"] != my_warehouse_id
            or enable_shadow_capture is not True
            or shadow_state_now.get("post_restore_dispatch_armed") is not True
            or shadow_state_now.get("rearm_receipt_sha256")
            != fence.get("active_rearm_receipt_sha256")
        ):
            return MilestoneAlertRunResult(
                status="STALE_FENCE_ABORT",
                campaign_id=eligible[0].campaign_id,
                progress=eligible[0],
                ready_milestones=(),
                already_sent_milestones=(),
                triggered_milestones=(),
                dispatches=(),
                errors=("STALE_FENCE_ABORT: fence instance, epoch, warehouse, or arming state changed",),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
                per_campaign_results=per_campaign_results,
            )

        try:
            ledger = _load_ledger(ledger_path)
        except Exception as exc:
            return MilestoneAlertRunResult(
                status="LEDGER_ERROR",
                campaign_id=eligible[0].campaign_id,
                progress=eligible[0],
                ready_milestones=(),
                already_sent_milestones=(),
                triggered_milestones=(),
                dispatches=(),
                errors=(_redact_text(str(exc)),),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
                per_campaign_results=per_campaign_results,
            )

        running_campaigns = {k: dict(v) if isinstance(v, dict) else {} for k, v in ledger["campaigns"].items()}

        for prog in eligible:
            ready = prog.ready_milestones()
            all_ready.extend(ready)
            camp_entries = dict(running_campaigns.get(prog.campaign_id) or {})
            already_sent = tuple(m for m in MILESTONE_ORDER if _is_milestone_delivered(camp_entries.get(m)))
            all_already_sent.extend(already_sent)
            pending = tuple(m for m in ready if not _is_milestone_delivered(camp_entries.get(m)))

            if not pending:
                per_campaign_results[prog.campaign_id] = {
                    "status": "NO_NEW_MILESTONES",
                    "ready": list(ready),
                    "already_sent": list(already_sent),
                    "triggered": [],
                }
                continue

            camp_triggered: list[str] = []
            camp_errors: list[str] = []

            for milestone in pending:
                remaining_before = deadline - time.monotonic()
                if cancel_event is not None and (cancel_event.is_set() or remaining_before <= 0.0):
                    timed_out = True
                    break
                telegram_can_run = has_telegram and remaining_before > MIN_TELEGRAM_BUDGET_SEC
                if not has_toast and not telegram_can_run:
                    if has_telegram and remaining_before <= MIN_TELEGRAM_BUDGET_SEC:
                        timed_out = True
                    else:
                        msg = "No milestone alert dispatch channels configured or available"
                        camp_errors.append(msg)
                        all_errors.append(msg)
                    break

                # Step 2: Durable pre-send claim (local ledger fsync -> journal append+fsync -> fence fsync)
                next_seq = int(fence["terminal_global_claim_seq"]) + 1
                claim_record = {
                    "milestone": milestone,
                    "campaign_id": prog.campaign_id,
                    "sent_at_utc": ts,
                    "claimed_for_dispatch": True,
                    "delivered": False,
                    "global_claim_seq": next_seq,
                    "dispatch_instance_id": my_instance_id,
                    "metrics": prog.to_metrics_dict(),
                    "channels": {
                        "telegram": {"status": "CLAIMED_PENDING"},
                        "windows_toast": {"status": "CLAIMED_PENDING"},
                    },
                }
                candidate_camp = {**camp_entries, milestone: claim_record}
                claimed_ledger = {
                    "schema_version": LEDGER_SCHEMA_VERSION,
                    "campaigns": {**running_campaigns, prog.campaign_id: candidate_camp},
                }
                try:
                    ledger_path.parent.mkdir(parents=True, exist_ok=True)
                    _atomic_write_json(ledger_path, claimed_ledger)
                    claim_entry = _append_journal_entry(
                        claims_journal_path(config),
                        {
                            "record_type": "CLAIM",
                            "global_claim_seq": next_seq,
                            "prev_entry_sha256": str(fence["terminal_entry_sha256"]),
                            "dispatch_instance_id": my_instance_id,
                            "campaign_id": prog.campaign_id,
                            "milestone_id": milestone,
                            "claimed_at_utc": ts,
                        },
                    )
                    fence = {
                        **fence,
                        "terminal_global_claim_seq": next_seq,
                        "terminal_entry_sha256": str(claim_entry["entry_sha256"]),
                    }
                    _atomic_write_json(dispatch_fence_state_path(config), fence)
                except Exception as exc:
                    err_msg = _redact_text(f"CLAIM_DURABILITY_ERROR: {exc}", bot_token, chat_id)
                    all_errors.append(err_msg)
                    per_campaign_results[prog.campaign_id] = {
                        "status": "CLAIM_DURABILITY_ERROR",
                        "triggered": camp_triggered,
                        "errors": [err_msg],
                    }
                    return MilestoneAlertRunResult(
                        status="CLAIM_DURABILITY_ERROR",
                        campaign_id=prog.campaign_id,
                        progress=prog,
                        ready_milestones=tuple(all_ready),
                        already_sent_milestones=tuple(all_already_sent),
                        triggered_milestones=tuple(all_triggered),
                        dispatches=tuple(all_dispatches),
                        errors=tuple(all_errors),
                        ledger_path=ledger_path,
                        duration_sec=round(time.monotonic() - t0, 6),
                        per_campaign_results=per_campaign_results,
                    )

                camp_entries = candidate_camp
                running_campaigns[prog.campaign_id] = camp_entries

                if cancel_event is not None and cancel_event.is_set():
                    timed_out = True
                    break

                # Step 3: Invoke BOTH senders while continuously holding dispatch_fence.lock
                title, body = _format_milestone_message(milestone, prog)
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
                    timed_out = True
                    break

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
                    err = _redact_text(
                        f"{milestone} telegram {tg_res.status.lower()}: {tg_res.detail or 'unknown error'}",
                        bot_token,
                        chat_id,
                    )
                    camp_errors.append(err)
                    all_errors.append(err)
                if toast_res.status == "FAILED":
                    err = _redact_text(
                        f"{milestone} windows_toast failed: {toast_res.detail or 'unknown error'}",
                        bot_token,
                        chat_id,
                    )
                    camp_errors.append(err)
                    all_errors.append(err)

                sent_any = tg_res.status == "SENT" or toast_res.status in {"SENT", "DISPATCHED_ASYNC"}
                all_dispatches.append(
                    {
                        "campaign_id": prog.campaign_id,
                        "milestone": milestone,
                        "sent_any": sent_any,
                        "global_claim_seq": next_seq,
                        "channels": channels_payload,
                    }
                )
                if sent_any:
                    camp_triggered.append(milestone)
                    all_triggered.append(milestone)

                updated_record = {
                    **claim_record,
                    "claimed_for_dispatch": True,
                    "delivered": bool(sent_any),
                    "channels": channels_payload,
                }
                camp_entries = {**camp_entries, milestone: updated_record}
                running_campaigns[prog.campaign_id] = camp_entries

                try:
                    final_ledger = {
                        "schema_version": LEDGER_SCHEMA_VERSION,
                        "campaigns": running_campaigns,
                    }
                    _atomic_write_json(ledger_path, final_ledger)
                except Exception as exc:
                    err = _redact_text(
                        f"Post-dispatch ledger update failed: {exc}", bot_token, chat_id
                    )
                    camp_errors.append(err)
                    all_errors.append(err)

            if camp_triggered and not camp_errors:
                c_stat = "ALERTED"
            elif camp_triggered and camp_errors:
                c_stat = "PARTIAL_ALERT"
            elif camp_errors:
                c_stat = "DISPATCH_ERROR"
            else:
                c_stat = "NO_NEW_MILESTONES"
            per_campaign_results[prog.campaign_id] = {
                "status": c_stat,
                "ready": list(ready),
                "already_sent": list(already_sent),
                "triggered": camp_triggered,
                "errors": camp_errors,
            }
            if timed_out:
                break

        if timed_out:
            timeout_err = f"Milestone alert stage exceeded {eff_budget:.2f}s wall-clock budget"
            return MilestoneAlertRunResult(
                status="TIMEOUT_BUDGET_EXCEEDED",
                campaign_id=eligible[0].campaign_id,
                progress=eligible[0],
                ready_milestones=tuple(all_ready),
                already_sent_milestones=tuple(all_already_sent),
                triggered_milestones=tuple(all_triggered),
                dispatches=tuple(all_dispatches),
                errors=tuple(all_errors) if all_errors else (timeout_err,),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
                per_campaign_results=per_campaign_results,
            )

        if all_triggered and not all_errors:
            final_status = "ALERTED"
        elif all_triggered and all_errors:
            final_status = "PARTIAL_ALERT"
        elif all_errors:
            final_status = "DISPATCH_ERROR"
        else:
            final_status = "NO_NEW_MILESTONES"

        return MilestoneAlertRunResult(
            status=final_status,
            campaign_id=eligible[0].campaign_id,
            progress=eligible[0],
            ready_milestones=tuple(all_ready),
            already_sent_milestones=tuple(all_already_sent),
            triggered_milestones=tuple(all_triggered),
            dispatches=tuple(all_dispatches),
            errors=tuple(all_errors),
            ledger_path=ledger_path,
            duration_sec=round(time.monotonic() - t0, 6),
            per_campaign_results=per_campaign_results,
        )
    finally:
        lock_ctx.release()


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
    enable_shadow_capture: bool | None = None,
    current_shadow_status: str | None = None,
    current_campaign_results: Mapping[str, Mapping[str, Any]] | None = None,
    active_generation_id: str | None = None,
    capture_horizon_utc: int | None = None,
    expected_dispatch_instance_id: str | None = None,
    expected_fence_epoch: int | None = None,
    expected_warehouse_id: str | None = None,
    on_lock_acquired: Callable[[], None] | None = None,
) -> MilestoneAlertRunResult:
    ledger_path = config.ops_dir / LEDGER_FILENAME
    lock_path = config.ops_dir / ALERT_LOCK_FILENAME
    eff_budget = max(0.05, deadline - t0)

    if cancel_event is not None and cancel_event.is_set():
        return _timeout_result(ledger_path=ledger_path, t0=t0, eff_budget=eff_budget)

    # Single DuckDB lookup first (preserves legacy budget & compute_clean_oos_progress monkeypatch)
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

    if progress is not None and progress.campaign_id in V3_CAMPAIGN_IDS:
        try:
            v3_progress_list = compute_all_v3_campaign_progress(
                config.duckdb_path, observation_cutoff_utc=capture_horizon_utc
            )
        except Exception as exc:
            return MilestoneAlertRunResult(
                status="READ_ERROR",
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=(),
                already_sent_milestones=(),
                triggered_milestones=(),
                dispatches=(),
                errors=(_redact_text(str(exc)),),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
            )
        return _dispatch_v3_fenced_campaigns(
            config,
            v3_progress_list=v3_progress_list,
            t0=t0,
            deadline=deadline,
            env=env,
            telegram_sender=telegram_sender,
            toast_sender=toast_sender,
            ts=ts,
            lock_timeout_sec=lock_timeout_sec,
            cancel_event=cancel_event,
            enable_shadow_capture=enable_shadow_capture,
            current_shadow_status=current_shadow_status,
            current_campaign_results=current_campaign_results,
            active_generation_id=active_generation_id,
            expected_dispatch_instance_id=expected_dispatch_instance_id,
            expected_fence_epoch=expected_fence_epoch,
            expected_warehouse_id=expected_warehouse_id,
            on_lock_acquired=on_lock_acquired,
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

    if progress.schema_degraded:
        return MilestoneAlertRunResult(
            status="SCHEMA_DEGRADED",
            campaign_id=progress.campaign_id,
            progress=progress,
            ready_milestones=(),
            already_sent_milestones=(),
            triggered_milestones=(),
            dispatches=(),
            errors=(_redact_text(progress.schema_error or "Warehouse schema degraded"),),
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

        dispatches: list[dict[str, Any]] = []
        errors: list[str] = []
        triggered: list[str] = []
        running_camp_entries: dict[str, Any] = dict(camp_entries)
        timed_out = False

        for milestone in pending:
            remaining_before = deadline - time.monotonic()
            if cancel_event is not None and (cancel_event.is_set() or remaining_before <= 0.0):
                timed_out = True
                break
            telegram_can_run = has_telegram and remaining_before > MIN_TELEGRAM_BUDGET_SEC
            if not has_toast and not telegram_can_run:
                if has_telegram and remaining_before <= MIN_TELEGRAM_BUDGET_SEC:
                    timed_out = True
                else:
                    errors.append("No milestone alert dispatch channels configured or available")
                break

            # Claim strictly this single milestone before dispatching it (WP4-REL-01).
            claim_record = {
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
            running_camp_entries = {**running_camp_entries, milestone: claim_record}
            claimed_ledger = {
                "schema_version": LEDGER_SCHEMA_VERSION,
                "campaigns": {
                    **ledger["campaigns"],
                    progress.campaign_id: running_camp_entries,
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
                    triggered_milestones=tuple(triggered),
                    dispatches=tuple(dispatches),
                    errors=(
                        *errors,
                        _redact_text(f"Atomic ledger claim failed: {exc}", bot_token, chat_id),
                    ),
                    ledger_path=ledger_path,
                    duration_sec=round(time.monotonic() - t0, 6),
                )

            if cancel_event is not None and cancel_event.is_set():
                timed_out = True
                break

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
                timed_out = True
                break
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
            updated_record = {
                **claim_record,
                "claimed_for_dispatch": True,
                "delivered": bool(sent_any),
                "channels": channels_payload,
            }
            running_camp_entries = {**running_camp_entries, milestone: updated_record}

            if cancel_event is not None and cancel_event.is_set():
                timed_out = True
                break

            # Best-effort per-milestone channel outcome & delivered-flag update
            try:
                final_ledger = {
                    "schema_version": LEDGER_SCHEMA_VERSION,
                    "campaigns": {
                        **ledger["campaigns"],
                        progress.campaign_id: running_camp_entries,
                    },
                }
                _atomic_write_json(ledger_path, final_ledger)
            except Exception as exc:
                errors.append(
                    _redact_text(f"Post-dispatch ledger update failed: {exc}", bot_token, chat_id)
                )

        if timed_out:
            timeout_err = f"Milestone alert stage exceeded {eff_budget:.2f}s wall-clock budget"
            return MilestoneAlertRunResult(
                status="TIMEOUT_BUDGET_EXCEEDED",
                campaign_id=progress.campaign_id,
                progress=progress,
                ready_milestones=ready,
                already_sent_milestones=already_sent,
                triggered_milestones=tuple(triggered),
                dispatches=tuple(dispatches),
                errors=tuple(errors) if errors else (timeout_err,),
                ledger_path=ledger_path,
                duration_sec=round(time.monotonic() - t0, 6),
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
    enable_shadow_capture: bool | None = None,
    current_shadow_status: str | None = None,
    current_campaign_results: Mapping[str, Mapping[str, Any]] | None = None,
    active_generation_id: str | None = None,
    capture_horizon_utc: int | None = None,
    expected_dispatch_instance_id: str | None = None,
    expected_fence_epoch: int | None = None,
    expected_warehouse_id: str | None = None,
    on_lock_acquired: Callable[[], None] | None = None,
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
                enable_shadow_capture=enable_shadow_capture,
                current_shadow_status=current_shadow_status,
                current_campaign_results=current_campaign_results,
                active_generation_id=active_generation_id,
                capture_horizon_utc=capture_horizon_utc,
                expected_dispatch_instance_id=expected_dispatch_instance_id,
                expected_fence_epoch=expected_fence_epoch,
                expected_warehouse_id=expected_warehouse_id,
                on_lock_acquired=on_lock_acquired,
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m research.ops.milestone_alerts",
        description="External dispatch fence, journal reconciliation, and post-restore re-arm CLI.",
    )
    parser.add_argument("--warehouse-dir", default=None)
    parser.add_argument("--external-alert-dir", default=None)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("reconcile-fence")
    init_p = sub.add_parser("init-first-activation")
    init_p.add_argument("--warehouse-id", required=True)
    init_p.add_argument("--activated-at-utc", type=int, default=None)

    sub.add_parser("quiesce")

    rearm_p = sub.add_parser("rearm-post-restore")
    rearm_p.add_argument("--restored-snapshot-id", required=True)
    rearm_p.add_argument("--restored-warehouse-id", required=True)
    rearm_p.add_argument("--suppress-milestones", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    cfg = load_archive_config(
        warehouse_dir=args.warehouse_dir,
        external_alert_dir=args.external_alert_dir,
    )
    if args.command == "reconcile-fence":
        out = reconcile_fence_with_journal(cfg)
    elif args.command == "init-first-activation":
        out = initialize_first_activation_dispatch(
            cfg,
            warehouse_id=args.warehouse_id,
            activated_at_utc=args.activated_at_utc,
        )
    elif args.command == "quiesce":
        out = quiesce_dispatch_for_rollback(cfg)
    elif args.command == "rearm-post-restore":
        suppress = (
            [m.strip() for m in args.suppress_milestones.split(",") if m.strip()]
            if args.suppress_milestones is not None
            else None
        )
        out = rearm_post_restore_dispatch(
            cfg,
            restored_snapshot_id=args.restored_snapshot_id,
            restored_warehouse_id=args.restored_warehouse_id,
            suppress_milestones=suppress,
        )
    else:
        parser.error(f"Unknown command: {args.command}")
        return 2
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
