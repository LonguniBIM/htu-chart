"""Provision, verify, and manage non-secret Paid Prepay deployment bindings and G4.5 grants.

Writes `%LOCALAPPDATA%/topstep-harness/paid-deployment-binding.json` containing ONLY
the salted SHA-256 fingerprint of `os.environ["GEMINI_API_KEY"]` (never the raw key).

All mutations acquire `paid-deployment-binding.lock` (cooperative file lock serialized
with `semantic_gate_g4.py --_internal-g4-worker`) and use atomic `fsync` + `os.replace`.

Under the bounded `trusted_local_operator_v1` single-operator workstation threat model,
enabling any G4.5 grant requires an interactive TTY (`sys.stdin.isatty()`) and an explicit
typed confirmation token (`AUTHORIZE-G4-SYNTHETIC` or `AUTHORIZE-G4-REAL`) as an
operational workflow guard against accidental non-interactive agent invocation.
`--non-interactive-test-only` is strictly rejected against `%LOCALAPPDATA%`.

Usage:
  Provision base binding (reads GEMINI_API_KEY from current process environment):
    python harness/scripts/provision_paid_binding.py --gcp-project-number 123456789012 --owner "Long Dang"

  Verify existing binding matches current GEMINI_API_KEY:
    python harness/scripts/provision_paid_binding.py --verify-only

  Enable/Revoke G4.5 synthetic or real structured-only grants (interactive TTY required to enable):
    python harness/scripts/provision_paid_binding.py --enable-g4-synthetic --policy-path harness/semantic-gate-g4-policy.json
    python harness/scripts/provision_paid_binding.py --revoke-g4-synthetic
    python harness/scripts/provision_paid_binding.py --enable-g4-triage --policy-path harness/semantic-gate-g4-policy.json
    python harness/scripts/provision_paid_binding.py --revoke-g4-triage
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

try:
    from harness.scripts import semantic_gate as sg
except ImportError:
    import semantic_gate as sg

DEFAULT_BINDING_ID = "topstep-paid-prepay-v1"
BILLING_TIER = "paid_prepay_no_training"
BINDING_FILENAME = "paid-deployment-binding.json"
BINDING_LOCK_FILENAME = "paid-deployment-binding.lock"
OWNER_APPROVAL_MODE = "interactive_tty_local"

FROZEN_G4_RUBRIC_V1_SHA256 = "bae907be5b5fc5f2ee28d737994a7d04fc8e3afa24e93d4fe8c4d8da5a769793"
APPROVED_G4_RECIPIENT = "generativelanguage.googleapis.com/v1beta"
APPROVED_G4_PROJECTION_VERSION = "1.0.0-structured-only"
APPROVED_G4_DATA_CLASSES: list[str] = ["g4_finding_structured_metadata_v1"]

CONFIRM_SYNTHETIC_TOKEN = "AUTHORIZE-G4-SYNTHETIC"
CONFIRM_REAL_TOKEN = "AUTHORIZE-G4-REAL"

SYNTHETIC_LIMIT_KEYS: tuple[str, ...] = (
    "max_calls_per_utc_day",
    "max_input_bytes_per_utc_day",
    "max_estimated_spend_usd_per_utc_day",
)
TRIAGE_LIMIT_KEYS: tuple[str, ...] = (
    "max_calls_per_attempt",
    "max_calls_per_root_task",
    "max_calls_per_utc_day",
    "max_input_bytes_per_utc_day",
    "max_estimated_spend_usd_per_utc_day",
)
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def default_localappdata_state_dir() -> Path:
    """Return the default user-ACL `%LOCALAPPDATA%/topstep-harness` directory."""
    local_app_data = os.environ.get("LOCALAPPDATA", "").strip()
    if local_app_data:
        return Path(local_app_data) / "topstep-harness"
    return Path.home() / ".local" / "share" / "topstep-harness"


def _is_default_localappdata_dir(target_dir: Path) -> bool:
    try:
        return target_dir.resolve() == default_localappdata_state_dir().resolve()
    except OSError:
        return True


def _read_existing_binding_unlocked(binding_path: Path) -> dict[str, Any]:
    if not binding_path.is_file():
        return {}
    try:
        raw = json.loads(binding_path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def _write_binding_atomic_unlocked(binding_path: Path, record: dict[str, Any]) -> None:
    binding_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = binding_path.parent / f".{binding_path.name}.tmp.{uuid.uuid4().hex}"
    encoded = json.dumps(record, indent=2, sort_keys=True, ensure_ascii=False).encode("utf-8")
    with tmp_path.open("wb") as fh:
        fh.write(encoded)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, binding_path)


def _is_real_interactive_tty() -> bool:
    """Return True iff stdin is an interactive console TTY (rejects Windows NUL/DEVNULL)."""
    if not sys.stdin.isatty():
        return False
    if os.name == "nt":
        try:
            import ctypes
            import msvcrt

            handle = msvcrt.get_osfhandle(sys.stdin.fileno())
            mode = ctypes.c_uint32()
            return bool(ctypes.windll.kernel32.GetConsoleMode(handle, ctypes.byref(mode)))
        except (OSError, ValueError, AttributeError):
            return False
    return True


def _enforce_owner_tty_guard(
    *,
    target_dir: Path,
    expected_token: str,
    non_interactive_test_only: bool,
    input_fn: Callable[[str], str] | None = None,
    isatty_fn: Callable[[], bool] | None = None,
) -> None:
    """Operational workflow guard preventing accidental non-interactive G4 grant enablement."""
    if non_interactive_test_only:
        if _is_default_localappdata_dir(target_dir):
            raise PermissionError(
                "--non-interactive-test-only is strictly forbidden against default %LOCALAPPDATA% state dir."
            )
        return

    check_tty = isatty_fn or _is_real_interactive_tty
    if not check_tty():
        raise PermissionError(
            f"Interactive TTY required to authorize G4 grant (expected token '{expected_token}')."
        )
    reader = input_fn or input
    try:
        entered = reader(f"Type '{expected_token}' to confirm local Owner authorization: ").strip()
    except EOFError as exc:
        raise PermissionError(
            f"Interactive TTY required to authorize G4 grant (expected token '{expected_token}')."
        ) from exc
    if entered != expected_token:
        raise PermissionError(
            f"Confirmation token mismatch; expected '{expected_token}'."
        )


def _extract_limits_from_policy(
    policy_data: dict[str, Any],
    limit_keys: tuple[str, ...],
    overrides: dict[str, Any] | None = None,
) -> dict[str, int | float]:
    limits: dict[str, int | float] = {}
    src = overrides if overrides is not None else policy_data
    for key in limit_keys:
        val = src.get(key, policy_data.get(key))
        if not sg._is_finite_number(val) or float(val) <= 0.0:
            raise ValueError(f"Invalid positive limit '{key}': {val!r}")
        if key == "max_estimated_spend_usd_per_utc_day":
            limits[key] = float(val)
        else:
            if type(val) is not int:
                raise ValueError(f"Limit '{key}' must be an integer, got {val!r}")
            limits[key] = int(val)
    return limits


def _load_policy_bytes_and_dict(policy_path: Path) -> tuple[dict[str, Any], str]:
    if not policy_path.is_file():
        raise ValueError(f"Policy file not found: {policy_path}")
    raw_bytes = policy_path.read_bytes()
    policy_sha256 = sg.sha256_bytes(raw_bytes)
    data = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Policy file must be a JSON object.")
    return data, policy_sha256


def provision_binding(
    *,
    api_key: str,
    gcp_project_number: str,
    owner_authorized_by: str,
    binding_id: str = DEFAULT_BINDING_ID,
    state_dir: Path | None = None,
) -> Path:
    """Write non-secret paid-deployment-binding.json using lock + atomic replace.

    Preserves existing G4 grant blocks; automatically revokes existing G4 grants if
    `gcp_project_number` or `binding_id` changes (fail-closed on account change).
    """
    key_clean = api_key.strip()
    if not key_clean:
        raise ValueError("GEMINI_API_KEY is empty in current process environment.")
    proj_clean = gcp_project_number.strip()
    if not proj_clean.isdigit():
        raise ValueError("gcp_project_number must be numeric digits only.")
    owner_clean = owner_authorized_by.strip()
    if not owner_clean:
        raise ValueError("owner_authorized_by must be a non-empty string.")
    binding_id_clean = binding_id.strip()
    if not binding_id_clean:
        raise ValueError("binding_id must be a non-empty string.")

    target_dir = sg.resolve_state_dir(state_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    binding_path = target_dir / BINDING_FILENAME
    lock_path = target_dir / BINDING_LOCK_FILENAME

    with sg._file_lock(lock_path):
        existing = _read_existing_binding_unlocked(binding_path)
        now_iso = sg.utc_now_iso()
        account_changed = bool(
            existing
            and (
                str(existing.get("gcp_project_number", "")).strip() != proj_clean
                or str(existing.get("binding_id", "")).strip() != binding_id_clean
            )
        )

        record: dict[str, Any] = dict(existing)
        record.update(
            {
                "schema_version": "1.0.0",
                "binding_id": binding_id_clean,
                "gcp_project_number": proj_clean,
                "billing_tier": BILLING_TIER,
                "key_fingerprint_sha256": sg.salted_key_fingerprint(key_clean),
                "owner_authorized_by": owner_clean,
                "paid_verified_at_utc": now_iso,
            }
        )
        if account_changed:
            for grant_key in ("g4_synthetic_grant", "g4_triage_grant"):
                grant_block = record.get(grant_key)
                if isinstance(grant_block, dict):
                    updated_grant = dict(grant_block)
                    updated_grant["revoked"] = True
                    updated_grant["revoked_at_utc"] = now_iso
                    record[grant_key] = updated_grant

        _write_binding_atomic_unlocked(binding_path, record)
    return binding_path


def enable_g4_synthetic_grant(
    *,
    policy_path: Path,
    owner_authorized_by: str,
    manifest_sha256: str | None = None,
    manifest_path: Path | None = None,
    limits_override: dict[str, Any] | None = None,
    state_dir: Path | None = None,
    non_interactive_test_only: bool = False,
    input_fn: Callable[[str], str] | None = None,
    isatty_fn: Callable[[], bool] | None = None,
) -> Path:
    """Atomically enable `g4_synthetic_grant` under `paid-deployment-binding.lock`."""
    owner_clean = owner_authorized_by.strip()
    if not owner_clean:
        raise ValueError("owner_authorized_by must be a non-empty string.")

    target_dir = sg.resolve_state_dir(state_dir)
    _enforce_owner_tty_guard(
        target_dir=target_dir,
        expected_token=CONFIRM_SYNTHETIC_TOKEN,
        non_interactive_test_only=non_interactive_test_only,
        input_fn=input_fn,
        isatty_fn=isatty_fn,
    )

    policy_data, policy_sha256 = _load_policy_bytes_and_dict(policy_path)
    model_name = str(policy_data.get("model", "")).strip()
    if not model_name:
        raise ValueError("Policy missing non-empty 'model'.")

    resolved_manifest_sha = (manifest_sha256 or "").strip().lower()
    if manifest_path is not None:
        if not manifest_path.is_file():
            raise ValueError(f"Manifest file not found: {manifest_path}")
        computed = sg.sha256_bytes(manifest_path.read_bytes().replace(b"\r\n", b"\n"))
        if resolved_manifest_sha and resolved_manifest_sha != computed:
            raise ValueError("Provided --manifest-sha256 does not match --manifest-path.")
        resolved_manifest_sha = computed
    if not resolved_manifest_sha:
        resolved_manifest_sha = str(policy_data.get("synthetic_manifest_sha256", "")).strip().lower()
    if not HEX64_RE.match(resolved_manifest_sha):
        raise ValueError("Valid 64-hex synthetic manifest SHA-256 is required.")

    limits = _extract_limits_from_policy(policy_data, SYNTHETIC_LIMIT_KEYS, limits_override)
    binding_path = target_dir / BINDING_FILENAME
    lock_path = target_dir / BINDING_LOCK_FILENAME

    with sg._file_lock(lock_path):
        existing = _read_existing_binding_unlocked(binding_path)
        if not existing or not str(existing.get("binding_id", "")).strip():
            raise ValueError(
                f"Base binding not provisioned at {binding_path}; provision base binding first."
            )
        record = dict(existing)
        record["g4_synthetic_grant"] = {
            "schema_version": "1.0.0",
            "owner_approval_mode": OWNER_APPROVAL_MODE,
            "approved_by": owner_clean,
            "approved_at_utc": sg.utc_now_iso(),
            "revoked": False,
            "revoked_at_utc": None,
            "approved_manifest_sha256": resolved_manifest_sha,
            "approved_policy_sha256": policy_sha256,
            "approved_rubric_sha256": FROZEN_G4_RUBRIC_V1_SHA256,
            "approved_provider_model": model_name,
            "approved_recipient": APPROVED_G4_RECIPIENT,
            "approved_limits": limits,
        }
        _write_binding_atomic_unlocked(binding_path, record)
    return binding_path


def revoke_g4_synthetic_grant(*, state_dir: Path | None = None) -> Path:
    """Atomically revoke `g4_synthetic_grant` under `paid-deployment-binding.lock`."""
    target_dir = sg.resolve_state_dir(state_dir)
    binding_path = target_dir / BINDING_FILENAME
    lock_path = target_dir / BINDING_LOCK_FILENAME

    with sg._file_lock(lock_path):
        existing = _read_existing_binding_unlocked(binding_path)
        if not existing:
            raise ValueError(f"Base binding not found at {binding_path}.")
        record = dict(existing)
        grant = dict(record.get("g4_synthetic_grant") or {})
        grant["revoked"] = True
        grant["revoked_at_utc"] = sg.utc_now_iso()
        record["g4_synthetic_grant"] = grant
        _write_binding_atomic_unlocked(binding_path, record)
    return binding_path


def enable_g4_triage_grant(
    *,
    policy_path: Path,
    owner_authorized_by: str,
    limits_override: dict[str, Any] | None = None,
    embargo_public_key_sha256: str | None = None,
    state_dir: Path | None = None,
    non_interactive_test_only: bool = False,
    input_fn: Callable[[str], str] | None = None,
    isatty_fn: Callable[[], bool] | None = None,
) -> Path:
    """Atomically enable `g4_triage_grant` under `paid-deployment-binding.lock`."""
    owner_clean = owner_authorized_by.strip()
    if not owner_clean:
        raise ValueError("owner_authorized_by must be a non-empty string.")
    if embargo_public_key_sha256 is not None:
        cleaned_pk = embargo_public_key_sha256.strip().lower()
        if not HEX64_RE.match(cleaned_pk):
            raise ValueError("embargo_public_key_sha256 must be a 64-hex string or null.")
        embargo_pk: str | None = cleaned_pk
    else:
        embargo_pk = None

    target_dir = sg.resolve_state_dir(state_dir)
    _enforce_owner_tty_guard(
        target_dir=target_dir,
        expected_token=CONFIRM_REAL_TOKEN,
        non_interactive_test_only=non_interactive_test_only,
        input_fn=input_fn,
        isatty_fn=isatty_fn,
    )

    policy_data, policy_sha256 = _load_policy_bytes_and_dict(policy_path)
    model_name = str(policy_data.get("model", "")).strip()
    if not model_name:
        raise ValueError("Policy missing non-empty 'model'.")
    proj_ver = str(policy_data.get("projection_version", "")).strip()
    if proj_ver != APPROVED_G4_PROJECTION_VERSION:
        raise ValueError(
            f"Unsupported projection_version '{proj_ver}'; expected '{APPROVED_G4_PROJECTION_VERSION}'."
        )

    limits = _extract_limits_from_policy(policy_data, TRIAGE_LIMIT_KEYS, limits_override)
    binding_path = target_dir / BINDING_FILENAME
    lock_path = target_dir / BINDING_LOCK_FILENAME

    with sg._file_lock(lock_path):
        existing = _read_existing_binding_unlocked(binding_path)
        if not existing or not str(existing.get("binding_id", "")).strip():
            raise ValueError(
                f"Base binding not provisioned at {binding_path}; provision base binding first."
            )
        record = dict(existing)
        record["g4_triage_grant"] = {
            "schema_version": "1.0.0",
            "owner_approval_mode": OWNER_APPROVAL_MODE,
            "approved_by": owner_clean,
            "approved_at_utc": sg.utc_now_iso(),
            "revoked": False,
            "revoked_at_utc": None,
            "approved_projection_version": APPROVED_G4_PROJECTION_VERSION,
            "approved_data_classes": list(APPROVED_G4_DATA_CLASSES),
            "approved_policy_sha256": policy_sha256,
            "approved_rubric_sha256": FROZEN_G4_RUBRIC_V1_SHA256,
            "approved_provider_model": model_name,
            "approved_recipient": APPROVED_G4_RECIPIENT,
            "embargo_public_key_sha256": embargo_pk,
            "approved_limits": limits,
        }
        _write_binding_atomic_unlocked(binding_path, record)
    return binding_path


def revoke_g4_triage_grant(*, state_dir: Path | None = None) -> Path:
    """Atomically revoke `g4_triage_grant` under `paid-deployment-binding.lock`."""
    target_dir = sg.resolve_state_dir(state_dir)
    binding_path = target_dir / BINDING_FILENAME
    lock_path = target_dir / BINDING_LOCK_FILENAME

    with sg._file_lock(lock_path):
        existing = _read_existing_binding_unlocked(binding_path)
        if not existing:
            raise ValueError(f"Base binding not found at {binding_path}.")
        record = dict(existing)
        grant = dict(record.get("g4_triage_grant") or {})
        grant["revoked"] = True
        grant["revoked_at_utc"] = sg.utc_now_iso()
        record["g4_triage_grant"] = grant
        _write_binding_atomic_unlocked(binding_path, record)
    return binding_path


def verify_binding(
    *,
    api_key: str,
    expected_binding_id: str = DEFAULT_BINDING_ID,
    state_dir: Path | None = None,
) -> bool:
    """Return True iff paid-deployment-binding.json exists and matches current GEMINI_API_KEY."""
    return sg._check_paid_binding(
        state_dir=sg.resolve_state_dir(state_dir),
        api_key=api_key.strip(),
        expected_binding_id=expected_binding_id.strip(),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Provision or verify non-secret paid-deployment-binding.json and G4.5 grants."
    )
    parser.add_argument(
        "--gcp-project-number",
        default="",
        help="Numeric GCP project number with verified Paid Prepay billing.",
    )
    parser.add_argument(
        "--owner",
        default="Long Dang",
        help="Project owner authorizing redacted real-packet or G4.5 egress.",
    )
    parser.add_argument(
        "--binding-id",
        default=DEFAULT_BINDING_ID,
        help="Binding ID matching deployment_binding_id.",
    )
    parser.add_argument(
        "--state-dir",
        default=None,
        help="Optional override for %%LOCALAPPDATA%%/topstep-harness.",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Only verify that existing binding matches current process GEMINI_API_KEY.",
    )
    parser.add_argument(
        "--enable-g4-synthetic",
        action="store_true",
        help="Enable g4_synthetic_grant (requires interactive TTY confirmation).",
    )
    parser.add_argument(
        "--revoke-g4-synthetic",
        action="store_true",
        help="Revoke g4_synthetic_grant atomically under paid-deployment-binding.lock.",
    )
    parser.add_argument(
        "--enable-g4-triage",
        action="store_true",
        help="Enable g4_triage_grant (requires interactive TTY confirmation).",
    )
    parser.add_argument(
        "--revoke-g4-triage",
        action="store_true",
        help="Revoke g4_triage_grant atomically under paid-deployment-binding.lock.",
    )
    parser.add_argument(
        "--policy-path",
        default=None,
        help="Path to harness/semantic-gate-g4-policy.json (required for --enable-g4-*).",
    )
    parser.add_argument(
        "--manifest-path",
        default=None,
        help="Optional path to g4_triage_smoke_manifest.json for --enable-g4-synthetic.",
    )
    parser.add_argument(
        "--manifest-sha256",
        default=None,
        help="Optional 64-hex synthetic manifest SHA-256 for --enable-g4-synthetic.",
    )
    parser.add_argument(
        "--limits-json",
        default=None,
        help="Optional JSON string overriding approved_limits for --enable-g4-*.",
    )
    parser.add_argument(
        "--embargo-public-key-sha256",
        default=None,
        help="Optional 64-hex public key SHA-256 for --enable-g4-triage (default null).",
    )
    parser.add_argument(
        "--non-interactive-test-only",
        action="store_true",
        help="Bypass TTY prompt ONLY on non-default test state dirs (rejected on %%LOCALAPPDATA%%).",
    )
    args = parser.parse_args(argv)

    state_override = Path(args.state_dir) if args.state_dir else None

    g4_actions = [
        args.enable_g4_synthetic,
        args.revoke_g4_synthetic,
        args.enable_g4_triage,
        args.revoke_g4_triage,
    ]
    if sum(bool(a) for a in g4_actions) > 1:
        print(
            json.dumps({"ok": False, "error": "Specify at most one --enable-g4-* / --revoke-g4-* action."}),
            file=sys.stderr,
        )
        return 2

    limits_override: dict[str, Any] | None = None
    if args.limits_json:
        try:
            parsed_limits = json.loads(args.limits_json)
            if not isinstance(parsed_limits, dict):
                raise ValueError("--limits-json must decode to a JSON object.")
            limits_override = parsed_limits
        except (json.JSONDecodeError, ValueError) as exc:
            print(json.dumps({"ok": False, "error": str(exc)}), file=sys.stderr)
            return 2

    try:
        if args.enable_g4_synthetic:
            if not args.policy_path:
                raise ValueError("--policy-path is required with --enable-g4-synthetic.")
            out_path = enable_g4_synthetic_grant(
                policy_path=Path(args.policy_path),
                owner_authorized_by=args.owner,
                manifest_sha256=args.manifest_sha256,
                manifest_path=Path(args.manifest_path) if args.manifest_path else None,
                limits_override=limits_override,
                state_dir=state_override,
                non_interactive_test_only=args.non_interactive_test_only,
            )
            print(json.dumps({"ok": True, "action": "enable_g4_synthetic", "binding_path": str(out_path)}, sort_keys=True))
            return 0

        if args.revoke_g4_synthetic:
            out_path = revoke_g4_synthetic_grant(state_dir=state_override)
            print(json.dumps({"ok": True, "action": "revoke_g4_synthetic", "binding_path": str(out_path)}, sort_keys=True))
            return 0

        if args.enable_g4_triage:
            if not args.policy_path:
                raise ValueError("--policy-path is required with --enable-g4-triage.")
            out_path = enable_g4_triage_grant(
                policy_path=Path(args.policy_path),
                owner_authorized_by=args.owner,
                limits_override=limits_override,
                embargo_public_key_sha256=args.embargo_public_key_sha256,
                state_dir=state_override,
                non_interactive_test_only=args.non_interactive_test_only,
            )
            print(json.dumps({"ok": True, "action": "enable_g4_triage", "binding_path": str(out_path)}, sort_keys=True))
            return 0

        if args.revoke_g4_triage:
            out_path = revoke_g4_triage_grant(state_dir=state_override)
            print(json.dumps({"ok": True, "action": "revoke_g4_triage", "binding_path": str(out_path)}, sort_keys=True))
            return 0
    except (ValueError, PermissionError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}), file=sys.stderr)
        return 2

    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        print(
            json.dumps({"ok": False, "error": "GEMINI_API_KEY is not set in process environment."}),
            file=sys.stderr,
        )
        return 2

    if args.verify_only:
        ok = verify_binding(
            api_key=api_key,
            expected_binding_id=args.binding_id,
            state_dir=state_override,
        )
        print(
            json.dumps(
                {
                    "ok": ok,
                    "binding_path": str(sg.resolve_state_dir(state_override) / BINDING_FILENAME),
                    "binding_id": args.binding_id,
                },
                sort_keys=True,
            )
        )
        return 0 if ok else 1

    try:
        out_path = provision_binding(
            api_key=api_key,
            gcp_project_number=args.gcp_project_number,
            owner_authorized_by=args.owner,
            binding_id=args.binding_id,
            state_dir=state_override,
        )
    except ValueError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}), file=sys.stderr)
        return 2

    print(
        json.dumps(
            {
                "ok": True,
                "binding_path": str(out_path),
                "binding_id": args.binding_id,
                "key_fingerprint_sha256": sg.salted_key_fingerprint(api_key),
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
