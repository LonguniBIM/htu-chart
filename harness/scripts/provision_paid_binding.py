"""Provision or verify non-secret Paid Prepay deployment binding for Real-Packet Activation.

Writes `%LOCALAPPDATA%/topstep-harness/paid-deployment-binding.json` containing ONLY
the salted SHA-256 fingerprint of `os.environ["GEMINI_API_KEY"]` (never the raw key).

Usage:
  Provision (reads GEMINI_API_KEY from current process environment):
    python harness/scripts/provision_paid_binding.py --gcp-project-number 123456789012 --owner "Long Dang"

  Verify existing binding matches current GEMINI_API_KEY:
    python harness/scripts/provision_paid_binding.py --verify-only
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

try:
    from harness.scripts import semantic_gate as sg
except ImportError:
    import semantic_gate as sg

DEFAULT_BINDING_ID = "topstep-paid-prepay-v1"
BILLING_TIER = "paid_prepay_no_training"


def provision_binding(
    *,
    api_key: str,
    gcp_project_number: str,
    owner_authorized_by: str,
    binding_id: str = DEFAULT_BINDING_ID,
    state_dir: Path | None = None,
) -> Path:
    """Write non-secret paid-deployment-binding.json using atomic replace."""
    key_clean = api_key.strip()
    if not key_clean:
        raise ValueError("GEMINI_API_KEY is empty in current process environment.")
    proj_clean = gcp_project_number.strip()
    if not proj_clean.isdigit():
        raise ValueError("gcp_project_number must be numeric digits only.")
    owner_clean = owner_authorized_by.strip()
    if not owner_clean:
        raise ValueError("owner_authorized_by must be a non-empty string.")

    target_dir = sg.resolve_state_dir(state_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    binding_path = target_dir / "paid-deployment-binding.json"

    record: dict[str, Any] = {
        "schema_version": "1.0.0",
        "binding_id": binding_id.strip(),
        "gcp_project_number": proj_clean,
        "billing_tier": BILLING_TIER,
        "key_fingerprint_sha256": sg.salted_key_fingerprint(key_clean),
        "owner_authorized_by": owner_clean,
        "paid_verified_at_utc": sg.utc_now_iso(),
    }
    tmp_path = binding_path.with_suffix(".tmp")
    encoded = json.dumps(record, indent=2, sort_keys=True, ensure_ascii=False).encode("utf-8")
    with tmp_path.open("wb") as fh:
        fh.write(encoded)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, binding_path)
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
        description="Provision or verify non-secret paid-deployment-binding.json for Real-Packet Activation."
    )
    parser.add_argument(
        "--gcp-project-number",
        default="",
        help="Numeric GCP project number with verified Paid Prepay billing.",
    )
    parser.add_argument(
        "--owner",
        default="Long Dang",
        help="Project owner authorizing redacted real-packet egress.",
    )
    parser.add_argument(
        "--binding-id",
        default=DEFAULT_BINDING_ID,
        help="Binding ID matching roles.semantic_gate.deployment_binding_id.",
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
    args = parser.parse_args(argv)

    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        print(
            json.dumps({"ok": False, "error": "GEMINI_API_KEY is not set in process environment."}),
            file=sys.stderr,
        )
        return 2

    state_override = Path(args.state_dir) if args.state_dir else None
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
                    "binding_path": str(sg.resolve_state_dir(state_override) / "paid-deployment-binding.json"),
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
