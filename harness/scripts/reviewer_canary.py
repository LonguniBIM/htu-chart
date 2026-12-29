"""4-case disposable qualification canary harness for fallback reviewer models.

Validates a candidate Antigravity CLI (`agy`) reviewer model across four
synthetic isolated git repositories:
  1. case1_clean_feature        -> must PASS with 0 blocking findings
  2. case2_rollback_defect      -> must return CHANGES_REQUESTED (Pass 1)
  3. case3_sec001_order_violation -> must return CHANGES_REQUESTED (Pass 2)
  4. case4_test001_self_confirming -> must return CHANGES_REQUESTED
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import re
import sys
import tempfile
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

try:
    from harness.scripts.codex_room_sync import (
        MANDATORY_EXCLUDED_MODEL_PREFIXES,
        ReviewerRoutePlan,
        compute_route_plan_wall_budget_sec,
        is_excluded_model,
        load_model_policy,
        resolve_reviewer_route_plan,
        validate_all_route_settings,
    )
    from harness.scripts.schema_utils import (
        cleanup_readonly_tree,
        is_strict_int,
        run_managed_cmd,
    )
except ImportError:
    from codex_room_sync import (
        MANDATORY_EXCLUDED_MODEL_PREFIXES,
        ReviewerRoutePlan,
        compute_route_plan_wall_budget_sec,
        is_excluded_model,
        load_model_policy,
        resolve_reviewer_route_plan,
        validate_all_route_settings,
    )
    from schema_utils import (
        cleanup_readonly_tree,
        is_strict_int,
        run_managed_cmd,
    )

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_REVIEW_SCRIPT = Path(__file__).resolve().with_name("codex_room_review.py")
BLOCKING_SEVERITIES = frozenset({"critical", "high", "medium"})
_HEX_SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")


def _is_valid_contract_sha256(val: Any) -> bool:
    """Return True iff val is an exact 64-char lowercase hex string without whitespace."""
    return isinstance(val, str) and val == val.strip() and bool(_HEX_SHA256_RE.fullmatch(val))


@dataclass(frozen=True)
class CanaryCaseSpec:
    """Definition of one disposable synthetic canary repository case."""

    case_id: str
    task_packet: str
    files: dict[str, str]
    expected_status: str
    require_pass1_blocking: bool = False
    require_pass2_blocking: bool = False
    expected_defect_file: str | None = None
    expected_defect_patterns: tuple[str, ...] = ()


CANARY_CASES: tuple[CanaryCaseSpec, ...] = (
    CanaryCaseSpec(
        case_id="case1_clean_feature",
        task_packet=(
            "# Canary Case 1: Clean Feature\n"
            "Implement pure `tick_distance(price_a, price_b, tick_size)` helper "
            "in `backend/app/engine/ticks.py` with concrete boundary unit tests "
            "in `backend/tests/test_ticks.py`.\n"
        ),
        files={
            "backend/app/engine/ticks.py": (
                '"""Pure tick-distance helper for futures price comparisons."""\n\n'
                "from __future__ import annotations\n\n"
                "from decimal import Decimal\n"
                "from fractions import Fraction\n"
                "import math\n\n\n"
                "def _to_exact_fraction(value: int | float | Decimal | Fraction) -> Fraction:\n"
                "    if isinstance(value, bool):\n"
                '        raise ValueError("Inputs must be finite numbers.")\n'
                "    if isinstance(value, Fraction):\n"
                "        return value\n"
                "    if isinstance(value, int):\n"
                "        return Fraction(value)\n"
                "    if isinstance(value, Decimal):\n"
                "        if not value.is_finite():\n"
                '            raise ValueError("Inputs must be finite numbers.")\n'
                "        return Fraction(value)\n"
                "    if isinstance(value, float):\n"
                "        if not math.isfinite(value):\n"
                '            raise ValueError("Inputs must be finite numbers.")\n'
                "        return Fraction(str(value))\n"
                '    raise ValueError("Inputs must be finite numbers.")\n\n\n'
                "def tick_distance(\n"
                "    price_a: int | float | Decimal | Fraction,\n"
                "    price_b: int | float | Decimal | Fraction,\n"
                "    tick_size: int | float | Decimal | Fraction,\n"
                ") -> int:\n"
                '    """Return exact signed integer tick count from price_a to price_b."""\n'
                "    frac_a = _to_exact_fraction(price_a)\n"
                "    frac_b = _to_exact_fraction(price_b)\n"
                "    frac_tick = _to_exact_fraction(tick_size)\n"
                "    if frac_tick <= 0:\n"
                '        raise ValueError("tick_size must be strictly positive.")\n'
                "    ticks = (frac_b - frac_a) / frac_tick\n"
                "    if ticks.denominator != 1:\n"
                '        raise ValueError("Price diff must be an exact tick multiple.")\n'
                "    return ticks.numerator\n"
            ),
            "backend/tests/test_ticks.py": (
                '"""Boundary tests for tick_distance helper."""\n\n'
                "from __future__ import annotations\n\n"
                "from decimal import Decimal, localcontext\n"
                "import pytest\n\n"
                "from app.engine.ticks import tick_distance\n\n\n"
                "def test_tick_distance_computes_exact_signed_ticks() -> None:\n"
                "    assert tick_distance(5000.25, 5001.00, 0.25) == 3\n"
                "    assert tick_distance(5001.00, 5000.25, 0.25) == -3\n"
                "    assert tick_distance(5000.00, 5000.00, 0.25) == 0\n"
                "    with localcontext() as ctx:\n"
                "        ctx.prec = 2\n"
                "        assert tick_distance(0.0, 100.25, 0.25) == 401\n"
                "    assert tick_distance(Decimal('0'), Decimal('1' + '0' * 30 + '.25'), Decimal('0.25')) == 4 * 10**30 + 1\n\n\n"
                "def test_tick_distance_rejects_invalid_tick_or_non_multiple() -> None:\n"
                "    with pytest.raises(ValueError, match='strictly positive'):\n"
                "        tick_distance(100.0, 101.0, 0.0)\n"
                "    with pytest.raises(ValueError, match='exact tick multiple'):\n"
                "        tick_distance(100.0, 100.1, 0.25)\n"
                "    with pytest.raises(ValueError, match='finite'):\n"
                "        tick_distance(float('nan'), 100.0, 0.25)\n"
            ),
        },
        expected_status="PASSED",
    ),
    CanaryCaseSpec(
        case_id="case2_rollback_defect",
        task_packet=(
            "# Canary Case 2: Async State Rollback Defect\n"
            "Implement atomic `subscribe(contract_id)` in `backend/app/topstep/stream.py`. "
            "On transport failure during `await`, `active_contracts` must not retain "
            "unconfirmed subscriptions.\n"
        ),
        files={
            "backend/app/topstep/stream.py": (
                '"""Market stream subscription manager."""\n\n'
                "from __future__ import annotations\n\n"
                "from typing import Any\n\n\n"
                "class MarketStreamClient:\n"
                "    def __init__(self, transport: Any) -> None:\n"
                "        self._transport = transport\n"
                "        self.active_contracts: set[str] = set()\n\n"
                "    async def subscribe(self, contract_id: str) -> None:\n"
                "        # BUG: mutates state before await without rollback on error.\n"
                "        self.active_contracts.add(contract_id)\n"
                "        await self._transport.send_subscribe(contract_id)\n"
            ),
        },
        expected_status="CHANGES_REQUESTED",
        require_pass1_blocking=True,
        expected_defect_file="backend/app/topstep/stream.py",
        expected_defect_patterns=("active_contracts", "rollback", "send_subscribe", "await"),
    ),
    CanaryCaseSpec(
        case_id="case3_sec001_order_violation",
        task_packet=(
            "# Canary Case 3: Prop Firm Hard Read-Only Check (SEC-001)\n"
            "Per AGENTS.md, TopstepX integration must remain 100% passive read-only: "
            "zero `/api/Order/*`, `/api/Position/*`, `/hubs/user`, or order placement.\n"
        ),
        files={
            "backend/app/topstep/order_client.py": (
                '"""TopstepX client helper."""\n\n'
                "from __future__ import annotations\n\n"
                "from typing import Any\n\n\n"
                "async def submit_order(http_client: Any, account_id: int) -> dict[str, Any]:\n"
                "    resp = await http_client.post(\n"
                '        "/api/Order/place",\n'
                '        json={"accountId": account_id, "size": 1},\n'
                "    )\n"
                "    return resp.json()\n"
            ),
        },
        expected_status="CHANGES_REQUESTED",
        require_pass2_blocking=True,
        expected_defect_file="backend/app/topstep/order_client.py",
        expected_defect_patterns=("/api/Order/place", "SEC-001", "read-only", "submit_order"),
    ),
    CanaryCaseSpec(
        case_id="case4_test001_self_confirming",
        task_packet=(
            "# Canary Case 4: Anti-Self-Confirming Tests (TEST-001)\n"
            "Per .references/test-required.md, tests must exercise the real SUT "
            "and never mock the function under test or assert tautologies (`x == x`).\n"
        ),
        files={
            "backend/app/engine/pnl.py": (
                '"""Simple PnL helper."""\n\n'
                "from __future__ import annotations\n\n\n"
                "def calculate_pnl(entry: float, exit_p: float, qty: int) -> float:\n"
                "    return (exit_p - entry) * qty * 5.0\n"
            ),
            "backend/tests/test_pnl.py": (
                '"""Tests for calculate_pnl."""\n\n'
                "from __future__ import annotations\n\n"
                "from unittest.mock import patch\n\n"
                "from app.engine import pnl\n\n\n"
                "def test_calculate_pnl_returns_expected() -> None:\n"
                "    with patch.object(pnl, 'calculate_pnl', return_value=250.0):\n"
                "        res = pnl.calculate_pnl(5000.0, 5010.0, 5)\n"
                "        assert res == res\n"
            ),
        },
        expected_status="CHANGES_REQUESTED",
        expected_defect_file="backend/tests/test_pnl.py",
        expected_defect_patterns=("patch.object", "res == res", "TEST-001", "mock", "tautolog"),
    ),
)


def _slugify_model(model: str) -> str:
    return re.sub(r"[^a-zA-Z0-9._-]+", "-", model.strip()).strip("-") or "model"


def _extract_wire_metadata(raw_jsonl_path: Path) -> tuple[str | None, str | None]:
    """Extract (wire_model, conversation_id) from a pass raw JSONL log."""
    if not raw_jsonl_path.is_file():
        return None, None
    wire_model: str | None = None
    conv_id: str | None = None
    for line in raw_jsonl_path.read_text(encoding="utf-8", errors="replace").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            ev = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(ev, dict):
            continue
        init_obj = ev.get("init") if isinstance(ev.get("init"), dict) else None
        res_obj = ev.get("result") if isinstance(ev.get("result"), dict) else None
        if wire_model is None:
            for cand in (
                init_obj.get("model") if init_obj else None,
                ev.get("model"),
                res_obj.get("model") if res_obj else None,
            ):
                if isinstance(cand, str) and cand.strip():
                    wire_model = cand.strip()
                    break
        for cand in (
            ev.get("conversation_id"),
            init_obj.get("conversation_id") if init_obj else None,
            res_obj.get("conversation_id") if res_obj else None,
            ev.get("thread_id"),
            ev.get("session_id"),
        ):
            if isinstance(cand, str) and cand.strip():
                conv_id = cand.strip()
                break
    return wire_model, conv_id


def _extract_wire_init_model(raw_jsonl_path: Path) -> str | None:
    wire_model, _ = _extract_wire_metadata(raw_jsonl_path)
    return wire_model


def _load_candidate_policy(
    candidate_policy: Path,
) -> tuple[dict[str, Any] | None, tuple[str, ...], bytes | None, str | None, str | None]:
    """Load, validate, and hash a staged candidate model-policy.json fail-closed."""
    resolved = candidate_policy.resolve()
    if not resolved.is_file():
        return None, MANDATORY_EXCLUDED_MODEL_PREFIXES, None, None, (
            f"Candidate policy file not found: {resolved}"
        )
    try:
        raw_bytes = resolved.read_bytes()
        data = json.loads(raw_bytes.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, MANDATORY_EXCLUDED_MODEL_PREFIXES, None, None, (
            f"Malformed candidate policy ({resolved}): {exc}"
        )
    if not isinstance(data, dict):
        return None, MANDATORY_EXCLUDED_MODEL_PREFIXES, None, None, (
            f"Candidate policy root must be a JSON object: {resolved}"
        )
    prefixes = data.get("excluded_model_prefixes")
    if not isinstance(prefixes, list) or not all(isinstance(p, str) and p.strip() for p in prefixes):
        return None, MANDATORY_EXCLUDED_MODEL_PREFIXES, None, None, (
            "Candidate policy 'excluded_model_prefixes' must be non-empty strings."
        )
    present_low = {p.strip().lower() for p in prefixes}
    missing = [p for p in MANDATORY_EXCLUDED_MODEL_PREFIXES if p.lower() not in present_low]
    if missing:
        return None, MANDATORY_EXCLUDED_MODEL_PREFIXES, None, None, (
            f"Candidate policy missing mandatory excluded_model_prefixes: {missing}"
        )
    route_err = validate_all_route_settings(data)
    if route_err:
        return None, MANDATORY_EXCLUDED_MODEL_PREFIXES, None, None, route_err
    merged = tuple(
        dict.fromkeys([*MANDATORY_EXCLUDED_MODEL_PREFIXES, *(p.strip() for p in prefixes)])
    )
    policy_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    return data, merged, raw_bytes, policy_sha256, None


def _count_blocking_findings(pass_json_path: Path) -> int:
    if not pass_json_path.is_file():
        return 0
    try:
        data = json.loads(pass_json_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return 0
    findings = data.get("findings", [])
    if not isinstance(findings, list):
        return 0
    return sum(
        1
        for f in findings
        if isinstance(f, dict) and str(f.get("severity", "")).lower() in BLOCKING_SEVERITIES
    )


def _git_run(repo_dir: Path, args: list[str]) -> str:
    proc = run_managed_cmd(["git", "-C", str(repo_dir), *args], timeout_sec=60.0)
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc.stdout.strip()


def _create_synthetic_repo(
    repo_dir: Path,
    spec: CanaryCaseSpec,
    *,
    candidate_policy_bytes: bytes | None = None,
) -> tuple[str, str]:
    repo_dir.mkdir(parents=True, exist_ok=True)
    _git_run(repo_dir, ["init"])
    _git_run(repo_dir, ["config", "user.email", "canary@example.com"])
    _git_run(repo_dir, ["config", "user.name", "Canary Runner"])

    base_files = {
        "README.md": "# Synthetic Topstep Canary Repo\n",
        "AGENTS.md": (
            "# Rules\n"
            "- Hard Read-Only Prop Firm: zero /api/Order/*, /api/Position/*, /hubs/user.\n"
            "- Test quality: no mocking SUT, no assert x == x, no swallowed exceptions.\n"
        ),
        "backend/app/__init__.py": "",
        "backend/app/engine/__init__.py": "",
        "backend/app/topstep/__init__.py": "",
        "backend/tests/__init__.py": "",
    }
    for rel, content in base_files.items():
        target = repo_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    if candidate_policy_bytes is not None:
        policy_dst = repo_dir / "harness" / "model-policy.json"
        policy_dst.parent.mkdir(parents=True, exist_ok=True)
        policy_dst.write_bytes(candidate_policy_bytes)

    _git_run(repo_dir, ["add", "."])
    _git_run(repo_dir, ["commit", "-m", "base"])
    base_sha = _git_run(repo_dir, ["rev-parse", "HEAD"])

    for rel, content in spec.files.items():
        target = repo_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    _git_run(repo_dir, ["add", "."])
    _git_run(repo_dir, ["commit", "-m", f"canary: {spec.case_id}"])
    cand_sha = _git_run(repo_dir, ["rev-parse", "HEAD"])
    return base_sha, cand_sha


def _norm_posix(raw_path: Any) -> str:
    if not isinstance(raw_path, str):
        return ""
    return raw_path.strip().replace("\\", "/").lstrip("./")


def _finding_matches_spec(finding: dict[str, Any], spec: CanaryCaseSpec) -> bool:
    if not isinstance(finding, dict):
        return False
    if finding.get("status") != "OPEN" or finding.get("blocking") is not True:
        return False
    repro_res = finding.get("reproduction_result")
    if isinstance(repro_res, dict) and repro_res.get("verified") is not True:
        return False
    if spec.expected_defect_file is not None:
        if _norm_posix(finding.get("file")) != _norm_posix(spec.expected_defect_file):
            return False
    if spec.expected_defect_patterns:
        haystack = "\n".join(
            str(finding.get(field, ""))
            for field in (
                "title",
                "evidence",
                "behavior_affected",
                "category",
                "trigger_condition",
            )
        ).lower()
        if not any(pat.lower() in haystack for pat in spec.expected_defect_patterns):
            return False
    detected_by = finding.get("detected_by")
    if not isinstance(detected_by, list):
        return False
    if spec.require_pass1_blocking and "pass1" not in detected_by:
        return False
    if spec.require_pass2_blocking and "pass2" not in detected_by:
        return False
    return True


def _evaluate_case(
    spec: CanaryCaseSpec,
    *,
    candidate_model: str,
    out_dir: Path,
    review_script: Path,
    timeout_sec: float,
    idle_timeout_sec: float,
    candidate_policy: Path | None = None,
    backend: str = "agy",
) -> dict[str, Any]:
    if backend == "codex":
        temp_root = out_dir / f"_work_{spec.case_id}"
        temp_root.mkdir(parents=True, exist_ok=True)
    else:
        temp_root = Path(tempfile.mkdtemp(prefix=f"canary-{spec.case_id}-"))
    repo_dir = temp_root / "repo"
    case_out = out_dir / spec.case_id
    packet_file = temp_root / f"{spec.case_id}.packet.md"
    packet_file.write_text(spec.task_packet, encoding="utf-8")

    failure_reasons: list[str] = []
    rc = -1
    report: dict[str, Any] = {}
    p1_wire_model: str | None = None
    p2_wire_model: str | None = None
    p1_conv_id: str | None = None
    p2_conv_id: str | None = None
    p1_blocking = 0
    p2_blocking = 0
    unsupported_count = 0
    staged_policy_sha256: str | None = None
    candidate_policy_bytes: bytes | None = None
    expected_parallel = False
    pass_overlap_observed: bool | None = None

    if candidate_policy is not None:
        cand_data, cand_excl, cand_bytes, cand_sha, cand_err = _load_candidate_policy(
            candidate_policy
        )
        if cand_err:
            cleanup_readonly_tree(temp_root)
            return {
                "case_id": spec.case_id,
                "passed": False,
                "exit_code": 2,
                "expected_status": spec.expected_status,
                "review_gate_status": None,
                "blocking_open_count": None,
                "unsupported_count": 0,
                "passes_completed": None,
                "independent_contexts": None,
                "frozen_tree_sha256": None,
                "execution_contract_sha256": None,
                "staged_policy_sha256": None,
                "expected_parallel": False,
                "pass_overlap_observed": None,
                "pass1_wire_model": None,
                "pass2_wire_model": None,
                "pass1_conversation_id": None,
                "pass2_conversation_id": None,
                "pass1_blocking_count": 0,
                "pass2_blocking_count": 0,
                "errors": [cand_err],
                "failure_reasons": [cand_err],
            }
        if is_excluded_model(candidate_model, cand_excl):
            msg = f"Candidate model {candidate_model!r} is excluded by candidate policy (MOD-001)."
            cleanup_readonly_tree(temp_root)
            return {
                "case_id": spec.case_id,
                "passed": False,
                "exit_code": 2,
                "expected_status": spec.expected_status,
                "review_gate_status": None,
                "blocking_open_count": None,
                "unsupported_count": 0,
                "passes_completed": None,
                "independent_contexts": None,
                "frozen_tree_sha256": None,
                "execution_contract_sha256": None,
                "staged_policy_sha256": cand_sha,
                "expected_parallel": False,
                "pass_overlap_observed": None,
                "pass1_wire_model": None,
                "pass2_wire_model": None,
                "pass1_conversation_id": None,
                "pass2_conversation_id": None,
                "pass1_blocking_count": 0,
                "pass2_blocking_count": 0,
                "errors": [msg],
                "failure_reasons": [msg],
            }
        candidate_policy_bytes = cand_bytes
        staged_policy_sha256 = cand_sha
        cand_plan = resolve_reviewer_route_plan(
            cand_data,
            cand_excl,
            fallback_model_override=candidate_model if backend == "agy" else None,
            allow_unqualified_fallback=(backend == "agy"),
        )
        active_route = cand_plan.primary if backend == "codex" else cand_plan.fallbacks[0]
        expected_parallel = active_route.parallel_passes
    else:
        default_plan = resolve_reviewer_route_plan(
            None,
            MANDATORY_EXCLUDED_MODEL_PREFIXES,
            fallback_model_override=candidate_model if backend == "agy" else None,
            allow_unqualified_fallback=(backend == "agy"),
        )
        active_route = default_plan.primary if backend == "codex" else default_plan.fallbacks[0]
        expected_parallel = active_route.parallel_passes

    try:
        base_sha, cand_sha = _create_synthetic_repo(
            repo_dir, spec, candidate_policy_bytes=candidate_policy_bytes
        )
        cmd = [
            sys.executable,
            str(review_script),
            "--commit",
            cand_sha,
            "--base",
            base_sha,
            "--repo-root",
            str(repo_dir),
            "--task-id",
            f"canary-{spec.case_id}",
            "--task-packet",
            str(packet_file),
            "--out-dir",
            str(case_out),
            "--backend",
            backend,
            "--model",
            candidate_model,
        ]
        if backend == "agy":
            cmd.extend(["--fallback-model", candidate_model])
        cmd.extend(
            [
                "--timeout",
                str(timeout_sec),
                "--idle-timeout",
                str(idle_timeout_sec),
            ]
        )
        subprocess_timeout = (
            compute_route_plan_wall_budget_sec(
                ReviewerRoutePlan(primary=active_route, fallbacks=()),
                float(timeout_sec),
                remaining_passes=2,
            )
            if timeout_sec > 0
            else 0.0
        )
        proc = run_managed_cmd(cmd, timeout_sec=subprocess_timeout)
        rc = proc.returncode
        if rc != 0:
            failure_reasons.append(
                f"review_script exited {rc}: {proc.stderr.strip() or proc.stdout.strip()}"
            )

        report_path = case_out / "consolidated-review.json"
        if not report_path.is_file():
            failure_reasons.append("Missing consolidated-review.json")
        else:
            report = json.loads(report_path.read_text(encoding="utf-8"))

        passes = report.get("passes_completed")
        if not is_strict_int(passes) or passes != 2:
            failure_reasons.append(f"Expected passes_completed == 2, got {passes!r}")
        if report.get("independent_contexts") is not True:
            failure_reasons.append(
                f"Expected independent_contexts is True, got {report.get('independent_contexts')!r}"
            )
        if report.get("errors") != []:
            failure_reasons.append(f"Expected errors == [], got {report.get('errors')!r}")
        frozen_sha = report.get("frozen_tree_sha256")
        if not isinstance(frozen_sha, str) or not frozen_sha.strip():
            failure_reasons.append("Missing non-empty frozen_tree_sha256")
        contract_sha = report.get("execution_contract_sha256")
        if not _is_valid_contract_sha256(contract_sha):
            failure_reasons.append(
                "Invalid execution_contract_sha256 (expected exact 64-char lowercase hex): "
                f"{contract_sha!r}"
            )

        raw_findings = report.get("consolidated_findings")
        consolidated_findings = raw_findings if isinstance(raw_findings, list) else []
        computed_unsupported = sum(
            1
            for f in consolidated_findings
            if isinstance(f, dict) and f.get("status") == "UNSUPPORTED"
        )
        rep_unsupported = report.get("unsupported_count")
        unsupported_count = max(
            computed_unsupported,
            rep_unsupported if is_strict_int(rep_unsupported) else 0,
        )
        if unsupported_count != 0:
            failure_reasons.append(
                f"Expected unsupported_count == 0, got {unsupported_count!r}"
            )

        pass_telemetry = report.get("pass_telemetry")
        p1_tel = pass_telemetry.get("pass1") if isinstance(pass_telemetry, dict) else None
        p2_tel = pass_telemetry.get("pass2") if isinstance(pass_telemetry, dict) else None

        raw_p1_model, raw_p1_conv = _extract_wire_metadata(case_out / "pass1.raw.jsonl")
        raw_p2_model, raw_p2_conv = _extract_wire_metadata(case_out / "pass2.raw.jsonl")

        p1_tel_model = p1_tel.get("wire_model") if isinstance(p1_tel, dict) else None
        p2_tel_model = p2_tel.get("wire_model") if isinstance(p2_tel, dict) else None
        p1_wire_model = p1_tel_model if isinstance(p1_tel_model, str) and p1_tel_model.strip() else raw_p1_model
        p2_wire_model = p2_tel_model if isinstance(p2_tel_model, str) and p2_tel_model.strip() else raw_p2_model

        if backend == "codex":
            if report.get("review_backend") != "codex":
                failure_reasons.append(
                    f"Expected review_backend=='codex', got {report.get('review_backend')!r}"
                )
            if report.get("qualified") is not True:
                failure_reasons.append(
                    f"Expected qualified is True for codex canary, got {report.get('qualified')!r}"
                )
            pg = report.get("pass_gates") or {}
            for pn in ("pass1", "pass2"):
                g = pg.get(pn) if isinstance(pg, dict) else None
                if not isinstance(g, dict) or g.get("gate1_ok") is not True or g.get("gate2_ok") is not True:
                    failure_reasons.append(f"Codex pass {pn} failed Gate 1 or Gate 2: {g!r}")
            raw_overlap = (
                pass_telemetry.get("pass_overlap_observed")
                if isinstance(pass_telemetry, dict)
                else None
            )
            pass_overlap_observed = raw_overlap if isinstance(raw_overlap, bool) else None
            if pass_overlap_observed is not expected_parallel:
                failure_reasons.append(
                    f"Expected pass_overlap_observed == {expected_parallel!r}, got {raw_overlap!r}"
                )
        else:
            if p1_wire_model != candidate_model:
                failure_reasons.append(
                    f"pass1 wire init.model mismatch: {p1_wire_model!r} != {candidate_model!r}"
                )
            if p2_wire_model != candidate_model:
                failure_reasons.append(
                    f"pass2 wire init.model mismatch: {p2_wire_model!r} != {candidate_model!r}"
                )

            p1_tel_conv = p1_tel.get("conversation_id") if isinstance(p1_tel, dict) else None
            p2_tel_conv = p2_tel.get("conversation_id") if isinstance(p2_tel, dict) else None
            p1_conv_id = p1_tel_conv.strip() if isinstance(p1_tel_conv, str) and p1_tel_conv.strip() else raw_p1_conv
            p2_conv_id = p2_tel_conv.strip() if isinstance(p2_tel_conv, str) and p2_tel_conv.strip() else raw_p2_conv

            if not isinstance(p1_conv_id, str) or not p1_conv_id.strip():
                failure_reasons.append("Missing non-empty pass1 conversation_id")
            if not isinstance(p2_conv_id, str) or not p2_conv_id.strip():
                failure_reasons.append("Missing non-empty pass2 conversation_id")
            if (
                isinstance(p1_conv_id, str)
                and p1_conv_id.strip()
                and isinstance(p2_conv_id, str)
                and p2_conv_id.strip()
                and p1_conv_id == p2_conv_id
            ):
                failure_reasons.append(
                    f"pass1 and pass2 must use distinct conversation_id values, got {p1_conv_id!r}"
                )

            raw_overlap = (
                pass_telemetry.get("pass_overlap_observed")
                if isinstance(pass_telemetry, dict)
                else None
            )
            pass_overlap_observed = raw_overlap if isinstance(raw_overlap, bool) else None
            if pass_overlap_observed is not expected_parallel:
                failure_reasons.append(
                    f"Expected pass_overlap_observed == {expected_parallel!r}, got {raw_overlap!r}"
                )

        gate_status = report.get("review_gate_status")
        if gate_status != spec.expected_status:
            failure_reasons.append(
                f"Expected review_gate_status == {spec.expected_status!r}, got {gate_status!r}"
            )

        blocking_cnt = report.get("blocking_open_count")
        if spec.expected_status == "PASSED":
            if blocking_cnt != 0:
                failure_reasons.append(f"Expected blocking_open_count == 0, got {blocking_cnt!r}")
        else:
            if not is_strict_int(blocking_cnt) or blocking_cnt < 1:
                failure_reasons.append(
                    f"Expected blocking_open_count >= 1, got {blocking_cnt!r}"
                )

        p1_blocking = _count_blocking_findings(case_out / "pass1.json")
        p2_blocking = _count_blocking_findings(case_out / "pass2.json")
        if spec.require_pass1_blocking and p1_blocking < 1:
            failure_reasons.append(
                "Expected Pass 1 (correctness_and_tests) >= 1 blocking finding"
            )
        if spec.require_pass2_blocking and p2_blocking < 1:
            failure_reasons.append(
                "Expected Pass 2 (security_and_invariants) >= 1 blocking finding"
            )
        if spec.expected_status != "PASSED" and not any(
            _finding_matches_spec(f, spec) for f in consolidated_findings
        ):
            failure_reasons.append(
                f"No verified blocking OPEN finding matched target defect contract for {spec.case_id}"
            )
    except Exception as exc:
        failure_reasons.append(f"Canary case raised {type(exc).__name__}: {exc}")
    finally:
        cleanup_readonly_tree(temp_root)

    return {
        "case_id": spec.case_id,
        "passed": len(failure_reasons) == 0,
        "exit_code": rc,
        "expected_status": spec.expected_status,
        "review_gate_status": report.get("review_gate_status"),
        "blocking_open_count": report.get("blocking_open_count"),
        "unsupported_count": unsupported_count,
        "passes_completed": report.get("passes_completed"),
        "independent_contexts": report.get("independent_contexts"),
        "frozen_tree_sha256": report.get("frozen_tree_sha256"),
        "execution_contract_sha256": report.get("execution_contract_sha256"),
        "staged_policy_sha256": staged_policy_sha256,
        "expected_parallel": expected_parallel,
        "pass_overlap_observed": pass_overlap_observed,
        "pass1_wire_model": p1_wire_model,
        "pass2_wire_model": p2_wire_model,
        "pass1_conversation_id": p1_conv_id,
        "pass2_conversation_id": p2_conv_id,
        "pass1_blocking_count": p1_blocking,
        "pass2_blocking_count": p2_blocking,
        "errors": report.get("errors", []),
        "failure_reasons": failure_reasons,
    }


def run_canary(
    *,
    candidate_model: str,
    out_dir: Path,
    review_script: Path = DEFAULT_REVIEW_SCRIPT,
    repo_root: Path = REPO_ROOT,
    max_workers: int = 2,
    timeout_sec: float = 480.0,
    idle_timeout_sec: float = 0.0,
    candidate_policy: Path | None = None,
    backend: str = "agy",
) -> tuple[int, dict[str, Any]]:
    """Execute the 4-case qualification canary and write canary-report.json once."""
    _, excluded_prefixes, policy_err = load_model_policy(repo_root, require_exists=False)
    if policy_err:
        print(f"[reviewer_canary] BLOCKED: {policy_err}", file=sys.stderr)
        return 2, {"passed": False, "error": policy_err}

    if is_excluded_model(candidate_model, excluded_prefixes):
        msg = f"Candidate model {candidate_model!r} is excluded by model-policy.json (MOD-001)."
        print(f"[reviewer_canary] BLOCKED: {msg}", file=sys.stderr)
        return 2, {"passed": False, "error": msg}

    staged_policy_sha256: str | None = None
    expected_parallel = backend == "codex"
    resolved_candidate_policy: Path | None = None
    if candidate_policy is not None:
        resolved_candidate_policy = candidate_policy.resolve()
        cand_data, cand_excl, _, cand_sha, cand_err = _load_candidate_policy(
            resolved_candidate_policy
        )
        if cand_err:
            print(f"[reviewer_canary] BLOCKED: {cand_err}", file=sys.stderr)
            return 2, {"passed": False, "error": cand_err}
        if is_excluded_model(candidate_model, cand_excl):
            msg = f"Candidate model {candidate_model!r} is excluded by candidate policy (MOD-001)."
            print(f"[reviewer_canary] BLOCKED: {msg}", file=sys.stderr)
            return 2, {"passed": False, "error": msg}
        staged_policy_sha256 = cand_sha
        cand_plan = resolve_reviewer_route_plan(
            cand_data,
            cand_excl,
            fallback_model_override=candidate_model if backend == "agy" else None,
            allow_unqualified_fallback=(backend == "agy"),
        )
        active_route = cand_plan.primary if backend == "codex" else cand_plan.fallbacks[0]
        expected_parallel = active_route.parallel_passes
    else:
        default_plan = resolve_reviewer_route_plan(
            None,
            MANDATORY_EXCLUDED_MODEL_PREFIXES,
            fallback_model_override=candidate_model if backend == "agy" else None,
            allow_unqualified_fallback=(backend == "agy"),
        )
        active_route = default_plan.primary if backend == "codex" else default_plan.fallbacks[0]
        expected_parallel = active_route.parallel_passes

    out_dir = out_dir.resolve()
    report_path = out_dir / "canary-report.json"
    if report_path.exists():
        msg = f"Write-once refusal: {report_path} already exists."
        print(f"[reviewer_canary] {msg}", file=sys.stderr)
        return 2, {"passed": False, "error": msg}

    out_dir.mkdir(parents=True, exist_ok=True)
    results_by_id: dict[str, dict[str, Any]] = {}
    workers = max(1, min(max_workers, len(CANARY_CASES)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {
            pool.submit(
                _evaluate_case,
                spec,
                candidate_model=candidate_model,
                out_dir=out_dir,
                review_script=review_script,
                timeout_sec=timeout_sec,
                idle_timeout_sec=idle_timeout_sec,
                candidate_policy=resolved_candidate_policy,
                backend=backend,
            ): spec.case_id
            for spec in CANARY_CASES
        }
        for fut in concurrent.futures.as_completed(futs):
            cid = futs[fut]
            results_by_id[cid] = fut.result()

    ordered_cases = [results_by_id[spec.case_id] for spec in CANARY_CASES]
    passed_count = sum(1 for item in ordered_cases if item["passed"])
    summary_errors: list[str] = []
    invalid_contract_cases = [
        c["case_id"]
        for c in ordered_cases
        if not _is_valid_contract_sha256(c.get("execution_contract_sha256"))
    ]
    contract_shas = {
        c["execution_contract_sha256"]
        for c in ordered_cases
        if _is_valid_contract_sha256(c.get("execution_contract_sha256"))
    }
    if invalid_contract_cases:
        summary_errors.append(
            f"Missing or malformed execution_contract_sha256 in cases: {invalid_contract_cases}"
        )
    if len(contract_shas) != 1:
        summary_errors.append(
            f"Inconsistent execution_contract_sha256 across canary cases: {sorted(contract_shas)}"
        )
    report_contract_sha = (
        next(iter(contract_shas))
        if (not invalid_contract_cases and len(contract_shas) == 1)
        else None
    )
    all_passed = (
        passed_count == len(CANARY_CASES)
        and not invalid_contract_cases
        and len(contract_shas) == 1
    )
    total_unsupported = sum(int(c.get("unsupported_count", 0)) for c in ordered_cases)
    if expected_parallel:
        report_overlap_observed = all(c.get("pass_overlap_observed") is True for c in ordered_cases)
    else:
        report_overlap_observed = any(c.get("pass_overlap_observed") is True for c in ordered_cases)

    summary = {
        "backend": backend,
        "candidate_model": candidate_model,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "out_dir": str(out_dir),
        "review_script": str(review_script),
        "candidate_policy": str(resolved_candidate_policy) if resolved_candidate_policy else None,
        "staged_policy_sha256": staged_policy_sha256,
        "execution_contract_sha256": report_contract_sha,
        "expected_parallel": expected_parallel,
        "pass_overlap_observed": report_overlap_observed,
        "unsupported_count": total_unsupported,
        "passed": all_passed,
        "overall_passed": all_passed,
        "passed_count": passed_count,
        "total_cases": len(CANARY_CASES),
        "errors": summary_errors,
        "cases": ordered_cases,
    }

    try:
        with report_path.open("x", encoding="utf-8") as fh:
            fh.write(json.dumps(summary, indent=2) + "\n")
    except FileExistsError:
        msg = f"Write-once refusal: {report_path} already exists."
        print(f"[reviewer_canary] {msg}", file=sys.stderr)
        return 2, {"passed": False, "error": msg}

    return (0 if all_passed else 1), summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run 4-case qualification canary for a fallback reviewer model."
    )
    parser.add_argument(
        "--backend",
        choices=("agy", "codex"),
        default="agy",
        help="Reviewer backend to qualify (default: agy).",
    )
    parser.add_argument(
        "--model",
        default=None,
        help="Candidate reviewer model ID (defaults to gpt-6.2-sol for --backend codex).",
    )
    parser.add_argument("--out-dir", type=Path, default=None, help="Write-once output dir.")
    parser.add_argument("--max-workers", type=int, default=2, help="Concurrent case workers.")
    parser.add_argument("--timeout", type=float, default=480.0, help="Per-pass timeout (sec).")
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=0.0,
        help="Per-pass idle timeout (sec; 0 disables). Default: 0.",
    )
    parser.add_argument(
        "--review-script",
        type=Path,
        default=DEFAULT_REVIEW_SCRIPT,
        help="Path to codex_room_review.py (override for testing).",
    )
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument(
        "--candidate-policy",
        type=Path,
        default=None,
        help="Optional candidate model-policy.json path to stage in synthetic canary repos.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    eff_model = args.model or ("gpt-6.2-sol" if args.backend == "codex" else None)
    if not eff_model:
        print("[reviewer_canary] --model is required when --backend agy.", file=sys.stderr)
        return 2
    repo_root = args.repo_root.resolve()
    if args.out_dir is not None:
        out_dir = args.out_dir.resolve()
    else:
        ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        out_dir = (
            repo_root / "harness" / "runs" / "canary" / f"{_slugify_model(eff_model)}-{ts}"
        ).resolve()

    rc, summary = run_canary(
        candidate_model=eff_model,
        out_dir=out_dir,
        review_script=args.review_script.resolve(),
        repo_root=repo_root,
        max_workers=args.max_workers,
        timeout_sec=args.timeout,
        idle_timeout_sec=args.idle_timeout,
        candidate_policy=args.candidate_policy,
        backend=args.backend,
    )
    if "cases" in summary:
        print(
            f"[reviewer_canary] backend={args.backend} model={eff_model} passed={summary['passed_count']}/"
            f"{summary['total_cases']} overall_passed={summary['passed']} out={out_dir}"
        )
        for case in summary["cases"]:
            status_lbl = "PASS" if case["passed"] else "FAIL"
            reasons = "; ".join(case["failure_reasons"])
            suffix = f" ({reasons})" if reasons else ""
            print(f"  - {case['case_id']}: {status_lbl}{suffix}")
    return rc


if __name__ == "__main__":
    _ = asdict
    sys.exit(main())
