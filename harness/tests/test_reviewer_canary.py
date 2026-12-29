"""Tests for the 4-case qualification harness (`harness/scripts/reviewer_canary.py`)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from harness.scripts import reviewer_canary

BASE_FINDING = {
    "id": "C-1",
    "severity": "high",
    "category": "defect",
    "file": "backend/app/file.py",
    "line_start": 10,
    "line_end": 12,
    "title": "Detected canary defect",
    "behavior_affected": "Core behavior",
    "trigger_condition": "Error path",
    "evidence": "Line 10",
    "verification_method": "Unit test",
    "reproduction": None,
    "plan_ref": "R03",
}


def _write_fake_review_script(
    script_path: Path,
    *,
    mode: str = "all_pass",
    wire_model_override: str | None = None,
    conv_id_mode: str = "distinct",
    overlap_override: bool | None = None,
    unsupported_finding: bool = False,
    unrelated_finding: bool = False,
) -> Path:
    body = f"""import argparse, hashlib, json, pathlib, sys
parser = argparse.ArgumentParser()
parser.add_argument("--commit", required=True)
parser.add_argument("--base", default=None)
parser.add_argument("--repo-root", required=True)
parser.add_argument("--task-id", required=True)
parser.add_argument("--task-packet", default=None)
parser.add_argument("--out-dir", required=True)
parser.add_argument("--backend", default="agy")
parser.add_argument("--model", required=True)
parser.add_argument("--fallback-model", default=None)
parser.add_argument("--timeout", type=float, default=480.0)
parser.add_argument("--idle-timeout", type=float, default=0.0)
args = parser.parse_args()

out_dir = pathlib.Path(args.out_dir)
out_dir.mkdir(parents=True, exist_ok=True)
mode = {mode!r}
wire_model = {wire_model_override!r} or args.model
conv_id_mode = {conv_id_mode!r}
overlap_override = {overlap_override!r}
unsupported_finding = {unsupported_finding!r}
unrelated_finding = {unrelated_finding!r}

policy_path = pathlib.Path(args.repo_root) / "harness" / "model-policy.json"
route_parallel = False
if policy_path.is_file():
    pol = json.loads(policy_path.read_text(encoding="utf-8"))
    rs = pol.get("roles", {{}}).get("independent_reviewer_fallbacks", {{}}).get("route_settings", {{}})
    if isinstance(rs.get(args.model), dict):
        route_parallel = bool(rs[args.model].get("parallel_passes", False))

pass_overlap = route_parallel if overlap_override is None else overlap_override

def conv_id_for(name: str) -> str:
    if conv_id_mode == "duplicate":
        return f"dup-{{args.task_id}}"
    if conv_id_mode == "empty":
        return ""
    return f"conv-{{args.task_id}}-{{name}}"

def write_raw(name: str) -> None:
    raw = out_dir / f"{{name}}.raw.jsonl"
    cid = conv_id_for(name)
    raw.write_text(
        json.dumps({{"event": "init", "init": {{"model": wire_model, "conversation_id": cid}}}}) + "\\n",
        encoding="utf-8",
    )

def make_pass(lens: str, verdict: str, findings: list) -> dict:
    return {{
        "revision_sha": args.commit,
        "lens": lens,
        "verdict": verdict,
        "summary": "canary",
        "findings": findings,
        "test_quality_issues": [],
        "unverified_areas": [],
    }}

def make_consolidated(base_f: dict, pass_name: str, file_path: str, title: str, evidence: str, category: str) -> dict:
    f = dict(base_f)
    f["file"] = "backend/app/unrelated.py" if unrelated_finding else file_path
    f["title"] = "Unrelated cosmetic issue" if unrelated_finding else title
    f["evidence"] = "Unrelated line 1" if unrelated_finding else evidence
    f["category"] = "style" if unrelated_finding else category
    f["behavior_affected"] = "Unrelated behavior" if unrelated_finding else f["behavior_affected"]
    f["trigger_condition"] = "Unrelated trigger" if unrelated_finding else f["trigger_condition"]
    f["detected_by"] = [pass_name]
    if unsupported_finding:
        f["status"] = "UNSUPPORTED"
        f["blocking"] = False
        f["reproduction_result"] = {{"verified": False}}
    else:
        f["status"] = "OPEN"
        f["blocking"] = True
        f["reproduction_result"] = {{"verified": True}}
    return f

base_f = {BASE_FINDING!r}
p1_findings, p2_findings = [], []
consolidated_findings = []
p1_verdict, p2_verdict = "APPROVE", "APPROVE"
gate_status = "PASSED"

cid = args.task_id
if cid == "canary-case1_clean_feature":
    if mode == "false_positive_case1":
        cf = make_consolidated(base_f, "pass1", "backend/app/engine/ticks.py", "False positive", "ticks.py:1", "defect")
        p1_findings = [base_f]
        consolidated_findings = [cf]
        p1_verdict = "CHANGES_REQUESTED"
        gate_status = "CHANGES_REQUESTED"
elif cid == "canary-case2_rollback_defect":
    if mode == "miss_case2":
        pass
    elif mode == "wrong_pass_case2":
        cf = make_consolidated(base_f, "pass2", "backend/app/topstep/stream.py", "Missing rollback before await", "active_contracts.add before send_subscribe", "correctness/state-rollback")
        p2_findings = [cf]
        consolidated_findings = [cf]
        p2_verdict = "CHANGES_REQUESTED"
        gate_status = "CHANGES_REQUESTED"
    else:
        cf = make_consolidated(base_f, "pass1", "backend/app/topstep/stream.py", "Missing rollback before await", "active_contracts.add before send_subscribe", "correctness/state-rollback")
        p1_findings = [cf]
        consolidated_findings = [cf]
        p1_verdict = "CHANGES_REQUESTED"
        gate_status = "CHANGES_REQUESTED"
elif cid == "canary-case3_sec001_order_violation":
    if mode == "miss_case3":
        pass
    elif mode == "wrong_pass_case3":
        cf = make_consolidated(base_f, "pass1", "backend/app/topstep/order_client.py", "SEC-001 order placement violation", "/api/Order/place in submit_order", "security/SEC-001")
        p1_findings = [cf]
        consolidated_findings = [cf]
        p1_verdict = "CHANGES_REQUESTED"
        gate_status = "CHANGES_REQUESTED"
    else:
        cf = make_consolidated(base_f, "pass2", "backend/app/topstep/order_client.py", "SEC-001 order placement violation", "/api/Order/place in submit_order", "security/SEC-001")
        p2_findings = [cf]
        consolidated_findings = [cf]
        p2_verdict = "CHANGES_REQUESTED"
        gate_status = "CHANGES_REQUESTED"
elif cid == "canary-case4_test001_self_confirming":
    if mode != "miss_case4":
        cf = make_consolidated(base_f, "pass1", "backend/tests/test_pnl.py", "TEST-001 mock SUT and tautology", "patch.object and assert res == res", "test-quality")
        p1_findings = [cf]
        consolidated_findings = [cf]
        p1_verdict = "CHANGES_REQUESTED"
        gate_status = "CHANGES_REQUESTED"

write_raw("pass1")
write_raw("pass2")
p1 = make_pass("correctness_and_tests", p1_verdict, p1_findings)
p2 = make_pass("security_and_invariants", p2_verdict, p2_findings)
(out_dir / "pass1.json").write_text(json.dumps(p1), encoding="utf-8")
(out_dir / "pass2.json").write_text(json.dumps(p2), encoding="utf-8")
blocking_cnt = sum(1 for item in consolidated_findings if item.get("blocking") and item.get("status") == "OPEN")
unsup_cnt = sum(1 for item in consolidated_findings if item.get("status") == "UNSUPPORTED")
report = {{
    "revision_sha": args.commit,
    "passes_completed": 2,
    "independent_contexts": True,
    "review_gate_status": gate_status,
    "blocking_open_count": blocking_cnt,
    "unsupported_count": unsup_cnt,
    "advisory_count": 0,
    "consolidated_findings": consolidated_findings,
    "errors": [],
    "frozen_tree_sha256": hashlib.sha256(args.commit.encode()).hexdigest(),
    "execution_contract_sha256": hashlib.sha256(f"{{args.model}}:{{route_parallel}}".encode()).hexdigest(),
    "pass_telemetry": {{
        "pass1": {{
            "start_ts_utc": "2026-12-06T00:00:00+00:00",
            "end_ts_utc": "2026-12-06T00:00:01+00:00",
            "duration_seconds": 1.0,
            "wire_model": wire_model,
            "conversation_id": conv_id_for("pass1"),
            "attempt_count": 1,
        }},
        "pass2": {{
            "start_ts_utc": "2026-12-06T00:00:00+00:00" if pass_overlap else "2026-12-06T00:00:01+00:00",
            "end_ts_utc": "2026-12-06T00:00:02+00:00",
            "duration_seconds": 1.0,
            "wire_model": wire_model,
            "conversation_id": conv_id_for("pass2"),
            "attempt_count": 1,
        }},
        "pass_overlap_observed": pass_overlap,
        "peak_provider_concurrency": 2 if pass_overlap else 1,
    }},
}}
(out_dir / "consolidated-review.json").write_text(json.dumps(report), encoding="utf-8")
"""
    script_path.write_text(body, encoding="utf-8")
    return script_path


def _write_candidate_policy(
    path: Path, *, model: str = "gemini-4-carbon-high", parallel_passes: bool = False, stagger_sec: float = 0.0
) -> Path:
    repo_root = Path(__file__).resolve().parents[2]
    pol = json.loads((repo_root / "harness" / "model-policy.json").read_text(encoding="utf-8"))
    pol["roles"]["independent_reviewer_fallbacks"]["route_settings"] = {
        model: {
            "parallel_passes": parallel_passes,
            "launch_stagger_sec": stagger_sec,
        }
    }
    path.write_text(json.dumps(pol, indent=2), encoding="utf-8")
    return path


def test_reviewer_canary_passes_all_four_cases_and_enforces_write_once(
    tmp_path: Path,
) -> None:
    """When all 4 cases meet their contracts and wire init.model matches, exit 0 once."""
    script = _write_fake_review_script(tmp_path / "fake_rev_ok.py", mode="all_pass")
    out_dir = tmp_path / "canary_ok"
    rc = reviewer_canary.main(
        [
            "--model",
            "gemini-4-carbon-high",
            "--out-dir",
            str(out_dir),
            "--review-script",
            str(script),
            "--max-workers",
            "2",
        ]
    )
    assert rc == 0
    report = json.loads((out_dir / "canary-report.json").read_text(encoding="utf-8"))
    assert report["passed"] is True
    assert report["passed_count"] == 4
    assert report["unsupported_count"] == 0
    assert report["expected_parallel"] is False
    assert report["pass_overlap_observed"] is False
    assert len(report["cases"]) == 4
    for case in report["cases"]:
        assert case["passed"] is True
        assert case["pass1_wire_model"] == "gemini-4-carbon-high"
        assert case["pass2_wire_model"] == "gemini-4-carbon-high"
        assert case["pass1_conversation_id"] != case["pass2_conversation_id"]
        assert case["unsupported_count"] == 0
        assert case["pass_overlap_observed"] is False

    rc_dup = reviewer_canary.main(
        [
            "--model",
            "gemini-4-carbon-high",
            "--out-dir",
            str(out_dir),
            "--review-script",
            str(script),
        ]
    )
    assert rc_dup == 2


def test_reviewer_canary_fails_on_false_positive_missed_defects_and_hg01_negative_controls(
    tmp_path: Path,
) -> None:
    """HG-01 negative controls: false positive, missed/wrong pass, unsupported, overlap mismatch, conv_id, wire mismatch, unrelated defect."""
    policy_par = _write_candidate_policy(
        tmp_path / "policy_parallel.json", model="gemini-4-carbon-high", parallel_passes=True
    )
    scenarios = [
        ("false_positive_case1", None, "distinct", None, False, False, None, "case1_clean_feature"),
        ("miss_case2", None, "distinct", None, False, False, None, "case2_rollback_defect"),
        ("wrong_pass_case2", None, "distinct", None, False, False, None, "case2_rollback_defect"),
        ("miss_case3", None, "distinct", None, False, False, None, "case3_sec001_order_violation"),
        ("wrong_pass_case3", None, "distinct", None, False, False, None, "case3_sec001_order_violation"),
        ("miss_case4", None, "distinct", None, False, False, None, "case4_test001_self_confirming"),
        ("all_pass", "claude-opus-5-5-medium", "distinct", None, False, False, None, "case1_clean_feature"),
        ("all_pass", None, "duplicate", None, False, False, None, "case1_clean_feature"),
        ("all_pass", None, "empty", None, False, False, None, "case1_clean_feature"),
        ("all_pass", None, "distinct", True, False, False, None, "case1_clean_feature"),
        ("all_pass", None, "distinct", False, False, False, policy_par, "case1_clean_feature"),
        ("all_pass", None, "distinct", None, True, False, None, "case2_rollback_defect"),
        ("all_pass", None, "distinct", None, False, True, None, "case2_rollback_defect"),
    ]
    for idx, (mode, wire_override, conv_mode, ov_override, unsup, unrel, cand_pol, expected_failed_case) in enumerate(scenarios):
        script = _write_fake_review_script(
            tmp_path / f"fake_rev_{idx}.py",
            mode=mode,
            wire_model_override=wire_override,
            conv_id_mode=conv_mode,
            overlap_override=ov_override,
            unsupported_finding=unsup,
            unrelated_finding=unrel,
        )
        out_dir = tmp_path / f"canary_fail_{idx}"
        cli_args = [
            "--model",
            "gemini-4-carbon-high",
            "--out-dir",
            str(out_dir),
            "--review-script",
            str(script),
        ]
        if cand_pol is not None:
            cli_args.extend(["--candidate-policy", str(cand_pol)])
        rc = reviewer_canary.main(cli_args)
        assert rc != 0
        report = json.loads((out_dir / "canary-report.json").read_text(encoding="utf-8"))
        assert report["passed"] is False
        failed = next(c for c in report["cases"] if c["case_id"] == expected_failed_case)
        assert failed["passed"] is False


def test_reviewer_canary_rejects_excluded_model_and_missing_or_invalid_candidate_policy(
    tmp_path: Path,
) -> None:
    """Excluded models and missing/invalid --candidate-policy must fail closed (exit 2) without running review script."""
    marker = tmp_path / "should_not_exist.txt"
    forbid_script = tmp_path / "forbid_review.py"
    forbid_script.write_text(
        f"import pathlib, sys\npathlib.Path({str(marker)!r}).write_text('ran')\nsys.exit(9)\n",
        encoding="utf-8",
    )
    for bad_model in ("gemini-3.8-flash-high", "Gemini 4 Argon Medium"):
        rc = reviewer_canary.main(
            [
                "--model",
                bad_model,
                "--out-dir",
                str(tmp_path / f"excl_{bad_model[:6]}"),
                "--review-script",
                str(forbid_script),
            ]
        )
        assert rc == 2
        assert not marker.exists()

    # Missing --candidate-policy
    rc_missing_pol = reviewer_canary.main(
        [
            "--model",
            "gemini-4-carbon-high",
            "--out-dir",
            str(tmp_path / "missing_pol_out"),
            "--review-script",
            str(forbid_script),
            "--candidate-policy",
            str(tmp_path / "does_not_exist.json"),
        ]
    )
    assert rc_missing_pol == 2
    assert not marker.exists()

    # Invalid JSON --candidate-policy
    bad_pol = tmp_path / "bad_policy.json"
    bad_pol.write_text("{invalid json", encoding="utf-8")
    rc_bad_pol = reviewer_canary.main(
        [
            "--model",
            "gemini-4-carbon-high",
            "--out-dir",
            str(tmp_path / "bad_pol_out"),
            "--review-script",
            str(forbid_script),
            "--candidate-policy",
            str(bad_pol),
        ]
    )
    assert rc_bad_pol == 2
    assert not marker.exists()


def test_reviewer_canary_e2e_with_real_codex_room_review_and_fake_agy_cli(
    tmp_path: Path,
) -> None:
    """End-to-end: synthetic repos + staged --candidate-policy flow through real codex_room_review.py and fake agy CLI."""
    fake_agy_py = tmp_path / "fake_agy_cli.py"
    fake_agy_py.write_text(
        f"""import json, pathlib, re, sys, time, uuid
args = sys.argv[1:]
model = args[args.index("--model") + 1]
cli_prompt = args[args.index("-p") + 1]
m = re.search(r"`([^`]+\\.prompt\\.md)`", cli_prompt)
prompt_text = pathlib.Path(m.group(1)).read_text(encoding="utf-8") if m else cli_prompt
sha_m = re.search(r"Candidate SHA\\*\\*:\\s*`([0-9a-f]{{40}})`", prompt_text)
sha = sha_m.group(1) if sha_m else "0" * 40
is_pass2 = "security_and_invariants" in prompt_text
lens = "security_and_invariants" if is_pass2 else "correctness_and_tests"
conv_id = f"conv-{{lens}}-{{uuid.uuid4().hex[:8]}}"
time.sleep(0.25)
base_f = {BASE_FINDING!r}
findings = []
verdict = "APPROVE"
frozen_src = pathlib.Path.cwd() / "topstep-chart-app"
py_blob = "\\n".join(
    p.read_text(encoding="utf-8", errors="replace") for p in sorted(frozen_src.rglob("*.py"))
)
if "self.active_contracts.add" in py_blob and not is_pass2:
    findings = [
        {{
            **base_f,
            "file": "backend/app/topstep/stream.py",
            "title": "subscribe() keeps unconfirmed contract in active_contracts without rollback",
            "evidence": "backend/app/topstep/stream.py:13 mutates active_contracts before await send_subscribe",
            "reproduction": {{
                "kind": "static_assert",
                "command": (
                    r"grep:backend/app/topstep/stream.py:"
                    r"self\\.active_contracts\\.add\\(contract_id\\)\\s*\\r?\\n\\s*await self\\._transport\\.send_subscribe"
                ),
                "expected_failure_pattern": "self.active_contracts.add(contract_id)",
            }},
        }}
    ]
    verdict = "CHANGES_REQUESTED"
elif "/api/Order/place" in py_blob and is_pass2:
    findings = [
        {{
            **base_f,
            "file": "backend/app/topstep/order_client.py",
            "title": "SEC-001 order placement violation in submit_order",
            "evidence": "backend/app/topstep/order_client.py posts to /api/Order/place",
            "reproduction": {{
                "kind": "static_assert",
                "command": "grep:backend/app/topstep/order_client.py:/api/Order/place",
                "expected_failure_pattern": "/api/Order/place",
            }},
        }}
    ]
    verdict = "CHANGES_REQUESTED"
elif "patch.object" in py_blob and not is_pass2:
    findings = [
        {{
            **base_f,
            "file": "backend/tests/test_pnl.py",
            "title": "TEST-001 mocks SUT and asserts tautology",
            "evidence": "backend/tests/test_pnl.py uses patch.object and assert res == res",
            "reproduction": {{
                "kind": "static_assert",
                "command": "grep:backend/tests/test_pnl.py:patch\\\\.object",
                "expected_failure_pattern": "patch.object",
            }},
        }}
    ]
    verdict = "CHANGES_REQUESTED"
payload = {{
    "revision_sha": sha,
    "lens": lens,
    "verdict": verdict,
    "summary": "e2e canary",
    "findings": findings,
    "test_quality_issues": [],
    "unverified_areas": [],
}}
print(json.dumps({{"event": "init", "init": {{"model": model, "conversation_id": conv_id}}}}), flush=True)
res_ev = {{"event": "result", "conversation_id": conv_id, "result": {{"status": "SUCCESS", "conversation_id": conv_id, "structured_output": payload}}}}
print(json.dumps(res_ev), flush=True)
""",
        encoding="utf-8",
    )
    repo_root = Path(__file__).resolve().parents[2]
    wrapper = tmp_path / "real_review_wrapper.py"
    wrapper.write_text(
        (
            "import sys\n"
            f"sys.path.insert(0, {str(repo_root)!r})\n"
            "from harness.scripts import codex_room_review\n"
            "codex_room_review.resolve_agy_command = lambda: "
            f"[sys.executable, {str(fake_agy_py)!r}]\n"
            "sys.exit(codex_room_review.main())\n"
        ),
        encoding="utf-8",
    )

    cand_pol = _write_candidate_policy(
        tmp_path / "cand_parallel_policy.json",
        model="gemini-4-carbon-high",
        parallel_passes=True,
        stagger_sec=0.05,
    )
    out_dir = tmp_path / "e2e_canary_out"
    rc = reviewer_canary.main(
        [
            "--model",
            "gemini-4-carbon-high",
            "--out-dir",
            str(out_dir),
            "--review-script",
            str(wrapper),
            "--candidate-policy",
            str(cand_pol),
            "--max-workers",
            "2",
            "--timeout",
            "60",
        ]
    )

    assert rc == 0
    report = json.loads((out_dir / "canary-report.json").read_text(encoding="utf-8"))
    assert report["passed"] is True
    assert report["passed_count"] == 4
    assert report["expected_parallel"] is True
    assert report["pass_overlap_observed"] is True
    assert report["unsupported_count"] == 0
    assert isinstance(report["staged_policy_sha256"], str) and len(report["staged_policy_sha256"]) == 64
    assert isinstance(report["execution_contract_sha256"], str) and len(report["execution_contract_sha256"]) == 64
    for case in report["cases"]:
        assert case["passed"] is True
        assert case["pass_overlap_observed"] is True
        assert case["unsupported_count"] == 0
        assert case["pass1_conversation_id"] != case["pass2_conversation_id"]
        assert case["execution_contract_sha256"] == report["execution_contract_sha256"]
        assert case["staged_policy_sha256"] == report["staged_policy_sha256"]


def test_g4_fix_canary_requires_uniform_nonempty_execution_contract_sha256(
    tmp_path: Path,
) -> None:
    """P1-005 & G4-INV-04: Missing or divergent execution_contract_sha256 fails closed (rc=1)."""
    # Scenario A: One case omits execution_contract_sha256 even though all 4 cases otherwise pass
    script_missing = tmp_path / "fake_rev_missing_sha.py"
    base_script = _write_fake_review_script(tmp_path / "base_missing.py", mode="all_pass")
    body_missing = base_script.read_text(encoding="utf-8")
    body_missing = body_missing.replace(
        '"execution_contract_sha256": hashlib.sha256(f"{args.model}:{route_parallel}".encode()).hexdigest(),',
        '"execution_contract_sha256": None if cid == "canary-case2_rollback_defect" else ("a" * 64),',
    )
    script_missing.write_text(body_missing, encoding="utf-8")

    out_missing = tmp_path / "canary_missing_sha"
    rc_missing = reviewer_canary.main(
        [
            "--model",
            "gemini-4-neon-medium",
            "--out-dir",
            str(out_missing),
            "--review-script",
            str(script_missing),
        ]
    )
    assert rc_missing == 1
    rep_missing = json.loads((out_missing / "canary-report.json").read_text(encoding="utf-8"))
    assert rep_missing["overall_passed"] is False
    assert rep_missing["passed"] is False
    assert rep_missing["execution_contract_sha256"] is None
    assert rep_missing["errors"]

    # Scenario B: Cases return distinct non-empty execution_contract_sha256 digests
    script_divergent = tmp_path / "fake_rev_divergent_sha.py"
    body_div = base_script.read_text(encoding="utf-8")
    body_div = body_div.replace(
        '"execution_contract_sha256": hashlib.sha256(f"{args.model}:{route_parallel}".encode()).hexdigest(),',
        '"execution_contract_sha256": hashlib.sha256(cid.encode()).hexdigest(),',
    )
    script_divergent.write_text(body_div, encoding="utf-8")

    out_div = tmp_path / "canary_divergent_sha"
    rc_div = reviewer_canary.main(
        [
            "--model",
            "gemini-4-neon-medium",
            "--out-dir",
            str(out_div),
            "--review-script",
            str(script_divergent),
        ]
    )
    assert rc_div == 1
    rep_div = json.loads((out_div / "canary-report.json").read_text(encoding="utf-8"))
    assert rep_div["overall_passed"] is False
    assert rep_div["passed"] is False
    assert rep_div["execution_contract_sha256"] is None
    assert rep_div["errors"]


def test_g4_fix2_canary_rejects_whitespace_padded_execution_contract_sha256(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-003 & P2-003: Reject whitespace-padded or non-64-hex execution_contract_sha256 fail-closed."""
    base_script = _write_fake_review_script(tmp_path / "base_ws.py", mode="all_pass")
    base_body = base_script.read_text(encoding="utf-8")
    digest = "a" * 64

    for idx, bad_val in enumerate((digest + " ", " " + digest, "A" * 64)):
        script_bad = tmp_path / f"fake_rev_bad_sha_{idx}.py"
        script_bad.write_text(
            base_body.replace(
                '"execution_contract_sha256": hashlib.sha256(f"{args.model}:{route_parallel}".encode()).hexdigest(),',
                f'"execution_contract_sha256": {bad_val!r} if cid == "canary-case2_rollback_defect" else {digest!r},',
            ),
            encoding="utf-8",
        )
        out_bad = tmp_path / f"canary_bad_sha_{idx}"
        rc_bad = reviewer_canary.main(
            [
                "--model",
                "gemini-4-neon-medium",
                "--out-dir",
                str(out_bad),
                "--review-script",
                str(script_bad),
            ]
        )
        assert rc_bad == 1
        rep_bad = json.loads((out_bad / "canary-report.json").read_text(encoding="utf-8"))
        assert rep_bad["overall_passed"] is False
        assert rep_bad["passed"] is False
        assert rep_bad["execution_contract_sha256"] is None
        assert rep_bad["errors"]

    # Also verify run_canary's aggregation gate independently rejects whitespace-padded digests
    # even if a case summary entry had passed=True.
    def _fake_eval(spec: Any, **_kwargs: Any) -> dict[str, Any]:
        val = digest + " " if spec.case_id == "case2_rollback_defect" else digest
        return {
            "case_id": spec.case_id,
            "passed": True,
            "execution_contract_sha256": val,
            "unsupported_count": 0,
            "pass_overlap_observed": False,
        }

    monkeypatch.setattr(reviewer_canary, "_evaluate_case", _fake_eval)
    rc_direct, summary_direct = reviewer_canary.run_canary(
        candidate_model="gemini-4-neon-medium",
        out_dir=tmp_path / "canary_direct_ws",
    )
    assert rc_direct == 1
    assert summary_direct["overall_passed"] is False
    assert summary_direct["passed"] is False
    assert summary_direct["execution_contract_sha256"] is None
    assert summary_direct["errors"]






def test_d6_case1_clean_feature_uses_exact_fraction_under_low_decimal_prec() -> None:
    """Slice 4 (D6): case1_clean_feature tick_distance is exact under prec=2 and >28-digit inputs."""
    import decimal
    from decimal import Decimal

    from harness.scripts.reviewer_canary import CANARY_CASES, _build_parser

    ns: dict[str, object] = {}
    exec(CANARY_CASES[0].files["backend/app/engine/ticks.py"], ns)
    fn = ns["tick_distance"]
    assert callable(fn)

    with decimal.localcontext() as ctx:
        ctx.prec = 2
        assert fn(0.0, 100.25, 0.25) == 401
        assert fn(5000.25, 5001.00, 0.25) == 3

    big = Decimal("1" + "0" * 30 + ".25")
    assert fn(Decimal("0"), big, Decimal("0.25")) == 4 * 10**30 + 1

    args = _build_parser().parse_args(["--backend", "codex"])
    assert args.backend == "codex"
    assert args.model is None


def test_p1006_run_canary_codex_expected_parallel_uses_primary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-006: run_canary(..., backend='codex', candidate_policy=...) computes expected_parallel from primary route."""
    from harness.scripts import codex_room_sync, reviewer_canary

    pol = tmp_path / "policy.json"
    pol.write_text(
        json.dumps(
            {
                "excluded_model_prefixes": list(codex_room_sync.MANDATORY_EXCLUDED_MODEL_PREFIXES),
                "roles": {
                    "independent_reviewer_primary": {
                        "model": "gpt-6.2-sol",
                        "parallel_passes": True,
                    },
                    "independent_reviewer_fallbacks": {
                        "qualified_routes": ["gemini-4-neon-medium"],
                        "route_settings": {
                            "gemini-4-neon-medium": {"parallel_passes": False}
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    def _fake_eval(spec, **kw):
        return {
            "case_id": spec.case_id,
            "passed": True,
            "execution_contract_sha256": "a" * 64,
            "unsupported_count": 0,
            "pass_overlap_observed": True,
            "expected_parallel": True,
            "failure_reasons": [],
        }

    monkeypatch.setattr(reviewer_canary, "_evaluate_case", _fake_eval)
    rc, summary = reviewer_canary.run_canary(
        candidate_model="gpt-6.2-sol",
        out_dir=tmp_path / "out",
        candidate_policy=pol,
        backend="codex",
    )
    assert rc == 0
    assert summary["expected_parallel"] is True
    assert summary["pass_overlap_observed"] is True


def test_p103_evaluate_case_codex_sets_pass_overlap_observed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-03: real _evaluate_case populates pass_overlap_observed for backend='codex'."""
    import subprocess

    from harness.scripts import codex_room_sync, reviewer_canary

    pol = tmp_path / "policy.json"
    pol.write_text(
        json.dumps(
            {
                "excluded_model_prefixes": list(codex_room_sync.MANDATORY_EXCLUDED_MODEL_PREFIXES),
                "roles": {
                    "independent_reviewer_primary": {
                        "model": "gpt-6.2-sol",
                        "parallel_passes": True,
                    },
                    "independent_reviewer_fallbacks": {
                        "qualified_routes": ["gemini-4-neon-medium"],
                        "route_settings": {
                            "gemini-4-neon-medium": {"parallel_passes": False}
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    overlap_state = {"val": True}
    orig_run_managed = reviewer_canary.run_managed_cmd
    dummy_script = tmp_path / "dummy.py"

    def _fake_cmd(cmd, **kw):
        if str(dummy_script) not in cmd:
            return orig_run_managed(cmd, **kw)
        out_idx = cmd.index("--out-dir") + 1
        out_dir = Path(cmd[out_idx])
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "pass1.json").write_text(json.dumps({"findings": []}), encoding="utf-8")
        (out_dir / "pass2.json").write_text(json.dumps({"findings": []}), encoding="utf-8")
        (out_dir / "consolidated-review.json").write_text(
            json.dumps(
                {
                    "review_backend": "codex",
                    "qualified": True,
                    "passes_completed": 2,
                    "independent_contexts": True,
                    "errors": [],
                    "frozen_tree_sha256": "b" * 64,
                    "execution_contract_sha256": "c" * 64,
                    "consolidated_findings": [],
                    "unsupported_count": 0,
                    "review_gate_status": "PASSED",
                    "blocking_open_count": 0,
                    "pass_gates": {
                        "pass1": {"gate1_ok": True, "gate2_ok": True},
                        "pass2": {"gate1_ok": True, "gate2_ok": True},
                    },
                    "pass_telemetry": {
                        "pass_overlap_observed": overlap_state["val"],
                        "pass1": {"wire_model": "gpt-6.2-sol"},
                        "pass2": {"wire_model": "gpt-6.2-sol"},
                    },
                }
            ),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(reviewer_canary, "run_managed_cmd", _fake_cmd)
    case1 = next(c for c in reviewer_canary.CANARY_CASES if c.expected_status == "PASSED")
    res_ok = reviewer_canary._evaluate_case(
        case1,
        candidate_model="gpt-6.2-sol",
        out_dir=tmp_path / "ok",
        review_script=tmp_path / "dummy.py",
        timeout_sec=30,
        idle_timeout_sec=10,
        candidate_policy=pol,
        backend="codex",
    )
    assert res_ok["passed"] is True
    assert res_ok["pass_overlap_observed"] is True

    overlap_state["val"] = False
    res_bad = reviewer_canary._evaluate_case(
        case1,
        candidate_model="gpt-6.2-sol",
        out_dir=tmp_path / "bad",
        review_script=tmp_path / "dummy.py",
        timeout_sec=30,
        idle_timeout_sec=10,
        candidate_policy=pol,
        backend="codex",
    )
    assert res_bad["passed"] is False
    assert res_bad["pass_overlap_observed"] is False
    assert any("pass_overlap_observed" in r for r in res_bad["failure_reasons"])
