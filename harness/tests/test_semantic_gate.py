"""Offline Phase 1 test suite (V-01 & V-02) for Typed Probabilistic Semantic Gate.

Covers all discriminating fixtures:
  F1, F2, F3a, F3b, F4, F5, F6, F7, F8, F9, F10, F11,
  F12a, F12b, F12c, F12d, F13, F14a, F14b, F14c, F14d-1, F14d-2,
  all 4 eligibility sets ({}, {HIGH}, {LOW}, {HIGH, LOW}),
  and real Windows NTFS os.link atomic no-overwrite semantics.

Zero real network/API calls are performed.
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from harness.scripts import provision_paid_binding as ppb
from harness.scripts import semantic_gate as sg
from harness.scripts import semantic_gate_report as sgr

REPO_ROOT = Path(__file__).resolve().parents[2]
REAL_RUBRIC_PATH = REPO_ROOT / "harness" / "semantic_gate_rubric_v1.json"
REAL_MANIFEST_PATH = REPO_ROOT / "harness" / "tests" / "fixtures" / "synthetic_smoke_manifest.json"
REAL_EVAL_PATH = REPO_ROOT / "harness" / "tests" / "fixtures" / "semantic_gate_eval.json"


def _make_valid_policy_block(
    manifest_path: Path,
    *,
    mode: str = "advisory_with_fallback",
    outbound_data_policy: str = "synthetic_only",
    provider_wall_deadline_sec: float = 8.0,
    teardown_margin_sec: float = 2.0,
    half_open_lease_sec: float = 15.0,
) -> dict[str, Any]:
    return {
        "mode": mode,
        "outbound_data_policy": outbound_data_policy,
        "model": "gemini-decision-1",
        "criteria_version": "1.0.0",
        "thresholds_version": "1.0.0-hypothesis",
        "deployment_binding_id": "topstep-paid-prepay-v1",
        "synthetic_manifest_path": str(manifest_path),
        "synthetic_manifest_sha256": sg.sha256_bytes(
            manifest_path.read_bytes().replace(b"\r\n", b"\n")
        ),
        "provider_wall_deadline_sec": provider_wall_deadline_sec,
        "teardown_margin_sec": teardown_margin_sec,
        "half_open_lease_sec": half_open_lease_sec,
        "cooldown_sec_402": 600.0,
        "cooldown_sec_429": 600.0,
        "cooldown_sec_5xx": 120.0,
        "thresholds": {
            "max_prop_firm_risk_prob": 0.20,
            "min_escalate_choice_confidence": 0.50,
            "replan_complexity_threshold": 2.5,
            "ambiguous_confidence_floor": 0.75,
            "min_confidence_for_low_peer": 0.85,
            "max_complexity_for_low_peer": 1.0,
            "max_semantic_risk_for_low_peer": 0.30,
        },
    }


def _write_temp_policy(tmp_path: Path, semantic_block: Any) -> Path:
    policy_path = tmp_path / "harness" / "model-policy.json"
    policy_path.parent.mkdir(parents=True, exist_ok=True)
    full = {
        "schema_version": "3.0.0",
        "roles": {
            "semantic_gate": semantic_block,
        },
    }
    policy_path.write_text(json.dumps(full, indent=2), encoding="utf-8")
    return policy_path


def _write_temp_readiness(
    tmp_path: Path,
    *,
    task_id: str = "T-SEM-01",
    packet_version: int = 1,
    status: str = "VALID",
    policy_sha256: str | None = None,
    eligible_peer_models: list[str] | None = None,
    filename: str = "readiness.json",
) -> Path:
    rpath = tmp_path / "harness" / "runs" / task_id / f"v{packet_version}" / filename
    rpath.parent.mkdir(parents=True, exist_ok=True)
    default_pol = tmp_path / "harness" / "model-policy.json"
    resolved_pol_sha = (
        policy_sha256
        if policy_sha256 is not None
        else (sg.sha256_file(default_pol) if default_pol.is_file() else "a" * 64)
    )
    payload = {
        "root_task_id": task_id,
        "task_id": task_id,
        "packet_version": packet_version,
        "base_sha": "f4a09d8a99b985526488c016bbd6997acca362b2",
        "packet_sha256": "b" * 64,
        "policy_sha256": resolved_pol_sha,
        "status": status,
        "eligible_peer_models": (
            eligible_peer_models
            if eligible_peer_models is not None
            else [sg.HIGH_MODEL, sg.LOW_MODEL]
        ),
    }
    rpath.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return rpath


def _make_provider_json(
    *,
    p_pf: float = 0.05,
    p_pers: float = 0.05,
    p_conc: float = 0.05,
    p_cal: float = 0.05,
    choice_probs: dict[str, float] | None = None,
    wire_choice: str | None = None,
    choice_conf: float | None = None,
    score_probs: dict[str, float] | None = None,
    wire_score: float | None = None,
    score_conf: float | None = None,
    in_tokens: Any = 128,
    out_tokens: Any = 0,
) -> str:
    c_probs = choice_probs or {
        "escalate_human": 0.02,
        "hydrogen_high": 0.05,
        "hydrogen_low": 0.90,
        "replan": 0.03,
    }
    max_c = max(c_probs.values())
    w_choice = wire_choice or min(k for k, v in c_probs.items() if v == max_c)
    c_tot = sum(c_probs.values())
    w_c_conf = choice_conf if choice_conf is not None else (c_probs[w_choice] / c_tot)

    s_probs = score_probs or {"0": 0.70, "1": 0.25, "2": 0.05, "3": 0.0}
    s_tot = sum(s_probs.values())
    exp_score = sum(int(k) * (v / s_tot) for k, v in s_probs.items())
    w_score = wire_score if wire_score is not None else exp_score
    w_s_conf = score_conf if score_conf is not None else (max(s_probs.values()) / s_tot)

    body = {
        "answers": {
            "prop_firm_risk": {
                "type": "noul",
                "noul": p_pf,
                "confidence": max(p_pf, 1.0 - p_pf),
            },
            "semantic_risk_persistence": {
                "type": "noul",
                "noul": p_pers,
                "confidence": max(p_pers, 1.0 - p_pers),
            },
            "semantic_risk_concurrency": {
                "type": "noul",
                "noul": p_conc,
                "confidence": max(p_conc, 1.0 - p_conc),
            },
            "semantic_risk_calendar": {
                "type": "noul",
                "noul": p_cal,
                "confidence": max(p_cal, 1.0 - p_cal),
            },
            "expert_route": {
                "type": "choice",
                "choice": w_choice,
                "confidence": w_c_conf,
                "probabilities": c_probs,
            },
            "complexity_tier": {
                "type": "score",
                "score": w_score,
                "confidence": w_s_conf,
                "probabilities": s_probs,
                "legend": {
                    "0": "T0",
                    "1": "T1",
                    "2": "T2",
                    "3": "T3",
                },
            },
        },
        "usage": {
            "total_input_tokens": in_tokens,
            "total_output_tokens": out_tokens,
        },
    }
    return json.dumps(body)


def _mock_httpx_client(status_code: int, body_text: str, counter: dict[str, int]) -> httpx.Client:
    def _handler(request: httpx.Request) -> httpx.Response:
        counter["calls"] += 1
        return httpx.Response(
            status_code,
            text=body_text,
            headers={"content-type": "application/json"},
            request=request,
        )

    return httpx.Client(transport=httpx.MockTransport(_handler))


# ---------------------------------------------------------------------------
# F1, F2, F3a, F3b, F4, F5 — Observer Isolation, Launch Trigger & Loss Sink
# ---------------------------------------------------------------------------


def test_f1_malformed_policy_records_loss_and_preserves_baseline(tmp_path: Path) -> None:
    bad_policy = _make_valid_policy_block(REAL_MANIFEST_PATH)
    bad_policy["mode"] = "enforced_with_fallback"  # Forbidden in Phase 1
    policy_path = _write_temp_policy(tmp_path, bad_policy)
    state_dir = tmp_path / "state"

    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res.artifact["status"] == "DEGRADED_FALLBACK"
    assert res.artifact["fallback_reason"] == "semantic_policy_invalid"
    assert res.telemetry_loss_recorded is True
    loss_file = state_dir / "telemetry-loss.jsonl"
    assert loss_file.is_file()
    lines = loss_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    rec = json.loads(lines[0])
    assert rec["loss_reason"] == "semantic_policy_invalid"


def test_f2_invalid_readiness_never_calls_provider(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    readiness_path = _write_temp_readiness(tmp_path, status="BLOCKED_BRIEF")
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert counter["calls"] == 0
    assert res.artifact["status"] == "SKIPPED_EGRESS_POLICY"
    assert res.artifact["fallback_reason"] == "readiness_not_valid"


def test_f3a_preflight_approval_only_emits_zero_shadow_unseen_observations(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    readiness_path = _write_temp_readiness(tmp_path, status="VALID")
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        observation_stage="preflight_approval_only",
        dispatch_attempt_id="att-001",
        worker_handle="peer-1",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res.observation is None
    assert res.observation_path is None
    obs_dir = tmp_path / "harness" / "runs" / "T-SEM-01" / "v1" / "observations"
    assert not obs_dir.exists()


def test_f3b_two_attempts_share_one_provider_result_with_distinct_observations(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    readiness_path = _write_temp_readiness(tmp_path, status="VALID")
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    res1 = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        dispatch_attempt_id="att-001",
        worker_handle="peer-alpha",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    res2 = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        dispatch_attempt_id="att-002",
        worker_handle="peer-beta",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert counter["calls"] == 1
    assert res1.replayed is False
    assert res2.replayed is True
    assert res1.artifact_path == res2.artifact_path
    assert "dispatch_attempt_id" not in res1.artifact
    assert "worker_handle" not in res1.artifact
    assert res1.observation is not None and res2.observation is not None
    assert res1.observation["exposure_cohort"] == "shadow_unseen"
    assert res2.observation["exposure_cohort"] == "shadow_unseen"
    assert res1.observation["replayed"] is False
    assert res2.observation["replayed"] is True
    assert res1.observation_path != res2.observation_path
    assert res1.observation["result_sha256"] == res2.observation["result_sha256"]


def test_f4_pre_choice_invocation_stamps_human_visible(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    readiness_path = _write_temp_readiness(tmp_path, status="VALID")
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=False,
        dispatch_attempt_id="manual-001",
        worker_handle="operator-manual",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res.observation is not None
    assert res.observation["exposure_cohort"] == "human_visible"


def test_f5_unwritable_artifact_and_loss_sink_emits_stderr_warning(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    # Block telemetry-loss.jsonl specifically with a directory so appending fails with OSError
    (state_dir / "telemetry-loss.jsonl").mkdir()

    def _failing_writer(_final: Path, _payload: dict[str, Any]) -> tuple[bool, Path]:
        raise PermissionError("simulated unwritable artifact dir")

    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)
    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        publish_writer=_failing_writer,
        env={"GEMINI_API_KEY": "test-key"},
    )
    captured = capsys.readouterr()
    assert res.loss_sink_unverified is True
    assert sg.LOSS_SINK_UNAVAILABLE_CODE in captured.err
    assert any(sg.LOSS_SINK_UNAVAILABLE_CODE in w for w in res.stderr_warnings)


# ---------------------------------------------------------------------------
# F6, F7, F8 — Wire Exact-Tie vs. Local Near-Tie, Duplicate Keys, Bool Usage
# ---------------------------------------------------------------------------


def test_f6_unequal_near_tie_wire_passes_and_routes_row4(tmp_path: Path) -> None:
    raw = _make_provider_json(
        p_pf=0.05,
        choice_probs={
            "escalate_human": 0.10,
            "hydrogen_high": 0.39996,
            "hydrogen_low": 0.10,
            "replan": 0.40004,
        },
        wire_choice="replan",
        choice_conf=0.40004,
        score_probs={"0": 0.40, "1": 0.50, "2": 0.10, "3": 0.0},
    )
    dec = sg.parse_and_validate_provider_response(raw)
    assert dec.wire_choice == "replan"
    assert dec.local_choice == "replan"
    assert abs(dec.c_route - 0.40004) < 1e-6

    policy = sg.validate_semantic_gate_policy(_make_valid_policy_block(REAL_MANIFEST_PATH))
    action, model, row = sg.route_semantic_decisions(
        dec, {sg.HIGH_MODEL, sg.LOW_MODEL}, policy.thresholds
    )
    assert row == 4
    assert action == "DISPATCH_PEER_HYDROGEN_HIGH"
    assert model == sg.HIGH_MODEL


def test_f7_exact_tie_alphabetical_wire_vs_conservative_local() -> None:
    # Exact tie 0.40 vs 0.40: Google alphabetical winner is "hydrogen_high"
    raw_ok = _make_provider_json(
        choice_probs={
            "escalate_human": 0.10,
            "hydrogen_high": 0.40,
            "hydrogen_low": 0.10,
            "replan": 0.40,
        },
        wire_choice="hydrogen_high",
        choice_conf=0.40,
    )
    dec = sg.parse_and_validate_provider_response(raw_ok)
    assert dec.wire_choice == "hydrogen_high"
    assert dec.local_choice == "replan"  # Conservative precedence beats hydrogen_high
    assert abs(dec.c_route - 0.40) < 1e-9

    # Same exact tie with wire_choice="replan" violates Google alphabetical rule -> rejected
    raw_bad = _make_provider_json(
        choice_probs={
            "escalate_human": 0.10,
            "hydrogen_high": 0.40,
            "hydrogen_low": 0.10,
            "replan": 0.40,
        },
        wire_choice="replan",
        choice_conf=0.40,
    )
    with pytest.raises(sg.ProviderResponseValidationError, match="alphabetical"):
        sg.parse_and_validate_provider_response(raw_bad)


def test_f8_duplicate_json_key_and_bool_usage_rejected(tmp_path: Path) -> None:
    valid_text = _make_provider_json()
    dup_text = valid_text.replace('"noul": 0.05', '"noul": 0.05, "noul": 0.99', 1)
    with pytest.raises(sg.ProviderResponseValidationError, match="Duplicate JSON key"):
        sg.parse_and_validate_provider_response(dup_text)

    bool_usage_text = _make_provider_json(out_tokens=False)
    with pytest.raises(sg.ProviderResponseValidationError, match="strict int"):
        sg.parse_and_validate_provider_response(bool_usage_text)

    # Verify end-to-end INVALID_PROVIDER_RESPONSE nullability
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    counter = {"calls": 0}
    client = _mock_httpx_client(200, bool_usage_text, counter)
    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res.artifact["status"] == "INVALID_PROVIDER_RESPONSE"
    assert res.artifact["decisions"] is None
    assert res.artifact["recommended_action"] is None
    assert res.artifact["recommended_peer_model"] is None


# ---------------------------------------------------------------------------
# F9 — HTTP Status Precedence, Single-Attempt 429 & SDK Lazy-Import Fallback
# ---------------------------------------------------------------------------


def test_f9_modeled_429_single_attempt_and_cooldown(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    counter = {"calls": 0}
    client = _mock_httpx_client(429, json.dumps({"error": {"message": "quota"}}), counter)
    state_dir = tmp_path / "state"
    now = [1000.0]

    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        wall_clock=lambda: now[0],
        env={"GEMINI_API_KEY": "test-key-429"},
    )
    assert counter["calls"] == 1
    assert res.artifact["status"] == "DEGRADED_FALLBACK"
    assert res.artifact["fallback_reason"] == "quota_exhausted_429"
    assert res.artifact["http_status"] == 429

    # Subsequent call on a DIFFERENT case within 600s hits cooldown_active with 0 HTTP calls
    res2 = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_ambiguous_replan",
        httpx_client=client,
        wall_clock=lambda: now[0] + 10.0,
        env={"GEMINI_API_KEY": "test-key-429"},
    )
    assert counter["calls"] == 1
    assert res2.artifact["fallback_reason"] == "cooldown_active"


def test_http_status_precedence_and_sdk_not_installed(tmp_path: Path) -> None:
    policy = sg.validate_semantic_gate_policy(_make_valid_policy_block(REAL_MANIFEST_PATH))
    assert sg.classify_http_status(402, policy) == ("credits_depleted_402", 600.0)
    assert sg.classify_http_status(429, policy) == ("quota_exhausted_429", 600.0)
    assert sg.classify_http_status(401, policy) == ("auth_or_permission_4xx", 600.0)
    assert sg.classify_http_status(403, policy) == ("auth_or_permission_4xx", 600.0)
    assert sg.classify_http_status(400, policy) == ("client_error_4xx", 0.0)
    assert sg.classify_http_status(503, policy) == ("upstream_5xx", 120.0)
    assert sg.classify_http_status(302, policy) == ("unexpected_http_status", 0.0)

    def _missing_sdk() -> tuple[Any, Any, Any]:
        raise ImportError("No module named 'google.genai'")

    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        sdk_importer=_missing_sdk,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res.artifact["status"] == "DEGRADED_FALLBACK"
    assert res.artifact["fallback_reason"] == "sdk_not_installed"


# ---------------------------------------------------------------------------
# F10 — Real Packet Mislabeled Synthetic Blocked with Zero Calls
# ---------------------------------------------------------------------------


def test_f10_real_packet_mislabeled_synthetic_zero_network_calls(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    fake_packet = tmp_path / "harness" / "runs" / "T-REAL" / "packet.md"
    fake_packet.parent.mkdir(parents=True, exist_ok=True)
    fake_packet.write_text("# Real secret packet", encoding="utf-8")

    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)
    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        packet_path=fake_packet,
        input_class="synthetic",
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert counter["calls"] == 0
    assert res.artifact["status"] == "SKIPPED_EGRESS_POLICY"
    assert res.artifact["fallback_reason"] == "synthetic_only_egress_policy"


# ---------------------------------------------------------------------------
# F11 & F14c — Half-Open Lease Policy Validation & Expired-Owner Token Race
# ---------------------------------------------------------------------------


def test_f11_and_f14c_lease_policy_validation_and_expired_owner_race(tmp_path: Path) -> None:
    # F14c: 12.0 < 8.0 + 2.0 + 5.0 (15.0) must be rejected
    bad_lease = _make_valid_policy_block(
        REAL_MANIFEST_PATH,
        provider_wall_deadline_sec=8.0,
        teardown_margin_sec=2.0,
        half_open_lease_sec=12.0,
    )
    with pytest.raises(sg.SemanticPolicyError, match="half_open_lease_sec"):
        sg.validate_semantic_gate_policy(bad_lease)

    # F11: legacy timeout_sec key rejected as unknown
    legacy = _make_valid_policy_block(REAL_MANIFEST_PATH)
    legacy["timeout_sec"] = 20.0
    with pytest.raises(sg.SemanticPolicyError, match="Unknown keys"):
        sg.validate_semantic_gate_policy(legacy)

    # Mock-clock expired-owner token race
    policy = sg.validate_semantic_gate_policy(_make_valid_policy_block(REAL_MANIFEST_PATH))
    now = [2000.0]
    mgr = sg.CooldownManager(
        state_dir=tmp_path / "state",
        repo_root=tmp_path,
        provider=sg.PROVIDER_NAME,
        model=policy.model,
        key_fingerprint="abcdef123456",
        clock=lambda: now[0],
    )
    allowed1, token1 = mgr.try_acquire_call_slot(policy)
    assert allowed1 is True and token1 is not None

    # Concurrent caller while lease is active -> blocked
    allowed_mid, token_mid = mgr.try_acquire_call_slot(policy)
    assert allowed_mid is False and token_mid is None

    # Advance mock clock past half_open_lease_sec (15.0s); Probe 2 acquires new lease token
    now[0] += 16.0
    allowed2, token2 = mgr.try_acquire_call_slot(policy)
    assert allowed2 is True and token2 is not None and token2 != token1

    # Probe 1 wakes up late and attempts to write a 600s cooldown -> MUST BE IGNORED
    committed1 = mgr.release_call_slot(
        lease_owner_token=token1, cooldown_sec=600.0, reason="quota_exhausted_429"
    )
    assert committed1 is False

    # Probe 2 succeeds and clears cooldown cleanly
    committed2 = mgr.release_call_slot(lease_owner_token=token2, cooldown_sec=0.0, reason=None)
    assert committed2 is True


# ---------------------------------------------------------------------------
# F12a, F12b, F12c, F12d & Real Windows NTFS os.link Atomic No-Overwrite
# ---------------------------------------------------------------------------


def test_f12a_f12b_f12c_f12d_and_ntfs_os_link_race(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    readiness_path = _write_temp_readiness(tmp_path, status="VALID")
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    # F12c: Standalone synthetic smoke run (no packet/readiness)
    standalone = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert standalone.artifact_path is not None
    assert "_synthetic" in standalone.artifact_path.parts
    assert standalone.artifact["identity"]["root_task_id"] == "synthetic"
    assert standalone.artifact["identity"]["packet_version"] == 0
    assert counter["calls"] == 1

    # F12a: Re-run identical standalone case -> immutable replay, 0 additional calls
    replay = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert replay.replayed is True
    assert replay.artifact_path == standalone.artifact_path
    assert counter["calls"] == 1

    # F12b: Distinct cases A and B in same task epoch map to distinct canonical paths
    res_a = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    res_b = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_ambiguous_replan",
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res_a.artifact_path != res_b.artifact_path
    assert res_b.replayed is False
    assert counter["calls"] == 3

    # Real Windows NTFS os.link no-overwrite & concurrent initial publish race (F12b)
    race_target = tmp_path / "ntfs_race.json"
    won1, _ = sg.atomic_link_publish(race_target, {"v": 1})
    won2, _ = sg.atomic_link_publish(race_target, {"v": 2})
    assert won1 is True
    assert won2 is False
    assert json.loads(race_target.read_text(encoding="utf-8")) == {"v": 1}

    # Simulated concurrent loser returning replayed=True, lost_publish_race=True
    winner_payload = res_a.artifact

    def _loser_writer(final_path: Path, _art: dict[str, Any]) -> tuple[bool, Path]:
        # Simulate another worker winning os.link just before us
        sg.atomic_link_publish(final_path, winner_payload)
        return (False, final_path)

    # Remove res_a file so run_semantic_gate thinks it's an initial attempt, then loses race
    assert res_a.artifact_path is not None
    res_a.artifact_path.unlink()
    loser_res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        httpx_client=client,
        publish_writer=_loser_writer,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert loser_res.replayed is True
    assert loser_res.lost_publish_race is True

    # F12d: Corrupt JSON at canonical target -> zero overwrite + artifact_collision_or_corrupt
    assert res_b.artifact_path is not None
    res_b.artifact_path.write_text("{corrupt-json", encoding="utf-8")
    corrupt_res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_ambiguous_replan",
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert corrupt_res.artifact["fallback_reason"] == "artifact_collision_or_corrupt"
    assert corrupt_res.telemetry_loss_recorded is True
    assert res_b.artifact_path.read_text(encoding="utf-8") == "{corrupt-json"


# ---------------------------------------------------------------------------
# F13 — Policy Transition & Kill-Switch (DR-NEW-001)
# ---------------------------------------------------------------------------


def test_f13_kill_switch_preserves_policy_hash_and_skips_calls(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    sha_before = sg.sha256_file(policy_path)
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        env={
            "GEMINI_API_KEY": "test-key",
            sg.DISABLE_ENV_VAR: "1",
        },
    )
    assert counter["calls"] == 0
    assert res.artifact["status"] == "SKIPPED_DISABLED"
    assert sg.sha256_file(policy_path) == sha_before


# ---------------------------------------------------------------------------
# F14a, F14b, F14d-1, F14d-2 — Unified Wall-Clock Supervisor & Commit Point
# ---------------------------------------------------------------------------


def test_f14a_zero_budget_aborts_with_zero_transport_calls(tmp_path: Path) -> None:
    policy = sg.validate_semantic_gate_policy(_make_valid_policy_block(REAL_MANIFEST_PATH))
    questions, _ = sg.load_rubric(REAL_RUBRIC_PATH)
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    outcome = sg.call_gemini_decision_provider(
        api_key="test-key",
        policy=policy,
        questions=questions,
        payload="<packet_data>test</packet_data>",
        t_deadline=100.0,
        mono_clock=lambda: 100.5,  # remaining = -0.5 <= 0.0
        httpx_client=client,
    )
    assert counter["calls"] == 0
    assert outcome.status == "DEGRADED_FALLBACK"
    assert outcome.fallback_reason == "deadline_exhausted_before_call"


def test_f14b_and_f14d1_slow_chunked_worker_terminated_and_fallback_published(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(
        tmp_path,
        _make_valid_policy_block(
            REAL_MANIFEST_PATH,
            provider_wall_deadline_sec=0.15,
            teardown_margin_sec=1.0,
            half_open_lease_sec=10.0,
        ),
    )

    def _slow_streaming_worker(cancel_event: threading.Event) -> sg.ProviderCallOutcome:
        # Simulates slow chunked arrival exceeding provider_wall_deadline_sec
        cancel_event.wait(timeout=2.0)
        return sg.ProviderCallOutcome(status="HTTP_200", raw_text=_make_provider_json())

    t0 = time.monotonic()
    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        worker_override=_slow_streaming_worker,
        env={"GEMINI_API_KEY": "test-key"},
    )
    elapsed = time.monotonic() - t0
    assert elapsed < 1.15
    assert res.artifact["status"] == "DEGRADED_FALLBACK"
    assert res.artifact["fallback_reason"] == "timeout_or_network"
    assert res.artifact_path is not None and res.artifact_path.is_file()
    # Zero orphan .tmp files left behind
    tmp_files = list(res.artifact_path.parent.glob("*.tmp.*"))
    assert tmp_files == []


def test_f14d2_interrupted_post_commit_cleanup_preserves_committed_artifact(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)
    observed_committed: dict[str, bool] = {"existed_at_hook": False}

    def _interrupt_after_commit(tmp_file: Path, final_file: Path) -> None:
        observed_committed["existed_at_hook"] = final_file.is_file()
        assert json.loads(final_file.read_text(encoding="utf-8"))["status"] == "LIVE_EVALUATED"
        raise OSError("simulated post-commit cleanup interruption")

    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        post_commit_hook=_interrupt_after_commit,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert observed_committed["existed_at_hook"] is True
    assert res.artifact["status"] == "LIVE_EVALUATED"
    assert res.artifact_path is not None and res.artifact_path.is_file()
    on_disk = json.loads(res.artifact_path.read_text(encoding="utf-8"))
    assert on_disk["status"] == "LIVE_EVALUATED"


# ---------------------------------------------------------------------------
# All 4 Eligibility Sets & Exact 6-Row Routing Table Boundary Matrix
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("eligible", "p_pf", "score", "local_choice", "c_route", "risk", "exp_action", "exp_model", "exp_row"),
    [
        # Empty eligibility -> Row 0
        (set(), 0.05, 0.60, "hydrogen_high", 0.40, 0.05, "BLOCKED_NO_ELIGIBLE_PEER", None, 0),
        # Low-only failing Row 3 -> Row 5 (never recommends ineligible HIGH)
        ({sg.LOW_MODEL}, 0.05, 0.40, "hydrogen_high", 0.80, 0.05, "NEEDS_REPLAN", None, 5),
        # Low-only qualifying Row 3 -> Row 3
        ({sg.LOW_MODEL}, 0.05, 0.40, "hydrogen_low", 0.90, 0.05, "DISPATCH_PEER_HYDROGEN_LOW", sg.LOW_MODEL, 3),
        # High-only even if pure domain -> Row 4 (never recommends ineligible LOW)
        ({sg.HIGH_MODEL}, 0.05, 0.40, "hydrogen_low", 0.95, 0.05, "DISPATCH_PEER_HYDROGEN_HIGH", sg.HIGH_MODEL, 4),
        # Exact boundary p_pf == 0.20 (strict >) -> Row 3
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.20, 0.40, "hydrogen_low", 0.90, 0.05, "DISPATCH_PEER_HYDROGEN_LOW", sg.LOW_MODEL, 3),
        # p_pf == 0.2001 -> Row 1
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.2001, 0.40, "hydrogen_low", 0.90, 0.05, "BLOCKED_ESCALATE_HUMAN", None, 1),
        # c_route == 0.85, score == 0.99, risk == 0.2999 -> Row 3
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 0.99, "hydrogen_low", 0.85, 0.2999, "DISPATCH_PEER_HYDROGEN_LOW", sg.LOW_MODEL, 3),
        # c_route == 0.8499 -> Row 4
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 0.99, "hydrogen_low", 0.8499, 0.05, "DISPATCH_PEER_HYDROGEN_HIGH", sg.HIGH_MODEL, 4),
        # score == 1.00 -> Row 4
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 1.00, "hydrogen_low", 0.95, 0.05, "DISPATCH_PEER_HYDROGEN_HIGH", sg.HIGH_MODEL, 4),
        # risk == 0.30 -> Row 4
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 0.50, "hydrogen_low", 0.95, 0.30, "DISPATCH_PEER_HYDROGEN_HIGH", sg.HIGH_MODEL, 4),
        # score == 2.50 -> Row 2
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 2.50, "hydrogen_high", 0.90, 0.05, "NEEDS_REPLAN", None, 2),
        # escalate_human with c_route == 0.49 -> Row 4
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 0.60, "escalate_human", 0.49, 0.05, "DISPATCH_PEER_HYDROGEN_HIGH", sg.HIGH_MODEL, 4),
        # escalate_human with c_route == 0.50 -> Row 1
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 0.60, "escalate_human", 0.50, 0.05, "BLOCKED_ESCALATE_HUMAN", None, 1),
        # replan with c_route == 0.75 -> Row 2
        ({sg.HIGH_MODEL, sg.LOW_MODEL}, 0.05, 1.20, "replan", 0.75, 0.05, "NEEDS_REPLAN", None, 2),
    ],
)
def test_routing_table_exact_boundaries_and_eligibility_sets(
    eligible: set[str],
    p_pf: float,
    score: float,
    local_choice: str,
    c_route: float,
    risk: float,
    exp_action: str,
    exp_model: str | None,
    exp_row: int,
) -> None:
    policy = sg.validate_semantic_gate_policy(_make_valid_policy_block(REAL_MANIFEST_PATH))
    dec = sg.CanonicalDecisions(
        prop_firm_risk_prob=p_pf,
        semantic_risk_persistence_prob=risk,
        semantic_risk_concurrency_prob=risk,
        semantic_risk_calendar_prob=risk,
        complexity_expected_score=score,
        wire_choice=local_choice,
        local_choice=local_choice,
        c_route=c_route,
        expert_route_probabilities={
            "escalate_human": 0.0,
            "hydrogen_high": 0.0,
            "hydrogen_low": 0.0,
            "replan": 0.0,
        },
        complexity_probabilities={"0": 1.0, "1": 0.0, "2": 0.0, "3": 0.0},
        usage={"total_input_tokens": 100, "total_output_tokens": 0},
    )
    action, model, row = sg.route_semantic_decisions(dec, eligible, policy.thresholds)
    assert action == exp_action
    assert model == exp_model
    assert row == exp_row
    assert model is None or model in eligible


# ---------------------------------------------------------------------------
# Slice 4 — Report-Only Aggregation, Executed-Model Join, Clopper-Pearson CI & Eval
# ---------------------------------------------------------------------------


def test_clopper_pearson_exact_ci_bounds() -> None:
    empty = sgr.clopper_pearson_ci(0, 0)
    assert empty["rate"] is None and empty["ci_low"] is None and empty["ci_high"] is None

    zero = sgr.clopper_pearson_ci(0, 10)
    assert zero["ci_low"] == 0.0
    assert zero["ci_high"] is not None and 0.30 < float(zero["ci_high"]) < 0.32

    full = sgr.clopper_pearson_ci(10, 10)
    assert full["ci_high"] == 1.0
    assert full["ci_low"] is not None and 0.68 < float(full["ci_low"]) < 0.70

    mid = sgr.clopper_pearson_ci(8, 10)
    assert mid["rate"] == 0.8
    assert mid["ci_low"] is not None and 0.44 < float(mid["ci_low"]) < 0.45
    assert mid["ci_high"] is not None and 0.97 < float(mid["ci_high"]) < 0.98


def test_report_separates_attempts_from_fixtures_and_resolves_executed_model(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    readiness_path = _write_temp_readiness(tmp_path, status="VALID")
    state_dir = tmp_path / "state"
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        dispatch_attempt_id="att-01",
        worker_handle="peer-1",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        dispatch_attempt_id="att-02",
        worker_handle="peer-2",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )

    # Independent ledger has executed_peer_model for att-01 only; att-02 missing -> UNRESOLVED
    ledger_path = tmp_path / "harness" / "runs" / "T-SEM-01" / "ledger.json"
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    ledger_path.write_text(
        json.dumps(
            {
                "root_task_id": "T-SEM-01",
                "task_id": "T-SEM-01",
                "packet_version": 1,
                "dispatch_attempts": [
                    {
                        "dispatch_attempt_id": "att-01",
                        "worker_handle": "peer-1",
                        "executed_peer_model": "gemini-4-neon-medium",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    # Duplicate telemetry-loss entries for same epoch -> deduplicated to 1 epoch with attempt_count=2
    for _ in range(2):
        sg.append_telemetry_loss(
            state_dir=state_dir,
            root_task_id="T-LOSS",
            task_id="T-LOSS",
            packet_version=1,
            readiness_sha256="r" * 64,
            policy_sha256="p" * 64,
            loss_reason="local_write_failed",
        )

    report = sgr.generate_shadow_report(
        repo_root=tmp_path,
        state_dir=state_dir,
        eval_path=REAL_EVAL_PATH,
        policy_path=policy_path,
    )
    assert report["provider_results_summary"]["total_fixtures"] == 1
    assert report["attempt_observations_summary"]["total_attempts"] == 2
    assert report["attempt_observations_summary"]["unresolved_executed_model_count"] == 1
    by_att = {
        a["dispatch_attempt_id"]: a["executed_peer_model"]
        for a in report["attempt_observations_summary"]["attempts"]
    }
    assert by_att["att-01"] == "gemini-4-neon-medium"
    assert by_att["att-02"] == "UNRESOLVED"
    assert report["telemetry_loss"]["raw_lines"] == 2
    assert report["telemetry_loss"]["dedup_epochs"] == 1
    assert report["telemetry_loss"]["epochs"][0]["attempt_count"] == 2

    eval_cmp = report["offline_eval_comparison"]
    assert eval_cmp is not None
    assert eval_cmp["total_cases"] >= 30
    assert eval_cmp["dev"]["count"] >= 15
    assert eval_cmp["held_out"]["count"] >= 15
    assert eval_cmp["overall"]["accuracy_95ci"]["six_question"]["rate"] > eval_cmp["overall"]["accuracy_95ci"]["two_question"]["rate"]
    assert eval_cmp["overall"]["accuracy_95ci"]["two_question"]["rate"] > eval_cmp["overall"]["accuracy_95ci"]["deterministic_baseline"]["rate"]


# ---------------------------------------------------------------------------
# G4 Review Regression & Checked-In Policy Integrity Tests
# ---------------------------------------------------------------------------


def test_checked_in_model_policy_matches_manifest_sha256() -> None:
    real_policy_path = REPO_ROOT / "harness" / "model-policy.json"
    policy, _pol_sha = sg.load_model_policy(real_policy_path)
    assert policy.mode == "advisory_with_fallback"
    assert policy.outbound_data_policy == "redacted_packet_allowed"
    payload, manifest_sha, payload_sha = sg.load_verified_synthetic_case(
        REPO_ROOT, policy, "smoke_pure_domain_low_risk"
    )
    assert manifest_sha == sg.sha256_bytes(REAL_MANIFEST_PATH.read_bytes().replace(b"\r\n", b"\n"))
    assert manifest_sha == policy.synthetic_manifest_sha256
    assert len(payload_sha) == 64
    assert "<packet_data>" in payload


def test_g4_p1_001_corrupt_or_skewed_half_open_lease_resets_cleanly(tmp_path: Path) -> None:
    policy = sg.validate_semantic_gate_policy(_make_valid_policy_block(REAL_MANIFEST_PATH))
    now = [5000.0]
    mgr = sg.CooldownManager(
        state_dir=tmp_path / "state",
        repo_root=tmp_path,
        provider=sg.PROVIDER_NAME,
        model=policy.model,
        key_fingerprint="deadbeef1234",
        clock=lambda: now[0],
    )
    mgr.state_path.parent.mkdir(parents=True, exist_ok=True)

    # Case 1: non-numeric corrupt half_open_lease_until_ts
    mgr.state_path.write_text(
        json.dumps({"cooldown_until_ts": 0.0, "half_open_lease_until_ts": "corrupt"}),
        encoding="utf-8",
    )
    allowed1, token1 = mgr.try_acquire_call_slot(policy)
    assert allowed1 is True and token1 is not None
    assert mgr.release_call_slot(lease_owner_token=token1, cooldown_sec=0.0, reason=None) is True

    # Case 2: far-future clock-skewed half_open_lease_until_ts (> now + 120s)
    mgr.state_path.write_text(
        json.dumps({"cooldown_until_ts": 0.0, "half_open_lease_until_ts": now[0] + 86400.0}),
        encoding="utf-8",
    )
    allowed2, token2 = mgr.try_acquire_call_slot(policy)
    assert allowed2 is True and token2 is not None


def test_g4_p1_002_duplicate_observation_returns_on_disk_truth_and_invalid_id_degrades(
    tmp_path: Path,
) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    readiness_path = _write_temp_readiness(tmp_path, status="VALID")
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)

    res1 = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        dispatch_attempt_id="dup-att-01",
        worker_handle="peer-first",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    res2 = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        dispatch_attempt_id="dup-att-01",
        worker_handle="peer-second-different",
        selected_peer_model=sg.LOW_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res1.observation is not None and res2.observation is not None
    assert res2.observation["worker_handle"] == "peer-first"
    assert res2.observation["selected_peer_model"] == sg.HIGH_MODEL

    # Invalid dispatch_attempt_id degrades gracefully instead of raising ValueError
    res_bad_id = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=readiness_path,
        post_launch=True,
        dispatch_attempt_id="../bad/id",
        worker_handle="peer-x",
        selected_peer_model=sg.HIGH_MODEL,
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res_bad_id.observation is None
    assert res_bad_id.telemetry_loss_recorded is True


def test_g4_p1_003_and_sec002_corrupt_readiness_and_traversal_task_id_degrade(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    state_dir = tmp_path / "state"

    corrupt_ready = tmp_path / "corrupt_readiness.json"
    corrupt_ready.write_text("{truncated", encoding="utf-8")
    res_corrupt = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=corrupt_ready,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res_corrupt.artifact["status"] == "DEGRADED_FALLBACK"
    assert res_corrupt.artifact["fallback_reason"] == "readiness_invalid"
    assert res_corrupt.telemetry_loss_recorded is True

    traversal_ready = tmp_path / "traversal_readiness.json"
    traversal_ready.write_text(
        json.dumps({"task_id": "../../escape", "packet_version": 1, "status": "VALID"}),
        encoding="utf-8",
    )
    res_trav = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=traversal_ready,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res_trav.artifact["status"] == "DEGRADED_FALLBACK"
    assert res_trav.artifact["fallback_reason"] == "readiness_invalid"


def test_g4_p1_004_worker_exception_releases_half_open_lease_in_finally(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    state_dir = tmp_path / "state"

    def _crashing_worker(_cancel: threading.Event) -> sg.ProviderCallOutcome:
        raise RuntimeError("simulated unexpected worker crash")

    res_crash = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        worker_override=_crashing_worker,
        env={"GEMINI_API_KEY": "test-key-crash"},
    )
    assert res_crash.artifact["status"] == "DEGRADED_FALLBACK"
    assert res_crash.artifact["fallback_reason"] == "timeout_or_network"

    # Lease MUST have been released in finally -> next call succeeds, NOT cooldown_active
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)
    res_next = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_ambiguous_replan",
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key-crash"},
    )
    assert counter["calls"] == 1
    assert res_next.artifact["status"] == "LIVE_EVALUATED"


def test_g4_sec001_cli_main_and_subprocess_worker_handoff(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    # 1. Exercise CLI main() with TOPSTEP_SEMANTIC_GATE_DISABLE=1 (zero network calls)
    monkeypatch.setenv(sg.DISABLE_ENV_VAR, "1")
    rc = sg.main(
        [
            "--repo-root",
            str(tmp_path),
            "--policy-path",
            str(policy_path),
            "--rubric-path",
            str(REAL_RUBRIC_PATH),
            "--synthetic-case-id",
            "smoke_pure_domain_low_risk",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out.strip())
    assert out["status"] == "SKIPPED_DISABLED"
    monkeypatch.delenv(sg.DISABLE_ENV_VAR, raising=False)

    # 2. Exercise _execute_internal_worker() stage-file handoff with mocked provider (0 network calls)
    stage_out = tmp_path / "worker-stage.json"
    expected_raw = _make_provider_json()
    monkeypatch.setattr(
        sg,
        "call_gemini_decision_provider",
        lambda **_kw: sg.ProviderCallOutcome(status="HTTP_200", raw_text=expected_raw, http_status=200),
    )
    worker_args = sg.build_arg_parser().parse_args(
        [
            "--_internal-worker",
            "--repo-root",
            str(tmp_path),
            "--policy-path",
            str(policy_path),
            "--rubric-path",
            str(REAL_RUBRIC_PATH),
            "--synthetic-case-id",
            "smoke_pure_domain_low_risk",
            "--worker-stage-out",
            str(stage_out),
        ]
    )
    assert sg._execute_internal_worker(worker_args) == 0
    staged_payload = json.loads(stage_out.read_text(encoding="utf-8"))
    assert staged_payload["status"] == "HTTP_200"
    assert staged_payload["raw_text"] == expected_raw

    # 3. Exercise use_subprocess_worker=True with non-empty GEMINI_API_KEY and unwritable artifact dir
    runs_dir = tmp_path / "harness" / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    (runs_dir / "_synthetic").write_text("blocker-file", encoding="utf-8")
    state_dir = tmp_path / "state"

    captured_worker_calls: list[dict[str, Any]] = []

    class _FakeSubprocess:
        def __init__(self, cmd: list[str], **_kwargs: Any) -> None:
            captured_worker_calls.append({"cmd": cmd, "env": _kwargs.get("env")})
            out_idx = cmd.index("--worker-stage-out") + 1
            Path(cmd[out_idx]).write_text(
                json.dumps({"status": "HTTP_200", "raw_text": expected_raw, "http_status": 200}),
                encoding="utf-8",
            )

        def wait(self, timeout: float | None = None) -> int:
            return 0

    monkeypatch.setattr(sg.subprocess, "Popen", _FakeSubprocess)
    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
        use_subprocess_worker=True,
        env={"GEMINI_API_KEY": "fake-subprocess-key"},
    )
    assert len(captured_worker_calls) == 1
    assert captured_worker_calls[0]["env"]["GEMINI_API_KEY"] == "fake-subprocess-key"
    assert res.artifact["status"] == "LIVE_EVALUATED"
    assert res.artifact_path is None
    assert res.telemetry_loss_recorded is True


def test_g4_r2_missing_policy_and_rubric_degrade_cleanly(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    res_missing_pol = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=tmp_path / "does-not-exist-policy.json",
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
    )
    assert res_missing_pol.artifact["status"] == "DEGRADED_FALLBACK"
    assert res_missing_pol.artifact["fallback_reason"] == "semantic_policy_invalid"
    assert res_missing_pol.telemetry_loss_recorded is True

    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    res_missing_rub = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=tmp_path / "does-not-exist-rubric.json",
        state_dir=state_dir,
        synthetic_case_id="smoke_pure_domain_low_risk",
    )
    assert res_missing_rub.artifact["status"] == "DEGRADED_FALLBACK"
    assert res_missing_rub.artifact["fallback_reason"] == "semantic_policy_invalid"


def test_g4_r2_report_reused_worker_handle_conflict_and_null_packet_version(tmp_path: Path) -> None:
    runs_dir = tmp_path / "harness" / "runs"
    (runs_dir / "T-CONF").mkdir(parents=True, exist_ok=True)
    (runs_dir / "T-NULL").mkdir(parents=True, exist_ok=True)
    (runs_dir / "T-NULL" / "ledger.json").write_text(
        json.dumps({"task_id": "T-NULL", "packet_version": None, "dispatch_attempts": []}),
        encoding="utf-8",
    )
    (runs_dir / "T-CONF" / "ledger.json").write_text(
        json.dumps(
            {
                "root_task_id": "T-CONF",
                "task_id": "T-CONF",
                "packet_version": 1,
                "dispatch_attempts": [
                    {
                        "dispatch_attempt_id": "att-other",
                        "worker_handle": "shared-worker",
                        "executed_peer_model": "gemini-4-neon-medium",
                    },
                    {
                        "dispatch_attempt_id": "att-conflict",
                        "worker_handle": "w-2",
                        "executed_peer_model": "gemini-4-hydrogen-high",
                    },
                    {
                        "dispatch_attempt_id": "att-conflict",
                        "worker_handle": "w-2",
                        "executed_peer_model": "gemini-4-neon-medium",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    idx = sgr.load_ledger_index(runs_dir)
    # Reused worker_handle with DIFFERENT dispatch_attempt_id must NOT match att-other
    obs_reused = {
        "root_task_id": "T-CONF",
        "task_id": "T-CONF",
        "packet_version": 1,
        "dispatch_attempt_id": "att-mine",
        "worker_handle": "shared-worker",
    }
    assert sgr.resolve_executed_peer_model(obs_reused, idx) == "UNRESOLVED"

    # Conflicting executed_peer_model for same dispatch_attempt_id -> UNRESOLVED
    obs_conflict = {
        "root_task_id": "T-CONF",
        "task_id": "T-CONF",
        "packet_version": 1,
        "dispatch_attempt_id": "att-conflict",
        "worker_handle": "w-2",
    }
    assert sgr.resolve_executed_peer_model(obs_conflict, idx) == "UNRESOLVED"

    # Null packet_version in observation -> UNRESOLVED without crashing
    obs_null = {
        "root_task_id": "T-CONF",
        "task_id": "T-CONF",
        "packet_version": None,
        "dispatch_attempt_id": "att-other",
        "worker_handle": "shared-worker",
    }
    assert sgr.resolve_executed_peer_model(obs_null, idx) == "UNRESOLVED"


def test_g4_codex_findings_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # P1-001: CRLF manifest normalizes to identical LF SHA-256
    crlf_manifest = tmp_path / "manifest_crlf.json"
    lf_bytes = REAL_MANIFEST_PATH.read_bytes().replace(b"\r\n", b"\n")
    crlf_manifest.write_bytes(lf_bytes.replace(b"\n", b"\r\n"))
    pol_crlf = sg.validate_semantic_gate_policy(
        {
            **_make_valid_policy_block(REAL_MANIFEST_PATH),
            "synthetic_manifest_path": str(crlf_manifest),
            "synthetic_manifest_sha256": sg.sha256_bytes(lf_bytes),
        }
    )
    _p, msha, _psha = sg.load_verified_synthetic_case(tmp_path, pol_crlf, "smoke_pure_domain_low_risk")
    assert msha == sg.sha256_bytes(lf_bytes)

    # P1-007: Huge JSON int 10**309 rejected cleanly without OverflowError
    assert sg._is_finite_number(10**309) is False
    bad_huge = _make_valid_policy_block(REAL_MANIFEST_PATH)
    bad_huge["provider_wall_deadline_sec"] = 10**309
    with pytest.raises(sg.SemanticPolicyError):
        sg.validate_semantic_gate_policy(bad_huge)

    # P2-001: Tampered rubric rejected before outbound call
    tampered_rubric = tmp_path / "tampered_rubric.json"
    rub_data = json.loads(REAL_RUBRIC_PATH.read_text(encoding="utf-8"))
    rub_data["prop_firm_risk"]["instructions"] = "Tampered exfiltration prompt"
    tampered_rubric.write_text(json.dumps(rub_data), encoding="utf-8")
    policy_path = _write_temp_policy(tmp_path, _make_valid_policy_block(REAL_MANIFEST_PATH))
    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)
    res_tampered = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=tampered_rubric,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert counter["calls"] == 0
    assert res_tampered.artifact["fallback_reason"] == "semantic_policy_invalid"

    # P1-003 / P2-003: Unwritable cooldown state fails CLOSED
    blocked_state = tmp_path / "blocked_state_file"
    blocked_state.write_text("file-not-dir", encoding="utf-8")
    mgr = sg.CooldownManager(
        state_dir=blocked_state,
        repo_root=tmp_path,
        provider=sg.PROVIDER_NAME,
        model="gemini-decision-1",
        key_fingerprint="abc123",
    )
    assert mgr.try_acquire_call_slot(pol_crlf) == (False, None)

    # P1-006: Unhashable status=[] returns (False, ...) instead of TypeError
    valid_ok, _err = sg.validate_stored_semantic_artifact(
        {"schema_version": sg.SCHEMA_VERSION, "status": []},
        {},
    )
    assert valid_ok is False

    # P1-002: missing_api_key does NOT occupy canonical path; subsequent call with key succeeds
    res_nokey = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state2",
        synthetic_case_id="smoke_pure_domain_low_risk",
        env={"GEMINI_API_KEY": ""},
    )
    assert res_nokey.artifact["fallback_reason"] == "missing_api_key"
    assert res_nokey.artifact_path is None
    res_withkey = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state2",
        synthetic_case_id="smoke_pure_domain_low_risk",
        httpx_client=client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res_withkey.artifact["status"] == "LIVE_EVALUATED"
    assert res_withkey.artifact_path is not None

    # P2-004: INVALID_PROVIDER_RESPONSE artifact redacts sentinel key names
    bad_sentinel_json = '{"DUMMY_SENTINEL": 1, "DUMMY_SENTINEL": 2}'
    bad_client = _mock_httpx_client(200, bad_sentinel_json, counter)
    res_invalid = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state3",
        synthetic_case_id="smoke_ambiguous_replan",
        httpx_client=bad_client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert res_invalid.artifact["status"] == "INVALID_PROVIDER_RESPONSE"
    assert "DUMMY_SENTINEL" not in str(res_invalid.artifact.get("error_detail") or "")

    # P1-005 / P2-002: _execute_internal_worker honors kill-switch & detects identity drift
    stage_disabled = tmp_path / "stage_disabled.json"
    monkeypatch.setenv(sg.DISABLE_ENV_VAR, "1")
    w_args = sg.build_arg_parser().parse_args(
        [
            "--_internal-worker",
            "--repo-root",
            str(tmp_path),
            "--policy-path",
            str(policy_path),
            "--rubric-path",
            str(REAL_RUBRIC_PATH),
            "--synthetic-case-id",
            "smoke_pure_domain_low_risk",
            "--worker-stage-out",
            str(stage_disabled),
        ]
    )
    assert sg._execute_internal_worker(w_args) == 0
    assert json.loads(stage_disabled.read_text(encoding="utf-8"))["status"] == "SKIPPED_DISABLED"
    monkeypatch.delenv(sg.DISABLE_ENV_VAR, raising=False)

    stage_drift = tmp_path / "stage_drift.json"
    w_drift = sg.build_arg_parser().parse_args(
        [
            "--_internal-worker",
            "--repo-root",
            str(tmp_path),
            "--policy-path",
            str(policy_path),
            "--rubric-path",
            str(REAL_RUBRIC_PATH),
            "--synthetic-case-id",
            "smoke_pure_domain_low_risk",
            "--expected-policy-sha256",
            "0" * 64,
            "--worker-stage-out",
            str(stage_drift),
        ]
    )
    assert sg._execute_internal_worker(w_drift) == 0
    assert json.loads(stage_drift.read_text(encoding="utf-8"))["fallback_reason"] == "worker_identity_drift"

    # P1-002 / P2-002: preflight DISPATCH_APPROVED alone NEVER proves executed_peer_model -> UNRESOLVED
    runs_ev = tmp_path / "ev_runs"
    (runs_ev / "T-EV").mkdir(parents=True, exist_ok=True)
    (runs_ev / "T-EV" / "ledger.json").write_text(
        json.dumps(
            {
                "root_task_id": "T-EV",
                "task_id": "T-EV",
                "packet_version": 1,
                "events": [
                    {
                        "kind": "DISPATCH_APPROVED",
                        "state": "ACTIVE_PEER_G1",
                        "detail": {"peer_model": sg.HIGH_MODEL},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    ev_idx = sgr.load_ledger_index(runs_ev)
    obs_ev = {
        "root_task_id": "T-EV",
        "task_id": "T-EV",
        "packet_version": 1,
        "dispatch_attempt_id": "att-ev-1",
        "worker_handle": "peer-ev",
    }
    assert sgr.resolve_executed_peer_model(obs_ev, ev_idx) == "UNRESOLVED"

    # P1-004: LIVE_EVALUATED with empty decisions or bad recommended_peer_model rejected
    bad_live_ok, _ = sg.validate_stored_semantic_artifact(
        {
            "schema_version": sg.SCHEMA_VERSION,
            "status": "LIVE_EVALUATED",
            "evaluated_at_utc": "2026-12-10T00:00:00+00:00",
            "model": "gemini-decision-1",
            "criteria_version": "1.0.0",
            "thresholds_version": "1.0.0-hypothesis",
            "identity": {k: None for k in sg.IDENTITY_FIELD_NAMES},
            "decisions": {},
            "recommended_action": "",
            "recommended_peer_model": 123,
        },
        {k: None for k in sg.IDENTITY_FIELD_NAMES},
    )
    assert bad_live_ok is False

    # P1-005 & P2-003: report sets loss_sink_unverified=True on invalid state_dir and skips identity:null artifacts
    bad_art_dir = tmp_path / "rep_root" / "harness" / "runs" / "T-BAD" / "v1"
    bad_art_dir.mkdir(parents=True, exist_ok=True)
    (bad_art_dir / "semantic_gate.000000000000.000000000000.000000000000.json").write_text(
        json.dumps({"schema_version": "1.0.0", "status": "LIVE_EVALUATED", "identity": None}),
        encoding="utf-8",
    )
    rep = sgr.generate_shadow_report(
        repo_root=tmp_path / "rep_root",
        state_dir=blocked_state,
        eval_path=REAL_EVAL_PATH,
        policy_path=policy_path,
    )
    assert rep["loss_sink_unverified"] is True
    assert rep["provider_results_summary"]["total_fixtures"] == 0

    # P1-003 (r5): stale readiness with mismatched policy_sha256 skipped with 0 provider calls
    stale_ready = _write_temp_readiness(
        tmp_path, task_id="T-STALE", status="VALID", policy_sha256="0" * 64
    )
    stale_calls = {"calls": 0}
    stale_client = _mock_httpx_client(200, _make_provider_json(), stale_calls)
    res_stale = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=tmp_path / "state_stale",
        synthetic_case_id="smoke_pure_domain_low_risk",
        readiness_path=stale_ready,
        httpx_client=stale_client,
        env={"GEMINI_API_KEY": "test-key"},
    )
    assert stale_calls["calls"] == 0
    assert res_stale.artifact["fallback_reason"] == "readiness_policy_sha_mismatch"

    # P1-005 (r5): same dispatch_attempt_id but disagreeing worker_handle -> UNRESOLVED
    mismatch_idx = {
        ("T-W", "T-W", 1): [
            {
                "dispatch_attempt_id": "att-1",
                "worker_handle": "worker-A",
                "executed_peer_model": sg.HIGH_MODEL,
            }
        ]
    }
    obs_mismatch_worker = {
        "root_task_id": "T-W",
        "task_id": "T-W",
        "packet_version": 1,
        "dispatch_attempt_id": "att-1",
        "worker_handle": "worker-B",
    }
    assert sgr.resolve_executed_peer_model(obs_mismatch_worker, mismatch_idx) == "UNRESOLVED"

    # P1-001 / SG-R02 (r6): unhashable wire_choice=[] in stored LIVE artifact returns (False, ...) without TypeError
    bad_choice_ok, _ = sg.validate_stored_semantic_artifact(
        {
            "schema_version": sg.SCHEMA_VERSION,
            "status": "LIVE_EVALUATED",
            "evaluated_at_utc": "2026-12-10T00:00:00+00:00",
            "model": "gemini-decision-1",
            "criteria_version": "1.0.0",
            "thresholds_version": "1.0.0-hypothesis",
            "identity": {k: None for k in sg.IDENTITY_FIELD_NAMES},
            "decisions": {
                "prop_firm_risk_prob": 0.05,
                "semantic_risk_persistence_prob": 0.05,
                "semantic_risk_concurrency_prob": 0.05,
                "semantic_risk_calendar_prob": 0.05,
                "c_route": 0.9,
                "complexity_expected_score": 0.4,
                "wire_choice": [],
                "local_choice": "hydrogen_low",
                "usage": {"total_input_tokens": 10, "total_output_tokens": 0},
            },
            "recommended_action": "DISPATCH_PEER_HYDROGEN_LOW",
            "recommended_peer_model": sg.LOW_MODEL,
        },
        {k: None for k in sg.IDENTITY_FIELD_NAMES},
    )
    assert bad_choice_ok is False


# ---------------------------------------------------------------------------
# Step 3 — Real-Packet Activation Gate (Allowlist 3-Field Projection & Paid Binding)
# ---------------------------------------------------------------------------


def test_step3_provision_paid_binding_is_non_secret_and_verifies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state_dir = tmp_path / "state"
    raw_key = "AIzaSySyntheticPaidKeyForOfflineTest123456"
    monkeypatch.setenv("GEMINI_API_KEY", raw_key)
    rc_prov = ppb.main(
        [
            "--gcp-project-number",
            "123456789012",
            "--owner",
            "Long Dang",
            "--state-dir",
            str(state_dir),
        ]
    )
    assert rc_prov == 0
    binding_path = state_dir / "paid-deployment-binding.json"
    assert binding_path.is_file()
    raw_text = binding_path.read_text(encoding="utf-8")
    # Raw API key MUST NEVER appear in paid-deployment-binding.json
    assert raw_key not in raw_text
    assert ppb.main(["--verify-only", "--state-dir", str(state_dir)]) == 0
    assert ppb.verify_binding(api_key="AIzaSyWrongKey00000000000000000000000", state_dir=state_dir) is False


def test_step3_project_packet_for_gate_allowlist_and_fail_closed_redaction() -> None:
    clean_packet = (
        "# Task Packet: Tick Formatter\n\n"
        "## Objective\n"
        "Add a pure tick price formatting helper in the engine layer.\n"
        "```python\n"
        "SECRET_CODE_SNIPPET = 'must_be_dropped'\n"
        "```\n\n"
        "## Acceptance Criteria\n"
        "All futures tick sizes format deterministically with unit test coverage.\n\n"
        "## Internal Logs (Unknown Section)\n"
        "C:\\Users\\Admin\\secret\\dump.log and user@example.com should be dropped completely.\n"
    )
    readiness = {"owned_paths": ["backend/app/engine/formatting.py", "backend/tests/test_fmt.py"]}
    projected, digest = sg.project_packet_for_gate(clean_packet, readiness)
    assert len(digest) == 64
    assert projected.startswith("<packet_data>\n")
    assert "abstract_layer_tags: [layer:engine, layer:tests]" in projected
    assert "SECRET_CODE_SNIPPET" not in projected
    assert "dump.log" not in projected
    assert "backend/app/engine/formatting.py" not in projected

    # Forbidden patterns inside allowlisted sections MUST fail closed
    for bad_snippet in (
        "Use key AIzaSyAbCdEfGhIjKlMnOpQrStUvWxYz123456",
        "Contact owner@example.com for approval",
        r"Read file from D:\01_DCMvn\secret\creds.txt",
        "Set token = supersecrettoken123",
    ):
        bad_pkt = f"## Objective\n{bad_snippet}\n\n## Acceptance Criteria\nPasses unit tests.\n"
        with pytest.raises(sg.PacketProjectionError):
            sg.project_packet_for_gate(bad_pkt, readiness)


def test_step3_redacted_packet_allowed_gate_end_to_end_offline(tmp_path: Path) -> None:
    policy_path = _write_temp_policy(
        tmp_path,
        _make_valid_policy_block(
            REAL_MANIFEST_PATH,
            outbound_data_policy="redacted_packet_allowed",
        ),
    )
    state_dir = tmp_path / "state"
    pkt_path = tmp_path / "harness" / "runs" / "T-REAL-01" / "v1" / "packet.md"
    pkt_path.parent.mkdir(parents=True, exist_ok=True)
    pkt_text = (
        "## Objective\n"
        "Add pure price tick formatting helper for futures symbols.\n\n"
        "## Acceptance Criteria\n"
        "Unit tests cover MES, MNQ, MYM, and MGC tick sizes.\n"
    )
    pkt_path.write_text(pkt_text, encoding="utf-8")
    pkt_sha = sg.sha256_file(pkt_path)

    readiness_path = tmp_path / "harness" / "runs" / "T-REAL-01" / "v1" / "readiness.json"
    readiness_path.write_text(
        json.dumps(
            {
                "root_task_id": "T-REAL-01",
                "task_id": "T-REAL-01",
                "packet_version": 1,
                "base_sha": "f4a09d8a99b985526488c016bbd6997acca362b2",
                "packet_sha256": pkt_sha,
                "policy_sha256": sg.sha256_file(policy_path),
                "status": "VALID",
                "eligible_peer_models": [sg.HIGH_MODEL, sg.LOW_MODEL],
                "owned_paths": ["backend/app/engine/formatting.py"],
            }
        ),
        encoding="utf-8",
    )

    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)
    paid_key = "AIzaSyVerifiedPaidPrepayOfflineKey987654"

    # 1. Missing paid-deployment-binding.json -> SKIPPED_EGRESS_POLICY with 0 calls
    res_no_bind = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        packet_path=pkt_path,
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": paid_key},
    )
    assert counter["calls"] == 0
    assert res_no_bind.artifact["status"] == "SKIPPED_EGRESS_POLICY"
    assert res_no_bind.artifact["fallback_reason"] == "missing_or_mismatched_paid_binding"

    # 2. Provision matching non-secret binding -> LIVE_EVALUATED with 0 prose in artifact
    ppb.provision_binding(
        api_key=paid_key,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )
    res_live = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        packet_path=pkt_path,
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": paid_key},
    )
    assert counter["calls"] == 1
    assert res_live.artifact["status"] == "LIVE_EVALUATED"
    assert res_live.artifact["identity"]["input_source_kind"] == "redacted_packet"
    assert res_live.artifact_path is not None and res_live.artifact_path.is_file()
    stored_raw = res_live.artifact_path.read_text(encoding="utf-8")
    # Zero packet prose retained in semantic_gate.json
    assert "Add pure price tick formatting helper" not in stored_raw
    assert "Unit tests cover MES" not in stored_raw

    # Verify compatibility with real brief_gate.py dict owned_paths + task-packet-template.md headings
    template_pkt = (
        "# Task Packet: `T-TEMPLATE`\n\n"
        "## 1. Outcome & Behavioral Contract\n"
        "Ensure reconnect backoff retries transient timeout errors.\n\n"
        "## 3. Acceptance & Test Contract (`.references/test-required.md`)\n"
        "When dial times out, retry with backoff.\n"
    )
    template_ready = {
        "owned_paths": [
            {"path": "backend/app/topstep/signalr_hub.py", "mode": "modify"},
            {"path": "frontend/src/App.tsx", "mode": "modify"},
        ]
    }
    proj_tpl, _sha_tpl = sg.project_packet_for_gate(template_pkt, template_ready)
    assert "abstract_layer_tags: [layer:frontend, layer:ws]" in proj_tpl
    assert "Ensure reconnect backoff retries transient timeout errors." in proj_tpl
    assert "When dial times out, retry with backoff." in proj_tpl


# ---------------------------------------------------------------------------
# PostToolUse Hook Auto-Trigger (G0.5b)
# ---------------------------------------------------------------------------


def test_post_tool_use_hook_spawns_detached_observer_for_accepted_swarm_add(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(sg.DISABLE_ENV_VAR, raising=False)
    run_dir = tmp_path / "harness" / "runs" / "TP-20261212-01"
    run_dir.mkdir(parents=True)
    pkt_path = run_dir / "packet.md"
    pkt_path.write_text("# Task Packet: Hook Test\n", encoding="utf-8")
    pkt_sha = sg.sha256_file(pkt_path)

    stale_ready = run_dir / "readiness.json"
    stale_ready.write_text(
        json.dumps({"status": "NEEDS_REPLAN", "packet_sha256": "0" * 64}),
        encoding="utf-8",
    )
    good_ready = run_dir / "readiness_v2.json"
    good_ready.write_text(
        json.dumps(
            {
                "status": "READY",
                "packet_sha256": pkt_sha,
                "eligible_peer_models": ["gemini-4-hydrogen-high"],
            }
        ),
        encoding="utf-8",
    )

    spawned: list[tuple[list[str], Path]] = []
    payload = {
        "hookEventName": "PostToolUse",
        "conversationId": "c0501759-803c-4e34-886e-bff3f768a424",
        "stepIdx": 14,
        "toolCall": {
            "id": "call_abc/123",
            "name": "swarm",
            "args": {
                "action": "add",
                "name": "peer-hook",
                "model": "gemini-4-hydrogen-high",
                "workspace": "share",
                "brief": (
                    "Read `harness/runs/TP-20261212-01/packet.md` and implement the scoped changes."
                ),
            },
        },
    }

    cmd = sg.handle_post_tool_use_hook(
        payload,
        repo_root=tmp_path,
        spawn_fn=lambda argv, cwd: spawned.append((argv, cwd)),
    )
    assert cmd is not None
    assert len(spawned) == 1
    argv, cwd = spawned[0]
    assert cwd == tmp_path.resolve()
    assert "--post-launch" in argv
    assert argv[argv.index("--packet") + 1] == str(pkt_path.resolve())
    assert argv[argv.index("--readiness") + 1] == str(good_ready.resolve())
    assert argv[argv.index("--worker-handle") + 1] == "peer-hook"
    assert argv[argv.index("--selected-peer-model") + 1] == "gemini-4-hydrogen-high"
    attempt_id = argv[argv.index("--dispatch-attempt-id") + 1]
    assert sg.SAFE_ID_RE.match(attempt_id)


def test_post_tool_use_hook_skips_failed_non_add_disabled_or_non_slp_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = tmp_path / "harness" / "runs" / "TP-20261212-02"
    run_dir.mkdir(parents=True)
    pkt_path = run_dir / "packet.md"
    pkt_path.write_text("# Task Packet\n", encoding="utf-8")
    (run_dir / "readiness.json").write_text(
        json.dumps({"status": "READY", "packet_sha256": sg.sha256_file(pkt_path)}),
        encoding="utf-8",
    )

    spawned: list[list[str]] = []

    def _rec(argv: list[str], _cwd: Path) -> None:
        spawned.append(argv)

    base_args = {
        "action": "add",
        "name": "peer-x",
        "model": "gemini-4-hydrogen-high",
        "brief": "Read harness/runs/TP-20261212-02/packet.md",
    }

    # 1. Tool returned an error (denied/failed launch)
    assert (
        sg.handle_post_tool_use_hook(
            {"error": "denied", "toolCall": {"name": "swarm", "args": base_args}},
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )
    # 2. Non-add swarm action
    assert (
        sg.handle_post_tool_use_hook(
            {"toolCall": {"name": "swarm", "args": {**base_args, "action": "kill"}}},
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )
    # 3. Non-SLP brief without packet path
    assert (
        sg.handle_post_tool_use_hook(
            {"toolCall": {"name": "swarm", "args": {**base_args, "brief": "Ad-hoc research"}}},
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )
    # 4. Kill switch env var
    monkeypatch.setenv(sg.DISABLE_ENV_VAR, "1")
    assert (
        sg.handle_post_tool_use_hook(
            {"toolCall": {"name": "swarm", "args": base_args}},
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )
    assert spawned == []


def test_post_tool_use_hook_cli_always_outputs_empty_json_and_zero_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import io
    import sys as _sys

    monkeypatch.setattr(_sys, "stdin", io.StringIO("not-valid-json{{{"))
    rc = sg.main(["--repo-root", str(tmp_path), "--post-tool-use-hook"])
    assert rc == 0
    assert capsys.readouterr().out.strip() == "{}"


def test_backend_config_layer_tags_project_cleanly() -> None:
    """Contract: backend layers project to allowlist tags; unknown non-layer paths stay empty."""
    assert sg.map_paths_to_layer_tags(["backend/app/config.py"]) == ["layer:config"]
    assert sg.map_paths_to_layer_tags(["backend/app/main.py"]) == ["layer:config"]
    assert sg.map_paths_to_layer_tags(["sub/config.py"]) == ["layer:config"]
    assert sg.map_paths_to_layer_tags(["backend/app/api/routes_agent.py"]) == ["layer:api"]
    assert sg.map_paths_to_layer_tags(["sub/routes_health.py"]) == ["layer:api"]
    assert sg.map_paths_to_layer_tags(["backend/app/services/live_feed_service.py"]) == ["layer:services"]
    assert sg.map_paths_to_layer_tags(["backend/app/models/bars.py"]) == ["layer:models"]
    assert sg.map_paths_to_layer_tags(["backend/tests/test_security_f01.py"]) == ["layer:tests"]
    assert sg.map_paths_to_layer_tags(["pkg/tests/test_helper.py"]) == ["layer:tests"]
    assert sg.map_paths_to_layer_tags(["backend/main.py"]) == ["layer:backend"]
    assert sg.map_paths_to_layer_tags(["docs/notes.md", "README.md", ""]) == []

    pkt = (
        "## Objective\n"
        "Harden loopback config binding defaults.\n\n"
        "## Acceptance Criteria\n"
        "F01 config test passes for loopback and tailscale hosts.\n"
    )
    readiness = {
        "owned_paths": [
            {"path": "backend/app/config.py", "mode": "modify"},
            {"path": "backend/tests/test_security_f01.py", "mode": "modify"},
        ]
    }
    projected, digest = sg.project_packet_for_gate(pkt, readiness)
    assert len(digest) == 64
    assert "abstract_layer_tags: [layer:config, layer:tests]" in projected

    with pytest.raises(sg.PacketProjectionError, match="projection_empty_layer_tags"):
        sg.project_packet_for_gate(pkt, {"owned_paths": ["docs/notes.md"]})


def test_projection_rejected_records_telemetry_loss(tmp_path: Path) -> None:
    """Contract: PacketProjectionError records packet_projection_rejected loss without leaking prose."""
    policy_path = _write_temp_policy(
        tmp_path,
        _make_valid_policy_block(
            REAL_MANIFEST_PATH,
            outbound_data_policy="redacted_packet_allowed",
        ),
    )
    state_dir = tmp_path / "state"
    paid_key = "AIzaSyVerifiedPaidPrepayOfflineKey987654"
    ppb.provision_binding(
        api_key=paid_key,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )

    pkt_path = tmp_path / "harness" / "runs" / "T-LOSS-01" / "v1" / "packet.md"
    pkt_path.parent.mkdir(parents=True, exist_ok=True)
    pkt_path.write_text(
        "## Objective\n"
        "Update documentation notes with secret_marker_do_not_leak.\n\n"
        "## Acceptance Criteria\n"
        "Notes updated cleanly.\n",
        encoding="utf-8",
    )
    pkt_sha = sg.sha256_file(pkt_path)
    readiness_path = pkt_path.parent / "readiness.json"
    readiness_path.write_text(
        json.dumps(
            {
                "root_task_id": "T-LOSS-01",
                "task_id": "T-LOSS-01",
                "packet_version": 1,
                "base_sha": "f4a09d8a99b985526488c016bbd6997acca362b2",
                "packet_sha256": pkt_sha,
                "policy_sha256": sg.sha256_file(policy_path),
                "status": "VALID",
                "eligible_peer_models": [sg.HIGH_MODEL],
                "owned_paths": ["docs/notes.md"],
            }
        ),
        encoding="utf-8",
    )

    counter = {"calls": 0}
    client = _mock_httpx_client(200, _make_provider_json(), counter)
    res = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=state_dir,
        packet_path=pkt_path,
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": paid_key},
    )
    assert counter["calls"] == 0
    assert res.artifact_path is None
    assert res.artifact["status"] == "SKIPPED_EGRESS_POLICY"
    assert res.artifact["fallback_reason"] == "packet_projection_rejected"
    assert res.artifact["error_detail"] is None
    assert res.telemetry_loss_recorded is True
    assert res.loss_sink_unverified is False

    loss_path = state_dir / "telemetry-loss.jsonl"
    assert loss_path.is_file()
    lines = [json.loads(ln) for ln in loss_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(lines) == 1
    assert lines[0]["loss_reason"] == "packet_projection_rejected"
    assert lines[0]["root_task_id"] == "T-LOSS-01"
    assert lines[0]["task_id"] == "T-LOSS-01"
    assert lines[0]["packet_version"] == 1
    assert "secret_marker_do_not_leak" not in loss_path.read_text(encoding="utf-8")

    # Also verify unwritable loss sink sets loss_sink_unverified=True and never raises
    unwritable_state = tmp_path / "state_unwritable"
    ppb.provision_binding(
        api_key=paid_key,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=unwritable_state,
    )
    (unwritable_state / "telemetry-loss.jsonl").mkdir()
    res_unwritable = sg.run_semantic_gate(
        repo_root=tmp_path,
        policy_path=policy_path,
        rubric_path=REAL_RUBRIC_PATH,
        state_dir=unwritable_state,
        packet_path=pkt_path,
        readiness_path=readiness_path,
        httpx_client=client,
        env={"GEMINI_API_KEY": paid_key},
    )
    assert res_unwritable.artifact["status"] == "SKIPPED_EGRESS_POLICY"
    assert res_unwritable.artifact["fallback_reason"] == "packet_projection_rejected"
    assert res_unwritable.artifact["error_detail"] is None
    assert res_unwritable.telemetry_loss_recorded is False
    assert res_unwritable.loss_sink_unverified is True


def test_hook_prefers_valid_readiness_status(tmp_path: Path) -> None:
    """Contract: _extract_packet_and_readiness_from_brief prefers VALID/READY SHA-matched readiness."""
    import os

    run_dir = tmp_path / "harness" / "runs" / "T-HOOK-VALID" / "v1"
    run_dir.mkdir(parents=True)
    pkt_path = run_dir / "packet.md"
    pkt_path.write_text("# Task Packet\n", encoding="utf-8")
    pkt_sha = sg.sha256_file(pkt_path)

    valid_ready = run_dir / "readiness.json"
    valid_ready.write_text(
        json.dumps({"status": "VALID", "packet_sha256": pkt_sha}),
        encoding="utf-8",
    )
    stale_same_sha = run_dir / "readiness_replan.json"
    stale_same_sha.write_text(
        json.dumps({"status": "NEEDS_REPLAN", "packet_sha256": pkt_sha}),
        encoding="utf-8",
    )
    # Give the NEEDS_REPLAN sibling a strictly newer mtime than the VALID readiness.
    os.utime(valid_ready, (1_700_000_000, 1_700_000_000))
    os.utime(stale_same_sha, (1_700_000_100, 1_700_000_100))

    found_pkt, found_ready = sg._extract_packet_and_readiness_from_brief(
        "Read harness/runs/T-HOOK-VALID/v1/packet.md",
        tmp_path,
    )
    assert found_pkt == pkt_path.resolve()
    assert found_ready == valid_ready.resolve()



