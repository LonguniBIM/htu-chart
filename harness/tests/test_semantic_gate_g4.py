"""Offline contract, safety, admission, publication, timing, and parity tests for G4.5 (V7).

100% offline (stubbed transport, zero network calls).
Covers:
  - V-G4-01: Frozen rubric digest, 10-key policy validator, G4Policy adapter protocol,
             all 8 isolated wire fixtures (W-POS-01, W-POS-EXACT-TIE, W-POS-NEAR-TIE,
             W-NEG-CONF-RANGE 1.01, W-NEG-INPUT-0, W-NEG-OUTPUT-1, W-NEG-SCORE-SUM,
             W-NEG-LEGEND-EMPTY), and 5-row first-match router.
  - V-G4-02: Pinned smoke manifest, 1.0.0-structured-only projection, brief_gate-shaped
             readiness + packet.md SHA + task_runner.extract_packet_epoch + record-decision,
             provision_paid_binding TTY guard & auto-revocation, 10-point locked final
             admission + revoke races R1/R2 + duplicate permits, V7 §4 publication truth
             table (immutable terminal states, won=False, crash between link & marker),
             V7 §5 single absolute monotonic cutoff (delayed startup 120->122->127->129->130,
             backward UTC jump -4s, pre-midnight debit / post-midnight send, API key
             rotation), and isolated telemetry-loss-g4.jsonl.
"""

from __future__ import annotations

import copy
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from harness.scripts import provision_paid_binding as ppb
from harness.scripts import semantic_gate as sg
from harness.scripts import semantic_gate_g4 as sg4
from harness.scripts import semantic_gate_report as sgr
from harness.scripts import task_runner

REPO_ROOT = Path(__file__).resolve().parents[2]
RUBRIC_PATH = REPO_ROOT / "harness" / "semantic_gate_g4_rubric_v1.json"
CHECKED_IN_G4_POLICY_PATH = REPO_ROOT / "harness" / "semantic-gate-g4-policy.json"
G4_EVAL_PATH = REPO_ROOT / "harness" / "tests" / "fixtures" / "semantic_gate_g4_eval.json"
MANIFEST_PATH = REPO_ROOT / "harness" / "tests" / "fixtures" / "g4_triage_smoke_manifest.json"
PINNED_MANIFEST_SHA256 = "761ab1ac5a20b9b02c8325877ab407acb3a229f0e1cd0489627288f84665c4e9"


def _base_policy_dict(
    *,
    mode: str = "advisory_with_fallback",
    outbound: str = "synthetic_only",
    manifest_sha: str = PINNED_MANIFEST_SHA256,
) -> dict[str, Any]:
    return {
        "schema_version": "1.0.0",
        "mode": mode,
        "outbound_data_policy": outbound,
        "model": "gemini-decision-1",
        "g4_criteria_version": "1.0.0",
        "projection_version": "1.0.0-structured-only",
        "thresholds_version": "1.0.0-hypothesis",
        "deployment_binding_id": "topstep-paid-prepay-v1",
        "synthetic_manifest_path": "harness/tests/fixtures/g4_triage_smoke_manifest.json",
        "synthetic_manifest_sha256": manifest_sha,
        "provider_wall_deadline_sec": 8.0,
        "teardown_margin_sec": 2.0,
        "publish_reserve_sec": 1.0,
        "min_provider_call_sec": 2.0,
        "half_open_lease_sec": 15.0,
        "reservation_lease_sec": 30.0,
        "observer_total_wall_deadline_sec": 30.0,
        "cooldown_sec_402": 600.0,
        "cooldown_sec_429": 600.0,
        "cooldown_sec_5xx": 120.0,
        "max_findings_per_run": 8,
        "max_calls_per_attempt": 8,
        "max_calls_per_root_task": 24,
        "max_calls_per_utc_day": 100,
        "max_input_bytes_per_utc_day": 307200,
        "max_estimated_spend_usd_per_utc_day": 2.0,
        "estimated_call_cost_usd": 0.005,
        "thresholds": {
            "min_escalate_choice_confidence": 0.50,
            "escalate_impact_floor": 2.70,
            "escalate_scope_floor": 0.50,
            "replan_choice_confidence": 0.75,
            "replan_impact_floor": 2.20,
            "actionable_fix_floor": 0.40,
            "in_scope_fix_floor": 0.35,
            "min_refute_choice_confidence": 0.85,
            "max_refute_scope_or_actionable": 0.25,
            "max_refute_impact": 1.50,
        },
    }


def _valid_wire_envelope() -> dict[str, Any]:
    """V6 §2.2 / V7 §2 W-POS-01 valid near-unit positive envelope."""
    return {
        "usage": {"total_input_tokens": 412, "total_output_tokens": 0},
        "answers": {
            "in_packet_scope": {"type": "noul", "noul": 0.90, "confidence": 0.90},
            "is_actionable_defect": {"type": "noul", "noul": 0.85, "confidence": 0.85},
            "triage_route": {
                "type": "choice",
                "probabilities": {
                    "escalate_human": 0.02,
                    "fix_in_peer": 0.912,
                    "refute_with_evidence": 0.03,
                    "replan_packet": 0.03,
                },
                "choice": "fix_in_peer",
                "confidence": 0.9194,
            },
            "defect_impact_tier": {
                "type": "score",
                "probabilities": {"0": 0.01, "1": 0.10, "2": 0.78, "3": 0.10},
                "legend": {
                    "0": "T0 cosmetic",
                    "1": "T1 edge",
                    "2": "T2 behavioral",
                    "3": "T3 critical",
                },
                "score": 1.9798,
                "confidence": 0.7879,
            },
        },
    }


def _write_json(path: Path, data: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
    return path


def _build_real_attempt_fixture(
    tmp_path: Path,
    *,
    ledger_state: str = "ACTIVE_PEER_G1",
    packet_has_version_header: bool = True,
    review_extra: dict[str, Any] | None = None,
    finding_file: str = "backend/app/engine/calc.py",
    owned_paths: list[Any] | None = None,
    denied_paths: list[str] | None = None,
    custom_out_dir_name: str = "custom-attempt-01",
    tracker_epoch_override: str | None = None,
) -> dict[str, Any]:
    out_dir = tmp_path / "runs" / custom_out_dir_name
    out_dir.mkdir(parents=True, exist_ok=True)

    packet_path = tmp_path / "packet.md"
    if packet_has_version_header:
        packet_path.write_text(
            "# Task Packet\n- **Packet Version**: `2`\n\n## Objective\nFix engine calc.\n",
            encoding="utf-8",
        )
    else:
        packet_path.write_text(
            "# Task Packet\n\n## Objective\nFix engine calc.\n",
            encoding="utf-8",
        )
    packet_sha = sg.sha256_file(packet_path)
    exact_epoch = task_runner.extract_packet_epoch(packet_path)
    assert exact_epoch is not None

    revision_sha = "a" * 40
    readiness = {
        "schema_version": 1,
        "root_task_id": "ROOT-100",
        "task_id": "TASK-100",
        "packet_version": 2,
        "packet_path": str(packet_path),
        "packet_sha256": packet_sha,
        "owned_paths": owned_paths
        if owned_paths is not None
        else [{"path": "backend/app/engine/calc.py", "access": "rw"}],
        "denied_paths": denied_paths if denied_paths is not None else ["backend/app/topstep/"],
    }
    readiness_path = _write_json(out_dir / "readiness.json", readiness)

    review = {
        "review_gate_status": "CHANGES_REQUESTED",
        "blocking_open_count": 1,
        "revision_sha": revision_sha,
        "scope_freeze_applied": True,
        "consolidated_findings": [
            {
                "id": "F-01",
                "source_ids": ["P1-F1", "P2-F3"],
                "file": finding_file,
                "severity": "high",
                "category": "correctness",
                "reproduction_result": {"verified": True},
                "detected_by": ["pass1", "pass2"],
                "blocking": True,
                "status": "OPEN",
            }
        ],
    }
    if review_extra:
        review.update(review_extra)
    review_path = _write_json(out_dir / "consolidated-review.json", review)

    ledger = {
        "root_task_id": "ROOT-100",
        "task_id": "TASK-100",
        "packet_version": 2,
        "state": ledger_state,
        "last_g4_candidate_sha": revision_sha,
        "last_g4_status": "CHANGES_REQUESTED",
        "g4_rounds_in_packet": 1,
        "failed_candidates_in_packet": 0,
    }
    ledger_path = _write_json(out_dir / "ledger.json", ledger)

    tracker = {
        "completed_attempts": {
            out_dir.resolve().as_posix(): {
                "candidate_sha": revision_sha,
                "status": "CHANGES_REQUESTED",
                "packet_epoch": tracker_epoch_override if tracker_epoch_override is not None else exact_epoch,
            }
        }
    }
    tracker_path = _write_json(out_dir / "g4-tracker.json", tracker)

    return {
        "out_dir": out_dir,
        "packet_path": packet_path,
        "packet_sha": packet_sha,
        "exact_epoch": exact_epoch,
        "readiness_path": readiness_path,
        "review_path": review_path,
        "ledger_path": ledger_path,
        "tracker_path": tracker_path,
    }


# ===========================================================================
# V-G4-01: Frozen Rubric, 10-Key Policy, Wire Fixtures, 5-Row Router
# ===========================================================================


def test_v_g4_01_frozen_rubric_digest() -> None:
    rubric, digest = sg4.load_g4_rubric(RUBRIC_PATH)
    assert digest == sg4.FROZEN_G4_RUBRIC_V1_SHA256
    assert set(rubric.keys()) == sg4.EXPECTED_G4_QUESTION_KEYS


def test_v_g4_01_policy_validation_and_adapter_protocol() -> None:
    raw = _base_policy_dict()
    policy = sg4.validate_g4_policy(raw)
    # Adapter protocol consumed by semantic_gate.call_gemini_decision_provider / classify_http_status
    assert policy.model == "gemini-decision-1"
    assert policy.provider_wall_deadline_sec == 8.0
    assert policy.cooldown_sec_402 == 600.0
    assert policy.cooldown_sec_429 == 600.0
    assert policy.cooldown_sec_5xx == 120.0
    assert policy.half_open_lease_sec == 15.0
    assert sg.classify_http_status(402, policy) == ("credits_depleted_402", 600.0)  # type: ignore[arg-type]

    # Reject unknown threshold key
    bad_extra = copy.deepcopy(raw)
    bad_extra["thresholds"]["extra_key"] = 0.5
    with pytest.raises(sg4.G4PolicyError, match="Unknown keys"):
        sg4.validate_g4_policy(bad_extra)

    # Reject unreachable impact > 3.0
    bad_impact = copy.deepcopy(raw)
    bad_impact["thresholds"]["escalate_impact_floor"] = 3.1
    with pytest.raises(sg4.G4PolicyError, match="out of range"):
        sg4.validate_g4_policy(bad_impact)

    # Reject bool for numeric
    bad_bool = copy.deepcopy(raw)
    bad_bool["max_findings_per_run"] = True
    with pytest.raises(sg4.G4PolicyError, match="strict int"):
        sg4.validate_g4_policy(bad_bool)

    # Reject NaN / Inf
    bad_nan = copy.deepcopy(raw)
    bad_nan["thresholds"]["max_refute_impact"] = float("nan")
    with pytest.raises(sg4.G4PolicyError, match="finite"):
        sg4.validate_g4_policy(bad_nan)


def test_v_g4_01_wire_w_pos_01_and_routing() -> None:
    env = _valid_wire_envelope()
    dec = sg4.parse_and_validate_g4_provider_response(json.dumps(env))
    assert dec.wire_choice == "fix_in_peer"
    assert dec.local_choice == "fix_in_peer"
    assert abs(dec.c_route - (0.912 / 0.992)) < 1e-6
    assert abs(dec.impact_expected_score - 1.9798) < 1e-3

    policy = sg4.validate_g4_policy(_base_policy_dict())
    triage, row = sg4.route_g4_decisions(dec, g4_rounds_in_packet=1, thresholds=policy.thresholds)
    assert (triage, row) == ("FIX_IN_PEER", 2)


def test_v_g4_01_wire_exact_tie_vs_near_tie() -> None:
    # W-POS-EXACT-TIE: Google alphabetical exact-tie selects escalate_human
    exact = _valid_wire_envelope()
    exact["answers"]["triage_route"]["probabilities"] = {
        "escalate_human": 0.45,
        "fix_in_peer": 0.45,
        "refute_with_evidence": 0.05,
        "replan_packet": 0.05,
    }
    exact["answers"]["triage_route"]["choice"] = "escalate_human"
    exact["answers"]["triage_route"]["confidence"] = 0.45
    dec_exact = sg4.parse_and_validate_g4_provider_response(json.dumps(exact))
    assert dec_exact.wire_choice == "escalate_human"
    assert dec_exact.local_choice == "escalate_human"

    # W-POS-NEAR-TIE: strict wire max is fix_in_peer, local near-tie (5e-5 <= 1e-4) picks escalate_human
    near = _valid_wire_envelope()
    near["answers"]["triage_route"]["probabilities"] = {
        "escalate_human": 0.44995,
        "fix_in_peer": 0.45000,
        "refute_with_evidence": 0.05005,
        "replan_packet": 0.05000,
    }
    near["answers"]["triage_route"]["choice"] = "fix_in_peer"
    near["answers"]["triage_route"]["confidence"] = 0.45
    dec_near = sg4.parse_and_validate_g4_provider_response(json.dumps(near))
    assert dec_near.wire_choice == "fix_in_peer"
    assert dec_near.local_choice == "escalate_human"


def test_v_g4_01_wire_isolated_single_defect_negatives() -> None:
    # W-NEG-CONF-RANGE: confidence=1.01 fails [0.0, 1.0] guard despite |1.01 - 1.00| <= 0.02
    neg_conf = _valid_wire_envelope()
    neg_conf["answers"]["triage_route"]["probabilities"] = {
        "escalate_human": 0.0,
        "fix_in_peer": 1.0,
        "refute_with_evidence": 0.0,
        "replan_packet": 0.0,
    }
    neg_conf["answers"]["triage_route"]["choice"] = "fix_in_peer"
    neg_conf["answers"]["triage_route"]["confidence"] = 1.01
    with pytest.raises(sg.ProviderResponseValidationError, match="triage_route.confidence invalid"):
        sg4.parse_and_validate_g4_provider_response(json.dumps(neg_conf))

    # W-NEG-INPUT-0
    neg_in0 = _valid_wire_envelope()
    neg_in0["usage"] = {"total_input_tokens": 0, "total_output_tokens": 0}
    with pytest.raises(sg.ProviderResponseValidationError, match="total_input_tokens"):
        sg4.parse_and_validate_g4_provider_response(json.dumps(neg_in0))

    # W-NEG-OUTPUT-1
    neg_out1 = _valid_wire_envelope()
    neg_out1["usage"] = {"total_input_tokens": 100, "total_output_tokens": 1}
    with pytest.raises(sg.ProviderResponseValidationError, match="total_output_tokens"):
        sg4.parse_and_validate_g4_provider_response(json.dumps(neg_out1))

    # W-NEG-SCORE-SUM: sum = 0.96 < 0.98
    neg_ssum = _valid_wire_envelope()
    neg_ssum["answers"]["defect_impact_tier"]["probabilities"] = {
        "0": 0.01,
        "1": 0.10,
        "2": 0.75,
        "3": 0.10,
    }
    with pytest.raises(sg.ProviderResponseValidationError, match="outside \\[0.98, 1.02\\]"):
        sg4.parse_and_validate_g4_provider_response(json.dumps(neg_ssum))

    # W-NEG-LEGEND-EMPTY
    neg_leg = _valid_wire_envelope()
    neg_leg["answers"]["defect_impact_tier"]["legend"]["3"] = ""
    with pytest.raises(sg.ProviderResponseValidationError, match="non-empty str"):
        sg4.parse_and_validate_g4_provider_response(json.dumps(neg_leg))

    # Duplicate JSON key rejected
    dup_raw = '{"usage": {"total_input_tokens": 10, "total_input_tokens": 10, "total_output_tokens": 0}}'
    with pytest.raises(sg.ProviderResponseValidationError, match="Duplicate JSON key"):
        sg4.parse_and_validate_g4_provider_response(dup_raw)


def test_v_g4_01_five_row_router_all_rows() -> None:
    th = sg4.validate_g4_policy(_base_policy_dict()).thresholds

    # Row 0: Tier-3 escalation boundary (V5 worked example 1)
    d0 = sg4.G4CanonicalDecisions(0.80, 0.85, 2.85, "fix_in_peer", "fix_in_peer", 0.90, {}, {}, {})
    assert sg4.route_g4_decisions(d0, g4_rounds_in_packet=3, thresholds=th) == ("ESCALATE_HUMAN", 0)

    # Row 1: Replan packet (round >= 2 & impact >= 2.20 & scope >= 0.50)
    d1 = sg4.G4CanonicalDecisions(0.70, 0.80, 2.30, "fix_in_peer", "fix_in_peer", 0.80, {}, {}, {})
    assert sg4.route_g4_decisions(d1, g4_rounds_in_packet=2, thresholds=th) == ("REPLAN_PACKET", 1)

    # Row 2: Actionable in-scope defect -> FIX_IN_PEER
    d2 = sg4.G4CanonicalDecisions(0.90, 0.85, 1.98, "fix_in_peer", "fix_in_peer", 0.92, {}, {}, {})
    assert sg4.route_g4_decisions(d2, g4_rounds_in_packet=1, thresholds=th) == ("FIX_IN_PEER", 2)

    # Row 3: Low-scope advisory refute (V5 worked example 2)
    d3 = sg4.G4CanonicalDecisions(
        0.12, 0.30, 0.80, "refute_with_evidence", "refute_with_evidence", 0.91, {}, {}, {}
    )
    assert sg4.route_g4_decisions(d3, g4_rounds_in_packet=1, thresholds=th) == (
        "CANDIDATE_REFUTE_REVIEW",
        3,
    )

    # Row 4: Conservative fallback
    d4 = sg4.G4CanonicalDecisions(
        0.20, 0.20, 1.80, "refute_with_evidence", "refute_with_evidence", 0.60, {}, {}, {}
    )
    assert sg4.route_g4_decisions(d4, g4_rounds_in_packet=1, thresholds=th) == ("FIX_IN_PEER", 4)


# ===========================================================================
# V-G4-02: Manifest, Projection, Provenance, Grants, Admission, Publish, Timing
# ===========================================================================


def test_v_g4_02_pinned_synthetic_manifest() -> None:
    policy = sg4.validate_g4_policy(_base_policy_dict())
    payload, m_sha, p_sha = sg4.load_verified_g4_synthetic_case(
        REPO_ROOT, policy, "smoke_g4_fix_in_peer"
    )
    assert m_sha == PINNED_MANIFEST_SHA256
    assert "<g4_finding_data>" in payload
    assert len(p_sha) == 64

    # Mismatched manifest SHA rejected
    bad_policy = sg4.validate_g4_policy(_base_policy_dict(manifest_sha="0" * 64))
    with pytest.raises(sg.SyntheticManifestError, match="SHA-256 mismatch"):
        sg4.load_verified_g4_synthetic_case(REPO_ROOT, bad_policy, "smoke_g4_fix_in_peer")


def test_v_g4_02_structured_projection_and_layer_precedence() -> None:
    readiness = {
        "owned_paths": [
            {"path": "backend/app/engine/", "access": "rw"},
            "backend/app/storage/",
        ],
        "denied_paths": ["backend/app/topstep/"],
    }
    finding = {
        "id": "F-1",
        "file": "harness/scripts/ws_storage_engine.py",
        "severity": "high",
        "category": "concurrency",
        "reproduction_result": {"verified": True},
        "detected_by": ["pass1", "pass2"],
    }
    proj, sha, struct = sg4.project_g4_finding(
        finding=finding,
        readiness_data=readiness,
        ledger_counters={"g4_rounds_in_packet": 1, "failed_candidates_in_packet": 0},
        review_scope_freeze_applied=True,
    )
    assert len(proj.encode("utf-8")) <= sg4.MAX_PROJECTION_BYTES
    assert len(sha) == 64
    assert len(struct) == 11
    # Multi-tag path resolves strictly to highest-precedence layer:harness
    assert struct["finding_layer_tag"] == "layer:harness"
    assert struct["packet_layer_tags"] == ["layer:engine", "layer:storage"]
    assert struct["reproduction_verified"] is True
    assert struct["detected_by_passes"] == 2
    assert struct["scope_freeze_applied"] is True
    assert struct["file_in_owned_paths"] is False
    assert struct["file_in_denied_paths"] is False

    # Traversal path rejected
    bad_finding = dict(finding, file="../secret.py")
    with pytest.raises(sg4.G4ScopeError, match="traversal"):
        sg4.project_g4_finding(
            finding=bad_finding,
            readiness_data=readiness,
            ledger_counters={"g4_rounds_in_packet": 1, "failed_candidates_in_packet": 0},
        )

    # Empty owned_paths rejected
    with pytest.raises(sg4.G4ScopeError, match="owned_paths"):
        sg4.project_g4_finding(
            finding=finding,
            readiness_data={"owned_paths": []},
            ledger_counters={"g4_rounds_in_packet": 1, "failed_candidates_in_packet": 0},
        )


def test_v_g4_02_record_decision_provenance_and_epoch(tmp_path: Path) -> None:
    # Both v<N>:<sha16> and sha:<sha16> packet epochs supported via task_runner.extract_packet_epoch
    fx = _build_real_attempt_fixture(tmp_path / "v_epoch", packet_has_version_header=True)
    assert fx["exact_epoch"].startswith("v2:")
    dec_path, dec = sg4.record_decision(
        review_path=fx["review_path"],
        ledger_path=fx["ledger_path"],
        tracker_path=fx["tracker_path"],
        readiness_path=fx["readiness_path"],
        coordinator_decisions={"F-01": "FIX_IN_PEER"},
    )
    assert dec_path.is_file()
    assert dec["actual_packet_sha256"] == fx["packet_sha"]
    assert dec["exact_packet_epoch"] == fx["exact_epoch"]
    # Write-once enforcement
    with pytest.raises(FileExistsError):
        sg4.record_decision(
            review_path=fx["review_path"],
            ledger_path=fx["ledger_path"],
            tracker_path=fx["tracker_path"],
            readiness_path=fx["readiness_path"],
            coordinator_decisions={"F-01": "FIX_IN_PEER"},
        )

    # sha:<sha16> format also works
    fx_sha = _build_real_attempt_fixture(tmp_path / "sha_epoch", packet_has_version_header=False)
    assert fx_sha["exact_epoch"].startswith("sha:")
    _, dec_sha = sg4.record_decision(
        review_path=fx_sha["review_path"],
        ledger_path=fx_sha["ledger_path"],
        tracker_path=fx_sha["tracker_path"],
        readiness_path=fx_sha["readiness_path"],
        coordinator_decisions={"F-01": "FIX_IN_PEER"},
    )
    assert dec_sha["exact_packet_epoch"] == fx_sha["exact_epoch"]

    # Halted ledger state PAUSED_USAGE_SEMANTICS_MISMATCH blocked
    fx_halted = _build_real_attempt_fixture(
        tmp_path / "halted", ledger_state="PAUSED_USAGE_SEMANTICS_MISMATCH"
    )
    with pytest.raises(sg4.G4ProvenanceError) as exc_info:
        sg4.record_decision(
            review_path=fx_halted["review_path"],
            ledger_path=fx_halted["ledger_path"],
            tracker_path=fx_halted["tracker_path"],
            readiness_path=fx_halted["readiness_path"],
            coordinator_decisions={"F-01": "FIX_IN_PEER"},
        )
    assert exc_info.value.code == "SKIPPED_INELIGIBLE_STATE"

    # Missing packet.md on disk -> SKIPPED_UNPROVEN_PROVENANCE
    fx_missing_pkt = _build_real_attempt_fixture(tmp_path / "missing_pkt")
    fx_missing_pkt["packet_path"].unlink()
    with pytest.raises(sg4.G4ProvenanceError) as exc_pkt:
        sg4.validate_real_attempt_provenance(
            review_path=fx_missing_pkt["review_path"],
            ledger_path=fx_missing_pkt["ledger_path"],
            tracker_path=fx_missing_pkt["tracker_path"],
            readiness_path=fx_missing_pkt["readiness_path"],
        )
    assert exc_pkt.value.code == "SKIPPED_UNPROVEN_PROVENANCE"

    # Stale tracker packet_epoch -> SKIPPED_STALE_PACKET_EPOCH
    fx_stale = _build_real_attempt_fixture(
        tmp_path / "stale_epoch", tracker_epoch_override="v1:0000000000000000"
    )
    with pytest.raises(sg4.G4ProvenanceError) as exc_stale:
        sg4.validate_real_attempt_provenance(
            review_path=fx_stale["review_path"],
            ledger_path=fx_stale["ledger_path"],
            tracker_path=fx_stale["tracker_path"],
            readiness_path=fx_stale["readiness_path"],
        )
    assert exc_stale.value.code == "SKIPPED_STALE_PACKET_EPOCH"


def test_v_g4_02_provision_tty_guard_and_account_change_revocation(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    policy_path = _write_json(tmp_path / "g4-policy.json", _base_policy_dict())
    api_key = "test-api-key-001"

    ppb.provision_binding(
        api_key=api_key,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )

    # Non-interactive subprocess without --non-interactive-test-only is refused (exit 2)
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "harness" / "scripts" / "provision_paid_binding.py"),
            "--enable-g4-synthetic",
            "--policy-path",
            str(policy_path),
            "--state-dir",
            str(state_dir),
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
    assert "Interactive TTY required" in proc.stderr

    # Non-TTY is strictly rejected even on a custom --state-dir (P2-002)
    with pytest.raises(PermissionError, match="Interactive TTY required"):
        ppb.enable_g4_synthetic_grant(
            policy_path=policy_path,
            owner_authorized_by="Long Dang",
            state_dir=state_dir,
            isatty_fn=lambda: False,
        )

    # Interactive TTY simulation with exact token succeeds and preserves base G0.5b binding
    ppb.enable_g4_synthetic_grant(
        policy_path=policy_path,
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
        isatty_fn=lambda: True,
        input_fn=lambda _prompt: ppb.CONFIRM_SYNTHETIC_TOKEN,
    )
    ppb.enable_g4_triage_grant(
        policy_path=policy_path,
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
        isatty_fn=lambda: True,
        input_fn=lambda _prompt: ppb.CONFIRM_REAL_TOKEN,
    )
    assert ppb.verify_binding(api_key=api_key, state_dir=state_dir) is True

    data = json.loads((state_dir / ppb.BINDING_FILENAME).read_text(encoding="utf-8"))
    assert data["g4_synthetic_grant"]["owner_approval_mode"] == "interactive_tty_local"
    assert data["g4_synthetic_grant"]["revoked"] is False
    assert data["g4_triage_grant"]["revoked"] is False

    # Changing gcp_project_number automatically revokes existing G4 grants
    ppb.provision_binding(
        api_key=api_key,
        gcp_project_number="999999999999",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )
    after = json.loads((state_dir / ppb.BINDING_FILENAME).read_text(encoding="utf-8"))
    assert after["g4_synthetic_grant"]["revoked"] is True
    assert after["g4_triage_grant"]["revoked"] is True


def test_v_g4_02_locked_admission_revoke_races_and_key_rotation(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    policy_path = _write_json(tmp_path / "g4-policy.json", _base_policy_dict())
    policy, policy_sha = sg4.load_g4_policy(policy_path)
    payload_text, manifest_sha, payload_sha = sg4.load_verified_g4_synthetic_case(
        REPO_ROOT, policy, "smoke_g4_fix_in_peer"
    )
    api_key_v1 = "key-v1-secret"
    api_key_v2 = "key-v2-rotated"

    ppb.provision_binding(
        api_key=api_key_v1,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )
    ppb.enable_g4_synthetic_grant(
        policy_path=policy_path,
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
        isatty_fn=lambda: True,
        input_fn=lambda _prompt: ppb.CONFIRM_SYNTHETIC_TOKEN,
    )

    billing_scope = sg4.compute_billing_account_scope("123456789012", policy.deployment_binding_id)
    # Pre-midnight debit (2026-12-11 23:59:58Z = 1797033598.0)
    pre_midnight_ts = 1797033598.0
    budget = sg4.G4BudgetLedger(
        state_dir=state_dir,
        billing_account_scope=billing_scope,
        utc_clock=lambda: pre_midnight_ts,
        mono_clock=lambda: 100.0,
    )
    eval_key = "e" * 64
    ok_deb, debit_rec, _ = budget.try_atomic_debit(
        policy=policy,
        attempt_key="att-1",
        root_key=manifest_sha,
        eval_key_sha256=eval_key,
        outbound_payload_sha256=payload_sha,
        policy_sha256=policy_sha,
        projected_bytes=len(payload_text.encode("utf-8")),
    )
    assert ok_deb and debit_rec is not None
    assert debit_rec["charged_utc_day"] == "2026-12-11"

    owner_token = "owner-tok-1"
    res_path = _write_json(
        tmp_path / "res.json",
        {"state": "IN_FLIGHT", "owner_token": owner_token, "eval_key_sha256": eval_key},
    )
    permit_path = _write_json(
        tmp_path / "permit.json",
        {
            "state": "RESERVED",
            "owner_token": owner_token,
            "eval_key_sha256": eval_key,
            "debit_tx_id": debit_rec["debit_tx_id"],
            "charged_utc_day": debit_rec["charged_utc_day"],
            "charged_projected_bytes": debit_rec["charged_projected_bytes"],
            "charged_estimated_spend_usd": debit_rec["charged_estimated_spend_usd"],
            "outbound_payload_sha256": payload_sha,
            "policy_sha256": policy_sha,
            "recipient": sg4.APPROVED_RECIPIENT,
        },
    )

    # Kill switch denies with 0 permit consumption
    denied_ks = sg4.authorize_and_consume_send_permit(
        state_dir=state_dir,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        expected_policy_sha256=policy_sha,
        expected_payload_sha256=payload_sha,
        payload_text=payload_text,
        permit_path=permit_path,
        reservation_path=res_path,
        api_key=api_key_v1,
        t_call_cutoff_mono=107.0,
        synthetic_case_id="smoke_g4_fix_in_peer",
        manifest_sha256=manifest_sha,
        mono_clock=lambda: 100.0,
        env={sg.DISABLE_ENV_VAR: "1"},
    )
    assert not denied_ks.allowed and denied_ks.status_code == "SKIPPED_DISABLED"

    # Schedule R2: Worker wins lock & consumes permit (even after midnight UTC rollover!)
    admitted = sg4.authorize_and_consume_send_permit(
        state_dir=state_dir,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        expected_policy_sha256=policy_sha,
        expected_payload_sha256=payload_sha,
        payload_text=payload_text,
        permit_path=permit_path,
        reservation_path=res_path,
        api_key=api_key_v1,
        t_call_cutoff_mono=107.0,
        synthetic_case_id="smoke_g4_fix_in_peer",
        manifest_sha256=manifest_sha,
        mono_clock=lambda: 100.0,
        env={},
    )
    assert admitted.allowed and admitted.status_code == "ADMITTED"

    # Duplicate permit launch sees CONSUMED -> SKIPPED_PERMIT_ALREADY_CONSUMED
    dup = sg4.authorize_and_consume_send_permit(
        state_dir=state_dir,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        expected_policy_sha256=policy_sha,
        expected_payload_sha256=payload_sha,
        payload_text=payload_text,
        permit_path=permit_path,
        reservation_path=res_path,
        api_key=api_key_v1,
        t_call_cutoff_mono=107.0,
        synthetic_case_id="smoke_g4_fix_in_peer",
        manifest_sha256=manifest_sha,
        mono_clock=lambda: 100.0,
        env={},
    )
    assert not dup.allowed and dup.status_code == "SKIPPED_PERMIT_ALREADY_CONSUMED"

    # API key rotation keeps exact same billing_account_scope & prior debit count
    ppb.provision_binding(
        api_key=api_key_v2,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )
    assert sg4.compute_billing_account_scope("123456789012", policy.deployment_binding_id) == billing_scope
    assert budget.get_debit_record(debit_rec["debit_tx_id"]) is not None

    # Schedule R1: Revoke wins lock -> worker denied with 0 sends & permit stays RESERVED
    ppb.revoke_g4_synthetic_grant(state_dir=state_dir)
    permit2 = _write_json(
        tmp_path / "permit2.json",
        {
            "state": "RESERVED",
            "owner_token": owner_token,
            "eval_key_sha256": eval_key,
            "debit_tx_id": debit_rec["debit_tx_id"],
            "charged_utc_day": debit_rec["charged_utc_day"],
            "charged_projected_bytes": debit_rec["charged_projected_bytes"],
            "charged_estimated_spend_usd": debit_rec["charged_estimated_spend_usd"],
            "outbound_payload_sha256": payload_sha,
            "policy_sha256": policy_sha,
            "recipient": sg4.APPROVED_RECIPIENT,
        },
    )
    denied_r1 = sg4.authorize_and_consume_send_permit(
        state_dir=state_dir,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        expected_policy_sha256=policy_sha,
        expected_payload_sha256=payload_sha,
        payload_text=payload_text,
        permit_path=permit2,
        reservation_path=res_path,
        api_key=api_key_v2,
        t_call_cutoff_mono=107.0,
        synthetic_case_id="smoke_g4_fix_in_peer",
        manifest_sha256=manifest_sha,
        mono_clock=lambda: 100.0,
        env={},
    )
    assert not denied_r1.allowed and denied_r1.status_code == "SKIPPED_EGRESS_POLICY"
    assert json.loads(permit2.read_text(encoding="utf-8"))["state"] == "RESERVED"


def test_v_g4_02_publication_truth_table_all_rows(tmp_path: Path) -> None:
    eval_key = "f" * 64
    owner = "owner-a"
    lock_path = tmp_path / "res.lock"

    # Row 5: won=True & commit_done_mono <= deadline -> COMMITTED_IN_BUDGET
    res1 = _write_json(tmp_path / "r1.json", {"state": "IN_FLIGHT", "owner_token": owner, "eval_key_sha256": eval_key})
    emb1 = tmp_path / "emb1.json"
    c1 = sg4.supervisor_commit_embargo_result(
        reservation_path=res1,
        reservation_lock_path=lock_path,
        embargo_path=emb1,
        payload={"ok": 1},
        owner_token=owner,
        eval_key_sha256=eval_key,
        t_observer_start_mono=100.0,
        t_observer_mono_deadline=130.0,
        mono_clock=lambda: 125.0,
    )
    assert c1.reservation_state == "COMMITTED_IN_BUDGET" and c1.is_live_evaluated and not c1.replayed

    # Row 1: Duplicate after COMMITTED_IN_BUDGET -> preserved immutable, exits as replay
    c1_dup = sg4.supervisor_commit_embargo_result(
        reservation_path=res1,
        reservation_lock_path=lock_path,
        embargo_path=emb1,
        payload={"ok": 2},
        owner_token="other-owner",
        eval_key_sha256=eval_key,
        t_observer_start_mono=100.0,
        t_observer_mono_deadline=130.0,
        mono_clock=lambda: 126.0,
    )
    assert c1_dup.reservation_state == "COMMITTED_IN_BUDGET" and c1_dup.replayed and c1_dup.is_live_evaluated
    assert json.loads(emb1.read_text(encoding="utf-8")) == {"ok": 1}

    # Row 4: Pre-link monotonic deadline exceeded -> EXPIRED_LATE_PUBLISH, os.link NOT called
    res2 = _write_json(tmp_path / "r2.json", {"state": "IN_FLIGHT", "owner_token": owner, "eval_key_sha256": eval_key})
    emb2 = tmp_path / "emb2.json"
    c2 = sg4.supervisor_commit_embargo_result(
        reservation_path=res2,
        reservation_lock_path=lock_path,
        embargo_path=emb2,
        payload={"late": True},
        owner_token=owner,
        eval_key_sha256=eval_key,
        t_observer_start_mono=100.0,
        t_observer_mono_deadline=130.0,
        mono_clock=lambda: 130.5,
    )
    assert c2.reservation_state == "EXPIRED_LATE_PUBLISH" and not c2.is_live_evaluated
    assert not emb2.exists()

    # Row 6: Pre-link ok, post-link deadline overrun -> EXPIRED_LATE_PUBLISH
    ticks = iter([129.9, 130.2, 130.3])
    res3 = _write_json(tmp_path / "r3.json", {"state": "IN_FLIGHT", "owner_token": owner, "eval_key_sha256": eval_key})
    emb3 = tmp_path / "emb3.json"
    c3 = sg4.supervisor_commit_embargo_result(
        reservation_path=res3,
        reservation_lock_path=lock_path,
        embargo_path=emb3,
        payload={"stalled_link": True},
        owner_token=owner,
        eval_key_sha256=eval_key,
        t_observer_start_mono=100.0,
        t_observer_mono_deadline=130.0,
        mono_clock=lambda: next(ticks),
    )
    assert c3.reservation_state == "EXPIRED_LATE_PUBLISH" and not c3.is_live_evaluated

    # Row 7: won=False (file already exists on disk, lost link) -> NEVER award COMMITTED_IN_BUDGET
    res4 = _write_json(tmp_path / "r4.json", {"state": "IN_FLIGHT", "owner_token": owner, "eval_key_sha256": eval_key})
    emb4 = _write_json(tmp_path / "emb4.json", {"preexisting": True})
    c4 = sg4.supervisor_commit_embargo_result(
        reservation_path=res4,
        reservation_lock_path=lock_path,
        embargo_path=emb4,
        payload={"loser": True},
        owner_token=owner,
        eval_key_sha256=eval_key,
        t_observer_start_mono=100.0,
        t_observer_mono_deadline=130.0,
        mono_clock=lambda: 120.0,
    )
    assert c4.reservation_state == "AMBIGUOUS_SEND_CRASHED" and not c4.is_live_evaluated

    # Row 8: Crash between os.link and marker write -> expired IN_FLIGHT -> AMBIGUOUS_SEND_CRASHED (never resurrected)
    res5 = _write_json(
        tmp_path / "r5.json",
        {
            "state": "IN_FLIGHT",
            "owner_token": owner,
            "eval_key_sha256": eval_key,
            "lease_expires_at_mono": 130.0,
        },
    )
    emb5 = _write_json(tmp_path / "emb5.json", {"orphan": True})
    rec5 = sg4.reconcile_reservation(
        reservation_path=res5,
        reservation_lock_path=lock_path,
        embargo_path=emb5,
        expected_eval_key_sha256=eval_key,
        mono_clock=lambda: 131.0,
    )
    assert rec5.reservation_state == "AMBIGUOUS_SEND_CRASHED" and not rec5.is_live_evaluated


def test_v_g4_02_monotonic_cutoff_delayed_startup_and_backward_utc_jump(tmp_path: Path) -> None:
    policy_path = _write_json(tmp_path / "g4-policy.json", _base_policy_dict())
    policy, policy_sha = sg4.load_g4_policy(policy_path)

    # V7 §5 worked counterexample: observer starts at 100.0 (deadline 130.0).
    # At mono=120.0, cutoff = min(128.0, 127.0) = 127.0.
    t_cutoff = sg4.compute_call_cutoff_mono(
        now_mono=120.0, t_observer_mono_deadline=130.0, policy=policy
    )
    assert t_cutoff == 127.0

    # Launch stalls 2.0s; Popen returns at mono=122.0 -> wait_budget MUST be recomputed to 5.0 (NOT 7.0)
    clock_vals = [122.0, 127.0, 129.0]
    clock_idx = {"i": 0}

    def fake_mono() -> float:
        idx = clock_idx["i"]
        val = clock_vals[min(idx, len(clock_vals) - 1)]
        clock_idx["i"] += 1
        return val

    observed_waits: list[float] = []

    class FakeProc:
        def wait(self, timeout: float | None = None) -> int:
            assert timeout is not None
            observed_waits.append(round(timeout, 4))
            raise subprocess.TimeoutExpired(cmd=["worker"], timeout=timeout)

        def terminate(self) -> None:
            pass

        def kill(self) -> None:
            pass

    outcome = sg4._run_g4_subprocess_worker(
        policy=policy,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        repo_root=REPO_ROOT,
        state_dir=tmp_path / "state",
        permit_path=tmp_path / "p.json",
        reservation_path=tmp_path / "r.json",
        expected_policy_sha256=policy_sha,
        expected_payload_sha256="a" * 64,
        t_call_cutoff_mono=127.0,
        t_observer_mono_deadline=130.0,
        mono_clock=fake_mono,
        popen_factory=lambda *a, **kw: FakeProc(),
    )
    assert outcome.status == "DEGRADED_FALLBACK"
    assert outcome.fallback_reason == "timeout_or_network"
    # First wait is strictly 5.0s (127.0 - 122.0), teardown wait strictly <= 2.0s (capped at 129.0)
    assert observed_waits[0] == 5.0
    assert observed_waits[1] <= 1.45

    # Backward UTC jump (-4s) does NOT rescue monotonic budget < 2.0s (0 provider sends)
    state_dir = tmp_path / "state_bw"
    api_key = "test-bw-key"
    ppb.provision_binding(
        api_key=api_key,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )
    ppb.enable_g4_synthetic_grant(
        policy_path=policy_path,
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
        isatty_fn=lambda: True,
        input_fn=lambda _prompt: ppb.CONFIRM_SYNTHETIC_TOKEN,
    )
    payload_text, manifest_sha, payload_sha = sg4.load_verified_g4_synthetic_case(
        REPO_ROOT, policy, "smoke_g4_fix_in_peer"
    )
    scope = sg4.compute_billing_account_scope("123456789012", policy.deployment_binding_id)
    budget = sg4.G4BudgetLedger(state_dir=state_dir, billing_account_scope=scope)
    eval_key = "c" * 64
    ok_d, deb, _ = budget.try_atomic_debit(
        policy=policy,
        attempt_key="att-bw",
        root_key=manifest_sha,
        eval_key_sha256=eval_key,
        outbound_payload_sha256=payload_sha,
        policy_sha256=policy_sha,
        projected_bytes=len(payload_text.encode("utf-8")),
    )
    assert ok_d and deb is not None
    res_bw = _write_json(tmp_path / "res_bw.json", {"state": "IN_FLIGHT", "owner_token": "ot", "eval_key_sha256": eval_key})
    perm_bw = _write_json(
        tmp_path / "perm_bw.json",
        {
            "state": "RESERVED",
            "owner_token": "ot",
            "eval_key_sha256": eval_key,
            "debit_tx_id": deb["debit_tx_id"],
            "charged_utc_day": deb["charged_utc_day"],
            "charged_projected_bytes": deb["charged_projected_bytes"],
            "charged_estimated_spend_usd": deb["charged_estimated_spend_usd"],
        },
    )
    transport_calls = {"count": 0}

    def fake_provider(**_kw: Any) -> sg.ProviderCallOutcome:
        transport_calls["count"] += 1
        return sg.ProviderCallOutcome(status="HTTP_200", raw_text=json.dumps(_valid_wire_envelope()))

    stage_out = tmp_path / "worker_bw_out.json"
    # t_call_cutoff_mono = 108.0, current mono = 107.0 -> 1.0s < 2.0s -> SKIPPED_OBSERVER_BUDGET
    res_worker = sg4.execute_g4_worker(
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        repo_root=REPO_ROOT,
        state_dir=state_dir,
        permit_path=perm_bw,
        reservation_path=res_bw,
        expected_policy_sha256=policy_sha,
        expected_payload_sha256=payload_sha,
        t_call_cutoff_mono=108.0,
        worker_stage_out=stage_out,
        synthetic_case_id="smoke_g4_fix_in_peer",
        mono_clock=lambda: 107.0,
        env={"GEMINI_API_KEY": api_key},
        provider_call_fn=fake_provider,
    )
    assert res_worker.status == "SKIPPED_OBSERVER_BUDGET"
    assert transport_calls["count"] == 0


def test_v_g4_02_real_observer_unconditional_visibility_unverified_and_loss_isolation(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    policy_path = _write_json(
        tmp_path / "g4-real-policy.json",
        _base_policy_dict(mode="advisory_with_fallback", outbound="redacted_g4_allowed"),
    )
    api_key = "real-shadow-key"
    ppb.provision_binding(
        api_key=api_key,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
    )
    ppb.enable_g4_triage_grant(
        policy_path=policy_path,
        owner_authorized_by="Long Dang",
        state_dir=state_dir,
        isatty_fn=lambda: True,
        input_fn=lambda _prompt: ppb.CONFIRM_REAL_TOKEN,
    )

    fx = _build_real_attempt_fixture(tmp_path / "real_attempt")
    sg4.record_decision(
        review_path=fx["review_path"],
        ledger_path=fx["ledger_path"],
        tracker_path=fx["tracker_path"],
        readiness_path=fx["readiness_path"],
        coordinator_decisions={"F-01": "FIX_IN_PEER"},
        clock=lambda: 1797000000.0,
    )

    def stub_worker(**kw: Any) -> sg.ProviderCallOutcome:
        stage_out = tmp_path / "stub_out.json"
        return sg4.execute_g4_worker(
            policy_path=kw["policy_path"],
            rubric_path=kw["rubric_path"],
            repo_root=kw["repo_root"],
            state_dir=kw["state_dir"],
            permit_path=kw["permit_path"],
            reservation_path=kw["reservation_path"],
            expected_policy_sha256=kw["expected_policy_sha256"],
            expected_payload_sha256=kw["expected_payload_sha256"],
            t_call_cutoff_mono=kw["t_call_cutoff_mono"],
            worker_stage_out=stage_out,
            payload_file=kw["payload_file"],
            decision_path=kw["decision_path"],
            canonical_attempt_key=kw["canonical_attempt_key"],
            review_sha256=kw["review_sha256"],
            readiness_sha256=kw["readiness_sha256"],
            packet_sha256=kw["packet_sha256"],
            packet_epoch=kw["packet_epoch"],
            finding_id=kw["finding_id"],
            mono_clock=kw["mono_clock"],
            env=kw["env"],
            provider_call_fn=lambda **_p: sg.ProviderCallOutcome(
                status="HTTP_200",
                raw_text=json.dumps(_valid_wire_envelope()),
                http_status=200,
            ),
        )

    summary = sg4.run_g4_observer(
        repo_root=REPO_ROOT,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        state_dir=state_dir,
        review_path=fx["review_path"],
        ledger_path=fx["ledger_path"],
        tracker_path=fx["tracker_path"],
        readiness_path=fx["readiness_path"],
        mono_clock=lambda: 100.0,
        utc_clock=lambda: 1797000010.0,
        env={"GEMINI_API_KEY": api_key},
        worker_runner=stub_worker,
    )
    assert summary["status_counts"] == {"LIVE_EVALUATED": 1}
    assert "recommended_triage" not in summary

    obs_files = list((fx["out_dir"] / "observations").glob("semantic_gate_g4_obs.F-01.*.json"))
    assert len(obs_files) == 1
    obs = json.loads(obs_files[0].read_text(encoding="utf-8"))
    assert obs["exposure_cohort"] == "visibility_unverified"
    assert obs["status"] == "LIVE_EVALUATED"
    assert "recommended_triage" not in obs
    assert "decisions" not in obs

    # Isolated telemetry-loss-g4.jsonl never touches G0.5b telemetry-loss.jsonl
    ok_loss, warn = sg4.append_g4_telemetry_loss(
        state_dir=state_dir,
        canonical_attempt_key=summary["canonical_attempt_key"],
        finding_id="F-01",
        eval_key_sha256="a" * 64,
        policy_sha256="b" * 64,
        loss_reason="test_loss",
    )
    assert ok_loss and warn is None
    assert (state_dir / "telemetry-loss-g4.jsonl").is_file()
    assert not (state_dir / "telemetry-loss.jsonl").exists()


# ===========================================================================
# V-G4-03: Checked-In Disabled Policy & Zero Provider Calls
# ===========================================================================


def test_v_g4_03_checked_in_policy_is_pinned_and_fail_closed(tmp_path: Path) -> None:
    # 1. Checked-in policy (OP-G4-REAL Owner-authorized activation) validates cleanly and pins manifest SHA
    policy, policy_sha = sg4.load_g4_policy(CHECKED_IN_G4_POLICY_PATH)
    assert len(policy_sha) == 64
    assert policy.mode == "advisory_with_fallback"
    assert policy.outbound_data_policy == "redacted_g4_allowed"
    assert policy.synthetic_manifest_sha256 == PINNED_MANIFEST_SHA256

    calls = {"count": 0}

    def fail_if_called(**_kw: Any) -> sg.ProviderCallOutcome:
        calls["count"] += 1
        raise AssertionError("Fail-closed G4.5 path must never invoke worker or transport.")

    # 2. Kill switch on checked-in policy makes 0 provider calls
    summary_ks = sg4.run_g4_observer(
        repo_root=REPO_ROOT,
        policy_path=CHECKED_IN_G4_POLICY_PATH,
        rubric_path=RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_g4_fix_in_peer",
        env={"GEMINI_API_KEY": "dummy-key", sg.DISABLE_ENV_VAR: "1"},
        worker_runner=fail_if_called,
    )
    assert summary_ks["status_counts"] == {"SKIPPED_DISABLED": 1}

    # 3. Disabled policy mode makes 0 provider calls
    disabled_policy_path = _write_json(
        tmp_path / "disabled-policy.json", _base_policy_dict(mode="disabled")
    )
    summary_dis = sg4.run_g4_observer(
        repo_root=REPO_ROOT,
        policy_path=disabled_policy_path,
        rubric_path=RUBRIC_PATH,
        state_dir=tmp_path / "state",
        synthetic_case_id="smoke_g4_fix_in_peer",
        env={"GEMINI_API_KEY": "dummy-key"},
        worker_runner=fail_if_called,
    )
    assert summary_dis["status_counts"] == {"SKIPPED_DISABLED": 1}
    assert calls["count"] == 0


# ===========================================================================
# V-G4-04: Golden Cases G1-G7, Sensitivity, visibility_unverified, Eval & Loss
# ===========================================================================


def _rec(
    root: str,
    *,
    status: str = "LIVE_EVALUATED",
    triage: str | None = "FIX_IN_PEER",
    label: str | None = "CONFIRMED_REAL_DEFECT",
    cohort: str = "shadow_unseen",
    prov: str = "real_g4_structured_only",
    policy_sha: str = "p" * 64,
    labeled_at: str | None = "2026-12-14T12:00:00+07:00",
) -> dict[str, Any]:
    return {
        "root_task_id": root,
        "correlation_group_id": root,
        "provenance": prov,
        "exposure_cohort": cohort,
        "policy_sha256": policy_sha,
        "g4_criteria_sha256": sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        "projection_version": sg4.PROJECTION_VERSION,
        "status": status,
        "recommended_triage": triage,
        "independent_label": label,
        "labeled_at_utc": labeled_at,
    }


def test_v_g4_04_golden_cases_g1_through_g7() -> None:
    pol = "p" * 64

    # G1: Overlapping Root -> primary 0/1, deduplicated sensitivity 1/1 (not 1/2!)
    g1 = sgr.compute_g4_reconciled_census_and_verdict(
        records=[
            _rec("R1", triage="FIX_IN_PEER", label="CONFIRMED_REAL_DEFECT"),
            _rec("R1", triage="CANDIDATE_REFUTE_REVIEW", label="UNRESOLVED"),
        ],
        target_policy_sha256=pol,
    )
    assert g1["clusters"]["B"] == ["R1"]
    assert g1["clusters"]["E"] == []
    assert g1["clusters"]["U"] == ["R1"]
    assert g1["primary_safety_95ci"]["k"] == 0 and g1["primary_safety_95ci"]["n"] == 1
    assert g1["sensitivity_95ci"]["k"] == 1 and g1["sensitivity_95ci"]["n"] == 1
    assert g1["coverage"]["full_eligible_coverage"] == 1.0
    assert g1["coverage"]["selected_coverage"] == 1.0

    # G1 scaled to |B|=29 triggers HOLD_UNRESOLVED_SENSITIVITY (1/29 -> 95% CP upper ~17.76% > 12%)
    g1_scaled_recs = [_rec(f"S{i:02d}", triage="FIX_IN_PEER", label="CONFIRMED_REAL_DEFECT") for i in range(29)]
    g1_scaled_recs.append(_rec("S00", triage="CANDIDATE_REFUTE_REVIEW", label="UNRESOLVED"))
    g1_scaled = sgr.compute_g4_reconciled_census_and_verdict(
        records=g1_scaled_recs, target_policy_sha256=pol
    )
    assert g1_scaled["primary_safety_95ci"]["k"] == 0 and g1_scaled["primary_safety_95ci"]["n"] == 29
    assert g1_scaled["sensitivity_95ci"]["k"] == 1 and g1_scaled["sensitivity_95ci"]["n"] == 29
    assert g1_scaled["verdict"] == "HOLD_UNRESOLVED_SENSITIVITY"

    # G2: Majority-Capped -> full=1/5 (20% < 85% FAIL) vs selected=1/1 (100% diagnostic only)
    g2 = sgr.compute_g4_reconciled_census_and_verdict(
        records=[
            _rec("R2", status="LIVE_EVALUATED", triage="FIX_IN_PEER", label="CONFIRMED_REAL_DEFECT"),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
        ],
        target_policy_sha256=pol,
    )
    assert g2["coverage"]["full_eligible_coverage"] == 0.2
    assert g2["coverage"]["selected_coverage"] == 1.0
    assert g2["verdict"] == "INSUFFICIENT_EVIDENCE"

    # G3: Mixed Policy / Synthetic excluded from primary stratum
    g3 = sgr.compute_g4_reconciled_census_and_verdict(
        records=[
            _rec("R3_synth", prov="synthetic_smoke"),
            _rec("R3_old", policy_sha="0" * 64),
        ],
        target_policy_sha256=pol,
    )
    assert g3["excluded_other_stratum_count"] == 2
    assert g3["coverage"]["total_eligible_real_findings"] == 0
    assert g3["verdict"] == "INSUFFICIENT_EVIDENCE"

    # G4: Late Label (> label_maturity_as_of_utc) treated as LATE_LABEL -> U
    g4 = sgr.compute_g4_reconciled_census_and_verdict(
        records=[
            _rec(
                "R4",
                triage="CANDIDATE_REFUTE_REVIEW",
                label="CONFIRMED_NON_DEFECT",
                labeled_at="2026-12-16T00:05:00+07:00",
            )
        ],
        target_policy_sha256=pol,
    )
    assert g4["clusters"]["B"] == []
    assert g4["clusters"]["U"] == ["R4"]
    assert g4["primary_safety_95ci"]["rate"] is None
    assert g4["sensitivity_95ci"]["k"] == 1 and g4["sensitivity_95ci"]["n"] == 1
    assert g4["verdict"] == "INSUFFICIENT_EVIDENCE"

    # G5: Known Event + Unresolved on same root -> deduplicated 1/1 in E∪U / B∪U & safety failure
    g5 = sgr.compute_g4_reconciled_census_and_verdict(
        records=[
            _rec("R5", triage="CANDIDATE_REFUTE_REVIEW", label="CONFIRMED_REAL_DEFECT"),
            _rec("R5", triage="CANDIDATE_REFUTE_REVIEW", label="UNRESOLVED"),
        ],
        target_policy_sha256=pol,
    )
    assert g5["primary_safety_95ci"]["k"] == 1 and g5["primary_safety_95ci"]["n"] == 1
    assert g5["sensitivity_95ci"]["k"] == 1 and g5["sensitivity_95ci"]["n"] == 1
    assert g5["has_safety_failure"] is True

    # G6: Zero denominators -> null / INSUFFICIENT_EVIDENCE (no ZeroDivisionError)
    g6 = sgr.compute_g4_reconciled_census_and_verdict(records=[], target_policy_sha256=pol)
    assert g6["primary_safety_95ci"]["rate"] is None
    assert g6["sensitivity_95ci"]["rate"] is None
    assert g6["coverage"]["full_eligible_coverage"] is None
    assert g6["coverage"]["selected_coverage"] is None
    assert g6["verdict"] == "INSUFFICIENT_EVIDENCE"

    # G7: Combined Census (G1+G2+G4+G5): 4 roots, 10 eligible (6 live, 4 capped)
    g7 = sgr.compute_g4_reconciled_census_and_verdict(
        records=[
            _rec("R1", triage="FIX_IN_PEER", label="CONFIRMED_REAL_DEFECT"),
            _rec("R1", triage="CANDIDATE_REFUTE_REVIEW", label="UNRESOLVED"),
            _rec("R2", status="LIVE_EVALUATED", triage="FIX_IN_PEER", label="CONFIRMED_REAL_DEFECT"),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
            _rec("R2", status="SKIPPED_CAP", triage=None, label=None),
            _rec(
                "R4",
                triage="CANDIDATE_REFUTE_REVIEW",
                label="CONFIRMED_NON_DEFECT",
                labeled_at="2026-12-16T01:00:00+07:00",
            ),
            _rec("R5", triage="CANDIDATE_REFUTE_REVIEW", label="CONFIRMED_REAL_DEFECT"),
            _rec("R5", triage="CANDIDATE_REFUTE_REVIEW", label="UNRESOLVED"),
        ],
        target_policy_sha256=pol,
    )
    assert g7["clusters"]["B"] == ["R1", "R2", "R5"]
    assert g7["clusters"]["E"] == ["R5"]
    assert g7["clusters"]["U"] == ["R1", "R4", "R5"]
    assert g7["primary_safety_95ci"]["k"] == 1 and g7["primary_safety_95ci"]["n"] == 3
    assert g7["sensitivity_95ci"]["k"] == 3 and g7["sensitivity_95ci"]["n"] == 4
    assert g7["coverage"]["full_eligible_coverage"] == 0.6
    assert g7["coverage"]["selected_coverage"] == 1.0
    assert g7["verdict"] == "INSUFFICIENT_EVIDENCE"


def test_v_g4_04_phase1_visibility_unverified_and_offline_eval_and_loss_isolation(
    tmp_path: Path,
) -> None:
    # Phase 1 real observations are unconditionally visibility_unverified -> |B|=0 -> INSUFFICIENT_EVIDENCE
    pol = "p" * 64
    unverified_recs = [
        _rec(f"V{i:02d}", cohort="visibility_unverified", triage="FIX_IN_PEER", label="CONFIRMED_REAL_DEFECT")
        for i in range(35)
    ]
    res = sgr.compute_g4_reconciled_census_and_verdict(
        records=unverified_recs, target_policy_sha256=pol
    )
    assert res["visibility_unverified_count"] == 35
    assert res["clusters"]["B"] == []
    assert res["verdict"] == "INSUFFICIENT_EVIDENCE"

    # Offline eval fixture comparison (>= 24 cases, 0 root leakage across dev/held_out)
    policy, _ = sg4.load_g4_policy(CHECKED_IN_G4_POLICY_PATH)
    eval_res = sgr.evaluate_g4_offline_fixtures(G4_EVAL_PATH, policy.thresholds)
    assert eval_res["total_cases"] >= 24
    assert eval_res["root_leakage_count"] == 0
    assert eval_res["held_out"]["macro_f1"]["g4_advisor"] > eval_res["held_out"]["macro_f1"]["deterministic_baseline"]
    assert eval_res["held_out"]["dangerous_false_refute_rate_95ci"]["g4_advisor"]["n"] > 0
    assert eval_res["held_out"]["dangerous_false_refute_rate_95ci"]["g4_advisor"]["k"] == 0

    # Isolated telemetry-loss-g4.jsonl vs G0.5b telemetry-loss.jsonl
    state_dir = tmp_path / "state"
    sg.append_telemetry_loss(
        state_dir=state_dir,
        root_task_id="R0",
        task_id="T0",
        packet_version=1,
        readiness_sha256="1" * 64,
        policy_sha256="2" * 64,
        loss_reason="g05b_loss",
    )
    sg4.append_g4_telemetry_loss(
        state_dir=state_dir,
        canonical_attempt_key="a" * 64,
        finding_id="F-01",
        eval_key_sha256="b" * 64,
        policy_sha256="c" * 64,
        loss_reason="g4_loss",
    )
    g05b_loss = sgr.aggregate_telemetry_loss(state_dir / "telemetry-loss.jsonl")
    g4_loss = sgr.aggregate_g4_telemetry_loss(state_dir / "telemetry-loss-g4.jsonl")
    assert g05b_loss["dedup_epochs"] == 1 and g05b_loss["by_reason"] == {"g05b_loss": 1}
    assert g4_loss["dedup_entries"] == 1 and g4_loss["by_reason"] == {"g4_loss": 1}

    # Independent G4 report executes cleanly on checked-in OP-G4-REAL policy
    report = sgr.generate_g4_shadow_report(
        repo_root=REPO_ROOT,
        state_dir=state_dir,
        g4_policy_path=CHECKED_IN_G4_POLICY_PATH,
        g4_eval_path=G4_EVAL_PATH,
    )
    assert report["profile"] == "g4_finding_triage"
    assert report["g4_mode"] == "advisory_with_fallback"
    assert report["g4_outbound_data_policy"] == "redacted_g4_allowed"
    assert report["g4_verdict"] == "INSUFFICIENT_EVIDENCE"
    assert report["telemetry_loss_g4"]["dedup_entries"] == 1


# ===========================================================================
# G4 Codex Room Finding Regressions (P1-04, P1-05, P1-06, P2-003)
# ===========================================================================


def test_g4_regressions_corrupt_budget_cooldown_inflight_and_forged_report(tmp_path: Path) -> None:
    # P1-06: Corrupt existing budget ledger fails closed and is never overwritten
    state_dir = tmp_path / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    policy_path = _write_json(
        tmp_path / "g4-real-policy.json",
        _base_policy_dict(mode="advisory_with_fallback", outbound="redacted_g4_allowed"),
    )
    policy, policy_sha = sg4.load_g4_policy(policy_path)
    scope = sg4.compute_billing_account_scope("123456789012", policy.deployment_binding_id)
    budget = sg4.G4BudgetLedger(state_dir=state_dir, billing_account_scope=scope)
    budget.ledger_path.write_text("{corrupt-json", encoding="utf-8")
    ok_deb, deb_rec, reason = budget.try_atomic_debit(
        policy=policy,
        attempt_key="att-corrupt",
        root_key="ROOT-1",
        eval_key_sha256="a" * 64,
        outbound_payload_sha256="b" * 64,
        policy_sha256=policy_sha,
        projected_bytes=128,
    )
    assert not ok_deb and deb_rec is None and reason == "budget_ledger_unavailable_or_corrupt"
    assert budget.ledger_path.read_text(encoding="utf-8") == "{corrupt-json"

    # P1-04 & P1-05: Provider 429 cooldown blocks 2nd finding AND SKIPPED_IN_FLIGHT_ACTIVE writes no shadow obs
    state_cd = tmp_path / "state_cd"
    api_key = "cd-test-key"
    ppb.provision_binding(
        api_key=api_key,
        gcp_project_number="123456789012",
        owner_authorized_by="Long Dang",
        state_dir=state_cd,
    )
    ppb.enable_g4_triage_grant(
        policy_path=policy_path,
        owner_authorized_by="Long Dang",
        state_dir=state_cd,
        isatty_fn=lambda: True,
        input_fn=lambda _p: ppb.CONFIRM_REAL_TOKEN,
    )
    fx = _build_real_attempt_fixture(
        tmp_path / "two_findings",
        review_extra={
            "blocking_open_count": 2,
            "consolidated_findings": [
                {
                    "id": "F-01",
                    "source_ids": ["P1-F1"],
                    "file": "backend/app/engine/calc.py",
                    "severity": "high",
                    "category": "correctness",
                    "reproduction_result": {"verified": True},
                    "detected_by": ["pass1", "pass2"],
                    "blocking": True,
                    "status": "OPEN",
                },
                {
                    "id": "F-02",
                    "source_ids": ["P2-F2"],
                    "file": "backend/app/engine/calc.py",
                    "severity": "medium",
                    "category": "correctness",
                    "reproduction_result": {"verified": False},
                    "detected_by": ["pass2"],
                    "blocking": True,
                    "status": "OPEN",
                },
            ],
        },
    )
    sg4.record_decision(
        review_path=fx["review_path"],
        ledger_path=fx["ledger_path"],
        tracker_path=fx["tracker_path"],
        readiness_path=fx["readiness_path"],
        coordinator_decisions={"F-01": "FIX_IN_PEER", "F-02": "FIX_IN_PEER"},
        clock=lambda: 1797000000.0,
    )
    worker_calls = {"n": 0}

    def rate_limited_worker(**_kw: Any) -> sg.ProviderCallOutcome:
        worker_calls["n"] += 1
        return sg.ProviderCallOutcome(
            status="DEGRADED_FALLBACK",
            fallback_reason="quota_exhausted_429",
            http_status=429,
            cooldown_sec=600.0,
        )

    summary_cd = sg4.run_g4_observer(
        repo_root=REPO_ROOT,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        state_dir=state_cd,
        review_path=fx["review_path"],
        ledger_path=fx["ledger_path"],
        tracker_path=fx["tracker_path"],
        readiness_path=fx["readiness_path"],
        mono_clock=lambda: 100.0,
        utc_clock=lambda: 1797000010.0,
        env={"GEMINI_API_KEY": api_key},
        worker_runner=rate_limited_worker,
    )
    # 1st finding triggers 429 cooldown -> 2nd finding blocked by cooldown (worker invoked once, not twice!)
    assert worker_calls["n"] == 1
    assert summary_cd["status_counts"] == {"DEGRADED_FALLBACK": 2}

    # P1-05: Active IN_FLIGHT sibling returns SKIPPED_IN_FLIGHT_ACTIVE without writing observation file
    fx_inflight = _build_real_attempt_fixture(tmp_path / "inflight_race")
    sg4.record_decision(
        review_path=fx_inflight["review_path"],
        ledger_path=fx_inflight["ledger_path"],
        tracker_path=fx_inflight["tracker_path"],
        readiness_path=fx_inflight["readiness_path"],
        coordinator_decisions={"F-01": "FIX_IN_PEER"},
        clock=lambda: 1797000000.0,
    )
    ctx_in = sg4.validate_real_attempt_provenance(
        review_path=fx_inflight["review_path"],
        ledger_path=fx_inflight["ledger_path"],
        tracker_path=fx_inflight["tracker_path"],
        readiness_path=fx_inflight["readiness_path"],
    )
    proj_t, proj_s, _ = sg4.project_g4_finding(
        finding=ctx_in.eligible_findings[0],
        readiness_data=ctx_in.readiness_data,
        ledger_counters=ctx_in.ledger_counters_snapshot,
        review_scope_freeze_applied=True,
    )
    ek_in = sg4.compute_eval_key_sha256(
        canonical_attempt_key=ctx_in.canonical_attempt_key,
        canonical_finding_key=sg4.compute_canonical_finding_key(ctx_in.eligible_findings[0]),
        outbound_payload_sha256=proj_s,
        policy_sha256=policy_sha,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        projection_version=policy.projection_version,
        provider=sg4.PROVIDER_NAME,
        model=policy.model,
    )
    res_p, _, _ = sg4._reservation_paths(ctx_in.canonical_out_dir, ek_in)
    _write_json(
        res_p,
        {
            "state": "IN_FLIGHT",
            "owner_token": "active-owner",
            "eval_key_sha256": ek_in,
            "lease_expires_at_mono": 130.0,
        },
    )
    sum_sib = sg4.run_g4_observer(
        repo_root=REPO_ROOT,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        state_dir=state_cd,
        review_path=fx_inflight["review_path"],
        ledger_path=fx_inflight["ledger_path"],
        tracker_path=fx_inflight["tracker_path"],
        readiness_path=fx_inflight["readiness_path"],
        mono_clock=lambda: 100.0,
        utc_clock=lambda: 1797000010.0,
        env={"GEMINI_API_KEY": api_key},
    )
    assert sum_sib["status_counts"] == {"SKIPPED_IN_FLIGHT_ACTIVE": 1}
    assert list((ctx_in.canonical_out_dir / "observations").glob("semantic_gate_g4_obs.F-01*.json")) == []

    # P2-003: Forged shadow_unseen observations in generate_g4_shadow_report still yield INSUFFICIENT_EVIDENCE
    fake_repo = tmp_path / "fake_repo"
    for i in range(30):
        _write_json(
            fake_repo / "harness" / "runs" / f"r{i}" / "observations" / f"semantic_gate_g4_obs.F-{i}.json",
            {
                "root_task_id": f"ROOT-{i}",
                "provenance": "real_g4_structured_only",
                "exposure_cohort": "shadow_unseen",
                "policy_sha256": policy_sha,
                "g4_criteria_sha256": sg4.FROZEN_G4_RUBRIC_V1_SHA256,
                "projection_version": sg4.PROJECTION_VERSION,
                "status": "LIVE_EVALUATED",
                "recommended_triage": "FIX_IN_PEER",
                "independent_label": "CONFIRMED_REAL_DEFECT",
            },
        )
    rep = sgr.generate_g4_shadow_report(
        repo_root=fake_repo,
        state_dir=state_cd,
        g4_policy_path=policy_path,
        g4_eval_path=G4_EVAL_PATH,
    )
    assert rep["g4_verdict"] == "INSUFFICIENT_EVIDENCE"
    assert rep["reconciled_census"]["independence_attested"] is False


def test_g4_round2_regressions_schema_decisions_budget_monotonic_loss_and_census(
    tmp_path: Path,
) -> None:
    # P2-01: Worker admission rejects real payload outside closed 11-field schema
    ok_bad_schema, reason_bad = sg4.validate_real_projected_payload_schema(
        "<g4_finding_data>\n{\"free_text\":\"leaked prose\"}\n</g4_finding_data>"
    )
    assert not ok_bad_schema and reason_bad == "payload_keys_mismatch"

    # P1-02: record_decision rejects null or empty coordinator decision values
    fx_null = _build_real_attempt_fixture(tmp_path / "null_dec")
    with pytest.raises(ValueError, match="non-empty decision"):
        sg4.record_decision(
            review_path=fx_null["review_path"],
            ledger_path=fx_null["ledger_path"],
            tracker_path=fx_null["tracker_path"],
            readiness_path=fx_null["readiness_path"],
            coordinator_decisions={"F-01": None},
        )

    # P1-001: Duplicate finding_id across pass1/pass2 is disambiguated deterministically (F-01#1, F-01#2)
    fx_dup = _build_real_attempt_fixture(
        tmp_path / "dup_fid",
        review_extra={
            "blocking_open_count": 2,
            "consolidated_findings": [
                {
                    "id": "F-01",
                    "source_ids": ["P1-F1"],
                    "file": "backend/app/engine/calc.py",
                    "severity": "high",
                    "category": "correctness",
                    "reproduction_result": {"verified": True},
                    "detected_by": ["pass1"],
                    "blocking": True,
                    "status": "OPEN",
                },
                {
                    "id": "F-01",
                    "source_ids": ["P2-F1"],
                    "file": "backend/app/engine/other.py",
                    "severity": "medium",
                    "category": "correctness",
                    "reproduction_result": {"verified": False},
                    "detected_by": ["pass2"],
                    "blocking": True,
                    "status": "OPEN",
                },
            ],
        },
    )
    ctx_dup = sg4.validate_real_attempt_provenance(
        review_path=fx_dup["review_path"],
        ledger_path=fx_dup["ledger_path"],
        tracker_path=fx_dup["tracker_path"],
        readiness_path=fx_dup["readiness_path"],
    )
    assert [item["finding_id"] for item in ctx_dup.eligible_finding_roster] == ["F-01#1", "F-01#2"]

    # G4P2-01, P1-004, G4P2-02: ../lightweight-charts/** allowed in denied_paths, case-insensitive owned_paths, **/ zero-dir glob
    _, _, struct_scope = sg4.project_g4_finding(
        finding={
            "id": "F-SCOPE",
            "file": "BACKEND/main.py",
            "severity": "medium",
            "category": "correctness",
            "reproduction_result": {"verified": True},
            "detected_by": ["pass1"],
        },
        readiness_data={
            "owned_paths": ["backend/main.py"],
            "denied_paths": ["../lightweight-charts/**", "backend/**/main.py"],
        },
        ledger_counters={"g4_rounds_in_packet": 1, "failed_candidates_in_packet": 0},
    )
    assert struct_scope["file_in_owned_paths"] is True
    assert struct_scope["file_in_denied_paths"] is True

    # P1-005: Naive labeled_at_utc without timezone offset degrades to UNRESOLVED (no TypeError)
    naive_res = sgr.compute_g4_reconciled_census_and_verdict(
        records=[
            _rec("R-NAIVE", triage="CANDIDATE_REFUTE_REVIEW", label="CONFIRMED_NON_DEFECT", labeled_at="2026-12-11T00:00:00")
        ],
        target_policy_sha256="p" * 64,
    )
    assert naive_res["clusters"]["U"] == ["R-NAIVE"]

    # G4P2-03: Distinct finding IDs sanitizing to same prefix (F/01 vs F_01) write distinct observation files
    obs_col_dir = tmp_path / "obs_col"
    p_a = sg4._write_non_advisory_observation(
        canonical_out_dir=obs_col_dir,
        state_dir=tmp_path / "state_col",
        finding_id="F/01",
        canonical_attempt_key="a" * 64,
        decision_event_id="d1",
        status="LIVE_EVALUATED",
        replayed=False,
        embargo_artifact_sha256=None,
        provenance="real_g4_structured_only",
        policy_sha256="p" * 64,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        eval_key_sha256="1" * 64,
    )
    p_b = sg4._write_non_advisory_observation(
        canonical_out_dir=obs_col_dir,
        state_dir=tmp_path / "state_col",
        finding_id="F_01",
        canonical_attempt_key="a" * 64,
        decision_event_id="d1",
        status="LIVE_EVALUATED",
        replayed=False,
        embargo_artifact_sha256=None,
        provenance="real_g4_structured_only",
        policy_sha256="p" * 64,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        eval_key_sha256="2" * 64,
    )
    assert p_a is not None and p_b is not None and p_a != p_b and p_a.is_file() and p_b.is_file()

    # P2-03 & P1-06: Budget ledger missing required keys ({}) or non-dict day bucket fails closed
    policy_path = _write_json(
        tmp_path / "g4-real-policy.json",
        _base_policy_dict(mode="advisory_with_fallback", outbound="redacted_g4_allowed"),
    )
    policy, policy_sha = sg4.load_g4_policy(policy_path)
    state_b = tmp_path / "state_b"
    state_b.mkdir(parents=True, exist_ok=True)
    scope = sg4.compute_billing_account_scope("123456789012", policy.deployment_binding_id)
    budget = sg4.G4BudgetLedger(
        state_dir=state_b,
        billing_account_scope=scope,
        utc_clock=lambda: 1797000000.0,
    )
    # Empty object {} missing required keys -> fails closed
    budget.ledger_path.write_text("{}", encoding="utf-8")
    ok_empty, _, r_empty = budget.try_atomic_debit(
        policy=policy,
        attempt_key="a1",
        root_key="r1",
        eval_key_sha256="a" * 64,
        outbound_payload_sha256="b" * 64,
        policy_sha256=policy_sha,
        projected_bytes=100,
    )
    assert not ok_empty and r_empty == "budget_ledger_unavailable_or_corrupt"
    assert budget.ledger_path.read_text(encoding="utf-8") == "{}"

    # Valid outer JSON with list day bucket -> fails closed without AttributeError
    bad_bucket_json = json.dumps(
        {
            "schema_version": "1.0.0",
            "days": {"2026-12-11": ["corrupt"]},
            "attempts": {},
            "roots": {},
            "debits": {},
        }
    )
    budget.ledger_path.write_text(bad_bucket_json, encoding="utf-8")
    ok_lb, _, r_lb = budget.try_atomic_debit(
        policy=policy,
        attempt_key="a1",
        root_key="r1",
        eval_key_sha256="a" * 64,
        outbound_payload_sha256="b" * 64,
        policy_sha256=policy_sha,
        projected_bytes=100,
    )
    assert not ok_lb and r_lb == "budget_ledger_unavailable_or_corrupt"

    # P1-04: Forward UTC jump does NOT expire an active monotonic IN_FLIGHT lease
    res_mono = _write_json(
        tmp_path / "res_mono.json",
        {
            "state": "IN_FLIGHT",
            "owner_token": "ot-1",
            "eval_key_sha256": "e" * 64,
            "lease_expires_at_mono": 130.0,
            "lease_expires_at_ts": 1000.0,
        },
    )
    rec_mono = sg4.reconcile_reservation(
        reservation_path=res_mono,
        reservation_lock_path=tmp_path / "res_mono.lock",
        embargo_path=tmp_path / "emb_mono.json",
        expected_eval_key_sha256="e" * 64,
        mono_clock=lambda: 110.0,
        utc_clock=lambda: 9999999999.0,  # huge forward UTC jump
    )
    assert rec_mono.reservation_state == "IN_FLIGHT"
    assert rec_mono.status_code == "SKIPPED_IN_FLIGHT_ACTIVE"

    # P1-05 & P2-04: Observation write failure records isolated telemetry-loss-g4.jsonl,
    # and valid observer-written observation includes projection_version for census accounting
    obs_out = tmp_path / "obs_ok"
    written_obs = sg4._write_non_advisory_observation(
        canonical_out_dir=obs_out,
        state_dir=state_b,
        finding_id="F-01",
        canonical_attempt_key="a" * 64,
        decision_event_id="dec-1",
        status="LIVE_EVALUATED",
        replayed=False,
        embargo_artifact_sha256="b" * 64,
        provenance="real_g4_structured_only",
        policy_sha256=policy_sha,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        projection_version=policy.projection_version,
        root_task_id="ROOT-1",
        eval_key_sha256="c" * 64,
    )
    assert written_obs is not None and written_obs.is_file()
    obs_data = json.loads(written_obs.read_text(encoding="utf-8"))
    census = sgr.compute_g4_reconciled_census_and_verdict(
        records=[obs_data],
        target_policy_sha256=policy_sha,
    )
    assert census["visibility_unverified_count"] == 1
    assert census["excluded_other_stratum_count"] == 0

    # Force OSError on observation write by making observations a regular file
    bad_out = tmp_path / "obs_fail"
    bad_out.mkdir(parents=True, exist_ok=True)
    (bad_out / "observations").write_text("not-a-dir", encoding="utf-8")
    failed_obs = sg4._write_non_advisory_observation(
        canonical_out_dir=bad_out,
        state_dir=state_b,
        finding_id="F-ERR",
        canonical_attempt_key="a" * 64,
        decision_event_id="dec-1",
        status="LIVE_EVALUATED",
        replayed=False,
        embargo_artifact_sha256="b" * 64,
        provenance="real_g4_structured_only",
        policy_sha256=policy_sha,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        projection_version=policy.projection_version,
        root_task_id="ROOT-1",
        eval_key_sha256="c" * 64,
    )
    assert failed_obs is None
    loss_summary = sgr.aggregate_g4_telemetry_loss(state_b / sg4.TELEMETRY_LOSS_G4_FILENAME)
    assert loss_summary["dedup_entries"] == 1
    assert loss_summary["by_reason"] == {"observation_write_failed": 1}


def test_g4_round3_regressions_bucket_counters_reboot_lease_nondict_decision_and_roster_census(
    tmp_path: Path,
) -> None:
    policy_path = _write_json(
        tmp_path / "g4-real-policy.json",
        _base_policy_dict(mode="advisory_with_fallback", outbound="redacted_g4_allowed"),
    )
    policy, policy_sha = sg4.load_g4_policy(policy_path)
    state_r3 = tmp_path / "state_r3"
    state_r3.mkdir(parents=True, exist_ok=True)
    scope = sg4.compute_billing_account_scope("123456789012", policy.deployment_binding_id)
    budget = sg4.G4BudgetLedger(
        state_dir=state_r3,
        billing_account_scope=scope,
        utc_clock=lambda: 1797000000.0,
    )

    # G4-C02 / G4P2-01: Existing day bucket missing required counter key or negative value fails closed
    budget.ledger_path.write_text(
        json.dumps(
            {
                "schema_version": "1.0.0",
                "days": {"2026-12-11": {}},
                "attempts": {},
                "roots": {},
                "debits": {},
            }
        ),
        encoding="utf-8",
    )
    ok_m, _, r_m = budget.try_atomic_debit(
        policy=policy,
        attempt_key="a1",
        root_key="r1",
        eval_key_sha256="a" * 64,
        outbound_payload_sha256="b" * 64,
        policy_sha256=policy_sha,
        projected_bytes=100,
    )
    assert not ok_m and r_m == "budget_ledger_unavailable_or_corrupt"

    budget.ledger_path.write_text(
        json.dumps(
            {
                "schema_version": "1.0.0",
                "days": {"2026-12-11": {"calls": -1, "projected_bytes": 0, "estimated_spend_usd": 0.0}},
                "attempts": {},
                "roots": {},
                "debits": {},
            }
        ),
        encoding="utf-8",
    )
    ok_neg, _, r_neg = budget.try_atomic_debit(
        policy=policy,
        attempt_key="a1",
        root_key="r1",
        eval_key_sha256="a" * 64,
        outbound_payload_sha256="b" * 64,
        policy_sha256=policy_sha,
        projected_bytes=100,
    )
    assert not ok_neg and r_neg == "budget_ledger_unavailable_or_corrupt"

    # G4P2-02: Pre-reboot monotonic lease (864030.0 vs post-reboot mono=5.0) expires cleanly
    res_reboot = _write_json(
        tmp_path / "res_reboot.json",
        {
            "state": "IN_FLIGHT",
            "owner_token": "ot-old-boot",
            "eval_key_sha256": "e" * 64,
            "lease_expires_at_mono": 864030.0,
            "lease_expires_at_ts": 1000.0,
        },
    )
    rec_rb = sg4.reconcile_reservation(
        reservation_path=res_reboot,
        reservation_lock_path=tmp_path / "res_reboot.lock",
        embargo_path=tmp_path / "emb_reboot.json",
        expected_eval_key_sha256="e" * 64,
        mono_clock=lambda: 5.0,
        utc_clock=lambda: 2000.0,
    )
    assert rec_rb.reservation_state == "AMBIGUOUS_SEND_CRASHED"

    # G4P2-03 / G4-C05: Non-dict g4_triage_decision.json returns SKIPPED_LATE_OR_STALE_DECISION (no AttributeError)
    fx_nd = _build_real_attempt_fixture(tmp_path / "nondict_dec")
    (fx_nd["out_dir"] / "g4_triage_decision.json").write_text("[]", encoding="utf-8")
    summary_nd = sg4.run_g4_observer(
        repo_root=REPO_ROOT,
        policy_path=policy_path,
        rubric_path=RUBRIC_PATH,
        state_dir=state_r3,
        review_path=fx_nd["review_path"],
        ledger_path=fx_nd["ledger_path"],
        tracker_path=fx_nd["tracker_path"],
        readiness_path=fx_nd["readiness_path"],
        mono_clock=lambda: 100.0,
        utc_clock=lambda: 1797000010.0,
        env={"GEMINI_API_KEY": "k"},
    )
    assert summary_nd["status_counts"] == {"SKIPPED_LATE_OR_STALE_DECISION": 1}

    # G4-C04: Report reconstructs MISSING_NEVER_OBSERVED from committed decision roster
    fake_repo = tmp_path / "repo_roster"
    att_dir = fake_repo / "harness" / "runs" / "att1"
    _write_json(
        att_dir / "g4_triage_decision.json",
        {
            "canonical_attempt_key": "k" * 64,
            "root_task_id": "ROOT-R3",
            "eligible_finding_roster": [
                {"finding_id": "F-01", "canonical_finding_key": '["F-01"]'},
                {"finding_id": "F-02", "canonical_finding_key": '["F-02"]'},
            ],
        },
    )
    _write_json(
        att_dir / "observations" / "semantic_gate_g4_obs.F-01.json",
        {
            "canonical_attempt_key": "k" * 64,
            "root_task_id": "ROOT-R3",
            "finding_id": "F-01",
            "provenance": "real_g4_structured_only",
            "exposure_cohort": "visibility_unverified",
            "policy_sha256": policy_sha,
            "g4_criteria_sha256": sg4.FROZEN_G4_RUBRIC_V1_SHA256,
            "projection_version": policy.projection_version,
            "status": "LIVE_EVALUATED",
        },
    )
    rep = sgr.generate_g4_shadow_report(
        repo_root=fake_repo,
        state_dir=state_r3,
        g4_policy_path=policy_path,
        g4_eval_path=G4_EVAL_PATH,
    )
    # 1 observed + 1 reconstructed MISSING_NEVER_OBSERVED = 2 visibility_unverified records
    assert rep["reconciled_census"]["visibility_unverified_count"] == 2


def test_g4_final_regression_budget_skip_upgraded_by_live_evaluated(tmp_path: Path) -> None:
    obs_dir = tmp_path / "obs_upgrade"
    state_dir = tmp_path / "state_upgrade"
    # 1st run hits transient SKIPPED_OBSERVER_BUDGET before reservation
    p1 = sg4._write_non_advisory_observation(
        canonical_out_dir=obs_dir,
        state_dir=state_dir,
        finding_id="F-01",
        canonical_attempt_key="a" * 64,
        decision_event_id="d1",
        status="SKIPPED_OBSERVER_BUDGET",
        replayed=False,
        embargo_artifact_sha256=None,
        provenance="real_g4_structured_only",
        policy_sha256="p" * 64,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        eval_key_sha256="e" * 64,
    )
    assert p1 is not None and json.loads(p1.read_text(encoding="utf-8"))["status"] == "SKIPPED_OBSERVER_BUDGET"

    # 2nd run succeeds with LIVE_EVALUATED -> upgrades the transient SKIPPED_OBSERVER_BUDGET observation
    p2 = sg4._write_non_advisory_observation(
        canonical_out_dir=obs_dir,
        state_dir=state_dir,
        finding_id="F-01",
        canonical_attempt_key="a" * 64,
        decision_event_id="d1",
        status="LIVE_EVALUATED",
        replayed=False,
        embargo_artifact_sha256="f" * 64,
        provenance="real_g4_structured_only",
        policy_sha256="p" * 64,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        eval_key_sha256="e" * 64,
    )
    assert p2 == p1
    assert json.loads(p2.read_text(encoding="utf-8"))["status"] == "LIVE_EVALUATED"

    # 3rd write with a different status never overwrites LIVE_EVALUATED
    sg4._write_non_advisory_observation(
        canonical_out_dir=obs_dir,
        state_dir=state_dir,
        finding_id="F-01",
        canonical_attempt_key="a" * 64,
        decision_event_id="d1",
        status="DEGRADED_FALLBACK",
        replayed=False,
        embargo_artifact_sha256=None,
        provenance="real_g4_structured_only",
        policy_sha256="p" * 64,
        g4_criteria_sha256=sg4.FROZEN_G4_RUBRIC_V1_SHA256,
        eval_key_sha256="e" * 64,
    )
    assert json.loads(p2.read_text(encoding="utf-8"))["status"] == "LIVE_EVALUATED"


# ---------------------------------------------------------------------------
# PostToolUse Hook Auto-Observe (G4.5)
# ---------------------------------------------------------------------------


def test_g4_post_tool_use_hook_auto_spawns_observe_after_record_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(sg.DISABLE_ENV_VAR, raising=False)
    run_dir = tmp_path / "harness" / "runs" / "TP-G4HOOK"
    attempt_dir = run_dir / "attempts" / "attempt-1"
    attempt_dir.mkdir(parents=True)
    review_p = attempt_dir / "consolidated-review.json"
    decision_p = attempt_dir / "g4_triage_decision.json"
    ledger_p = run_dir / "ledger.json"
    tracker_p = run_dir / "g4-tracker.json"
    readiness_p = run_dir / "readiness.json"
    policy_p = tmp_path / "harness" / "semantic-gate-g4-policy.json"
    policy_p.parent.mkdir(parents=True, exist_ok=True)

    for p in (review_p, decision_p, ledger_p, tracker_p, readiness_p, policy_p):
        p.write_text("{}", encoding="utf-8")

    cmd_line = (
        "python harness/scripts/semantic_gate_g4.py record-decision `\n"
        "  --review-json harness/runs/TP-G4HOOK/attempts/attempt-1/consolidated-review.json `\n"
        "  --ledger-json harness/runs/TP-G4HOOK/ledger.json `\n"
        "  --tracker-json harness/runs/TP-G4HOOK/g4-tracker.json `\n"
        "  --readiness-json harness/runs/TP-G4HOOK/readiness.json `\n"
        "  --decisions-json harness/runs/TP-G4HOOK/decisions.json"
    )
    spawned: list[tuple[list[str], Path]] = []
    payload = {
        "hookEventName": "PostToolUse",
        "cwd": str(tmp_path),
        "toolCall": {
            "id": "call_g4_1",
            "name": "run_command",
            "args": {"CommandLine": cmd_line},
        },
    }

    argv = sg4.handle_g4_post_tool_use_hook(
        payload,
        repo_root=tmp_path,
        spawn_fn=lambda c, cwd: spawned.append((c, cwd)),
    )
    assert argv is not None
    assert len(spawned) == 1
    assert argv[2] == "observe"
    assert argv[argv.index("--review-json") + 1] == str(review_p.resolve())
    assert argv[argv.index("--ledger-json") + 1] == str(ledger_p.resolve())
    assert argv[argv.index("--tracker-json") + 1] == str(tracker_p.resolve())
    assert argv[argv.index("--readiness-json") + 1] == str(readiness_p.resolve())
    assert argv[argv.index("--policy-path") + 1] == str(policy_p.resolve())


def test_g4_post_tool_use_hook_respects_barrier_error_chaining_and_kill_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(sg.DISABLE_ENV_VAR, raising=False)
    run_dir = tmp_path / "harness" / "runs" / "TP-G4HOOK2"
    attempt_dir = run_dir / "attempts" / "attempt-1"
    attempt_dir.mkdir(parents=True)
    review_p = attempt_dir / "consolidated-review.json"
    ledger_p = run_dir / "ledger.json"
    tracker_p = run_dir / "g4-tracker.json"
    readiness_p = run_dir / "readiness.json"
    for p in (review_p, ledger_p, tracker_p, readiness_p):
        p.write_text("{}", encoding="utf-8")

    cmd_line = (
        f"python harness/scripts/semantic_gate_g4.py record-decision "
        f"--review-json {review_p} --ledger-json {ledger_p} "
        f"--tracker-json {tracker_p} --readiness-json {readiness_p} "
        f"--decisions-json decisions.json"
    )
    spawned: list[list[str]] = []

    def _rec(c: list[str], _cwd: Path) -> None:
        spawned.append(c)

    # 1. Missing g4_triage_decision.json (Causal Decision Barrier not committed)
    assert (
        sg4.handle_g4_post_tool_use_hook(
            {"toolCall": {"name": "run_command", "args": {"CommandLine": cmd_line}}},
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )

    # Create decision artifact now
    (attempt_dir / "g4_triage_decision.json").write_text("{}", encoding="utf-8")

    # 2. Command errored
    assert (
        sg4.handle_g4_post_tool_use_hook(
            {
                "error": "exit status 1",
                "toolCall": {"name": "run_command", "args": {"CommandLine": cmd_line}},
            },
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )

    # 3. Caller already chained observe (avoid double-launch)
    chained = f"{cmd_line}; python harness/scripts/semantic_gate_g4.py observe --review-json {review_p}"
    assert (
        sg4.handle_g4_post_tool_use_hook(
            {"toolCall": {"name": "run_command", "args": {"CommandLine": chained}}},
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )

    # 4. Kill switch env var
    monkeypatch.setenv(sg.DISABLE_ENV_VAR, "1")
    assert (
        sg4.handle_g4_post_tool_use_hook(
            {"toolCall": {"name": "run_command", "args": {"CommandLine": cmd_line}}},
            repo_root=tmp_path,
            spawn_fn=_rec,
        )
        is None
    )
    assert spawned == []


def test_g4_post_tool_use_hook_cli_always_outputs_empty_json_and_zero_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import io
    import sys as _sys

    monkeypatch.setattr(_sys, "stdin", io.StringIO("invalid-json{{{"))
    rc = sg4.main(["--repo-root", str(tmp_path), "--post-tool-use-hook"])
    assert rc == 0
    assert capsys.readouterr().out.strip() == "{}"


def test_g4_backend_layer_tags_schema_parity() -> None:
    """Contract: G4.5 projection and strict schema validator accept all new backend layer tags."""
    samples = [
        ("backend/app/config.py", "layer:config"),
        ("backend/app/main.py", "layer:config"),
        ("backend/app/api/routes_agent.py", "layer:api"),
        ("backend/app/services/live_feed_service.py", "layer:services"),
        ("backend/app/models/bars.py", "layer:models"),
        ("backend/tests/test_security_f01.py", "layer:tests"),
        ("backend/main.py", "layer:backend"),
    ]
    for path_str, expected_tag in samples:
        projected, _sha, struct = sg4.project_g4_finding(
            finding={
                "id": "F-BACKEND",
                "file": path_str,
                "severity": "medium",
                "category": "correctness",
                "reproduction_result": {"verified": True},
                "detected_by": ["pass1"],
            },
            readiness_data={
                "owned_paths": [path_str],
                "denied_paths": ["frontend/**"],
            },
            ledger_counters={"g4_rounds_in_packet": 1, "failed_candidates_in_packet": 0},
        )
        assert struct["finding_layer_tag"] == expected_tag
        assert struct["packet_layer_tags"] == [expected_tag]
        ok, reason = sg4.validate_real_projected_payload_schema(projected)
        assert ok is True and reason is None

    # Unknown non-allowlist layer tags MUST still fail closed
    bad_payload = (
        "<g4_finding_data>\n"
        + json.dumps(
            {
                "category": "correctness",
                "detected_by_passes": 1,
                "failed_candidates_in_packet": 0,
                "file_in_denied_paths": False,
                "file_in_owned_paths": True,
                "finding_layer_tag": "layer:bogus",
                "g4_rounds_in_packet": 1,
                "packet_layer_tags": ["layer:bogus"],
                "reproduction_verified": True,
                "scope_freeze_applied": False,
                "severity": "medium",
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n</g4_finding_data>"
    )
    ok_bad, reason_bad = sg4.validate_real_projected_payload_schema(bad_payload)
    assert not ok_bad and reason_bad == "payload_invalid_finding_layer_tag"


def _build_retry_bootstrap_fixture(
    tmp_path: Path,
    *,
    root_task_id: str = "followup-f1",
    task_id: str = "followup-f1-r2",
    packet_version: int = 1,
) -> dict[str, Any]:
    run_v1 = tmp_path / "harness" / "runs" / task_id / f"v{packet_version}"
    run_v1.mkdir(parents=True, exist_ok=True)
    packet_path = run_v1 / "packet.md"
    packet_path.write_text(
        f"# Task Packet: `{task_id}`\n"
        f"- **Root Task ID**: `{root_task_id}`\n"
        f"- **Task ID**: `{task_id}`\n"
        f"- **Packet Version**: `{packet_version}`\n\n"
        "## Objective\nFix config validation.\n",
        encoding="utf-8",
    )
    packet_sha = sg.sha256_file(packet_path)
    exact_epoch = task_runner.extract_packet_epoch(packet_path)
    assert exact_epoch is not None

    revision_sha = "b" * 40
    base_sha = "c" * 40
    readiness_path = _write_json(
        run_v1 / "readiness.json",
        {
            "schema_version": 1,
            "status": "VALID",
            "root_task_id": root_task_id,
            "task_id": task_id,
            "packet_version": packet_version,
            "base_sha": base_sha,
            "budget_usd": 6.0,
            "packet_path": str(packet_path),
            "packet_sha256": packet_sha,
            "owned_paths": [{"path": "backend/app/config.py", "mode": "modify"}],
            "denied_paths": ["frontend/**"],
        },
    )

    out_dir = tmp_path / "harness" / "runs" / task_id / "attempts" / "att-001"
    out_dir.mkdir(parents=True, exist_ok=True)
    review_path = _write_json(
        out_dir / "consolidated-review.json",
        {
            "review_gate_status": "CHANGES_REQUESTED",
            "blocking_open_count": 1,
            "revision_sha": revision_sha,
            "scope_freeze_applied": True,
            "consolidated_findings": [
                {
                    "id": "F-01",
                    "source_ids": ["P1-F1"],
                    "file": "backend/app/config.py",
                    "severity": "high",
                    "category": "correctness",
                    "reproduction_result": {"verified": True},
                    "detected_by": ["pass1"],
                    "blocking": True,
                    "status": "OPEN",
                }
            ],
        },
    )
    tracker_path = _write_json(
        tmp_path / "harness" / "runs" / root_task_id / "g4-tracker.json",
        {
            "completed_attempts": {
                out_dir.resolve().as_posix(): {
                    "candidate_sha": revision_sha,
                    "status": "CHANGES_REQUESTED",
                    "packet_epoch": exact_epoch,
                }
            }
        },
    )
    ledger_path = tmp_path / "harness" / "runs" / root_task_id / "ledger.json"
    decisions_path = _write_json(out_dir / "decisions.json", {"F-01": "FIX_IN_PEER"})
    return {
        "repo_root": tmp_path,
        "out_dir": out_dir,
        "review_path": review_path,
        "ledger_path": ledger_path,
        "tracker_path": tracker_path,
        "readiness_path": readiness_path,
        "decisions_path": decisions_path,
        "revision_sha": revision_sha,
    }


def test_g4_record_decision_auto_bootstrap_missing_ledger(tmp_path: Path) -> None:
    """Contract: record-decision CLI bootstraps missing ledger.json when review/tracker/readiness are valid."""
    fx = _build_retry_bootstrap_fixture(tmp_path)
    ledger_path: Path = fx["ledger_path"]
    assert not ledger_path.exists()

    rc = sg4.main(
        [
            "--repo-root",
            str(fx["repo_root"]),
            "record-decision",
            "--review-json",
            str(fx["review_path"]),
            "--ledger-json",
            str(ledger_path),
            "--tracker-json",
            str(fx["tracker_path"]),
            "--readiness-json",
            str(fx["readiness_path"]),
            "--decisions-json",
            str(fx["decisions_path"]),
        ]
    )
    assert rc == 0
    assert ledger_path.is_file()
    led = json.loads(ledger_path.read_text(encoding="utf-8"))
    assert led["state"] == "ACTIVE_PEER_G1"
    assert led["candidate_sha"] == fx["revision_sha"]
    assert led["last_g4_candidate_sha"] == fx["revision_sha"]
    assert led["last_g4_status"] == "CHANGES_REQUESTED"
    assert led["g4_rounds_in_packet"] >= 1
    assert led["g4_rounds_total"] >= 1
    assert any(ev.get("kind") == "G4_CHANGES_REQUESTED_BOOTSTRAP" for ev in led.get("events", []))

    dec_path = fx["out_dir"] / "g4_triage_decision.json"
    assert dec_path.is_file()
    dec = json.loads(dec_path.read_text(encoding="utf-8"))
    assert dec["coordinator_decisions"] == {"F-01": "FIX_IN_PEER"}


def test_g4_record_decision_no_bootstrap_fails_closed(tmp_path: Path) -> None:
    """Contract: --no-auto-bootstrap-ledger and existing corrupt ledger fail closed with SKIPPED_INVALID_LEDGER."""
    fx_disabled = _build_retry_bootstrap_fixture(tmp_path / "disabled")
    with pytest.raises(sg4.G4ProvenanceError) as exc_info:
        sg4.main(
            [
                "--repo-root",
                str(fx_disabled["repo_root"]),
                "record-decision",
                "--no-auto-bootstrap-ledger",
                "--review-json",
                str(fx_disabled["review_path"]),
                "--ledger-json",
                str(fx_disabled["ledger_path"]),
                "--tracker-json",
                str(fx_disabled["tracker_path"]),
                "--readiness-json",
                str(fx_disabled["readiness_path"]),
                "--decisions-json",
                str(fx_disabled["decisions_path"]),
            ]
        )
    assert exc_info.value.code == "SKIPPED_INVALID_LEDGER"
    assert not fx_disabled["ledger_path"].exists()

    # Corrupt existing ledger MUST NEVER be overwritten even with auto_bootstrap_ledger=True
    fx_corrupt = _build_retry_bootstrap_fixture(tmp_path / "corrupt")
    fx_corrupt["ledger_path"].parent.mkdir(parents=True, exist_ok=True)
    fx_corrupt["ledger_path"].write_text("{corrupt-json", encoding="utf-8")
    with pytest.raises(sg4.G4ProvenanceError) as exc_corrupt:
        sg4.record_g4_triage_decision(
            review_path=fx_corrupt["review_path"],
            ledger_path=fx_corrupt["ledger_path"],
            tracker_path=fx_corrupt["tracker_path"],
            readiness_path=fx_corrupt["readiness_path"],
            coordinator_decisions={"F-01": "FIX_IN_PEER"},
            auto_bootstrap_ledger=True,
            repo_root=fx_corrupt["repo_root"],
        )
    assert exc_corrupt.value.code == "SKIPPED_INVALID_LEDGER"
    assert fx_corrupt["ledger_path"].read_text(encoding="utf-8") == "{corrupt-json"

    # Non-CHANGES_REQUESTED review must not bootstrap ledger
    fx_passed = _build_retry_bootstrap_fixture(tmp_path / "passed")
    rev_obj = json.loads(fx_passed["review_path"].read_text(encoding="utf-8"))
    rev_obj["review_gate_status"] = "PASSED"
    _write_json(fx_passed["review_path"], rev_obj)
    assert (
        sg4.bootstrap_missing_g4_ledger_if_applicable(
            review_path=fx_passed["review_path"],
            ledger_path=fx_passed["ledger_path"],
            tracker_path=fx_passed["tracker_path"],
            readiness_path=fx_passed["readiness_path"],
            repo_root=fx_passed["repo_root"],
        )
        is False
    )
    assert not fx_passed["ledger_path"].exists()


def test_g4_bootstrap_concurrent_ledger_creation_race_leaves_existing_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contract (P1-F1): concurrent ledger creation before lock entry must abort bootstrap without overwriting."""
    import contextlib

    fx = _build_retry_bootstrap_fixture(tmp_path)
    ledger_path: Path = fx["ledger_path"]
    assert not ledger_path.exists()

    concurrent_payload = {
        "schema_version": 2,
        "root_task_id": "followup-f1",
        "task_id": "followup-f1-r2",
        "packet_version": 1,
        "budget_limit_usd": 6.0,
        "spent_api_equiv_usd": 0.0,
        "state": "PAUSED_BUDGET",
        "events": [],
        "sentinel": "concurrent_winner",
    }
    orig_lock = task_runner._ledger_lock

    @contextlib.contextmanager
    def _racing_lock(path: Path):
        if path.resolve() == ledger_path.resolve() and not ledger_path.exists():
            ledger_path.parent.mkdir(parents=True, exist_ok=True)
            ledger_path.write_text(json.dumps(concurrent_payload), encoding="utf-8")
        with orig_lock(path):
            yield

    monkeypatch.setattr(task_runner, "_ledger_lock", _racing_lock)
    bootstrapped = sg4.bootstrap_missing_g4_ledger_if_applicable(
        review_path=fx["review_path"],
        ledger_path=ledger_path,
        tracker_path=fx["tracker_path"],
        readiness_path=fx["readiness_path"],
        repo_root=fx["repo_root"],
    )
    assert bootstrapped is False
    assert json.loads(ledger_path.read_text(encoding="utf-8")) == concurrent_payload




