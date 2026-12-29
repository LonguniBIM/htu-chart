---
name: codex-room-review
description: >-
  Run mandatory 2-pass read-only Independent Review on an immutable git commit SHA
  for topstep-chart-app using AI Quota auto-target or native Codex login routing.
---

# Codex Room 2-Pass Independent Review

Use this skill at Gate `G4` for every candidate commit before acceptance.

## 1. Verify Codex Login Route & Locks (No Login Sync Required)
Login sync (`~/.codex-runtime`) is retired and `auth.json` is never copied. Run:
```powershell
python topstep-chart-app/harness/scripts/verify_app.py doctor --json
```
- **With AI Quota enabled (shim on User PATH):** G4 automatically routes to the AI Quota selected target (`codex_route=ai_quota`).
- **Without AI Quota (or shim disabled):** G4 falls back to the user's native `codex login` (`codex_route=native`). Use `--codex-route auto|ai_quota|native` to override.
- **API keys:** Refused by default (`BLOCKED_AUTH`); `--allow-api-key-login` remains blocked with `BLOCKED_INFRA` (`api_key_handover_unproven`) until qualified.
- **Run given back:** If preflight stops before dispatch (e.g., missing/revoked login), the reservation is released without touching ledger state (`run_released=true`), so the same SHA can be re-reviewed immediately after logging in.
- **Old runtime folders:** `~/.codex-runtime/topstep-review-*` is unused and may be deleted by the user.

## 2. Execute 2 Independent Read-Only Passes on Exact Candidate SHA (`frozen-src`)
Verify `git -C topstep-chart-app status --porcelain` is clean, then run:
```powershell
python topstep-chart-app/harness/scripts/codex_room_review.py `
  --commit <CANDIDATE_SHA> `
  --base <BASE_SHA> `
  --task-id <TASK_ID> `
  --task-packet <PACKET_PATH> `
  --fail-on-blocking
```

### Backend Priority & Policy-Governed Fallback (`--backend auto`, default)
- **`--backend auto` (default)** always prioritizes **Codex CLI** (`gpt-6.2-sol`, `medium` reasoning effort) first.
- Fallback to **Antigravity CLI (`agy`)** is governed by `harness/model-policy.json`: check `roles.independent_reviewer_fallbacks.qualified_routes` for canary-qualified fallback routes (none are qualified until `reviewer_canary.py` promotes a candidate). Excluded models (`MOD-001`) are rejected fail-closed with exit `2` (`BLOCKED`).
- When a fallback route runs, `codex_room_review.py` verifies `git status --porcelain` and `frozen-src` tree hashes are unchanged before/after, and records `review_backend`, `review_model`, `fallback_used`, and `fallback_reason` in `consolidated-review.json` and `receipt.json`.
- Use `--backend codex` to require Codex CLI strictly, or `--backend agy --fallback-model <QUALIFIED_ROUTE>` when Codex CLI quota is exhausted and a canary-qualified fallback exists.

## 3. Rules & Blocking Behavior
- **Never** treat a single pass or same-context self-review as independent review.
- **Never** dismiss a finding raised in one pass by voting against the other pass.
- **If primary Codex CLI and canary-qualified fallback routes are unavailable or unauthenticated**: report `BLOCKED` honestly; never fake independent review or use excluded/unqualified models.
- **If any code changes occur after review**: commit a new SHA and re-run **both** `build_verifier.py` and `codex_room_review.py` on the new SHA. Never carry forward a stale-SHA approval.
- To refute a false-positive blocking finding without editing code, record `{ "id": "...", "status": "REFUTED_WITH_EVIDENCE", "rationale": "...", "evidence_ref": "..." }` in `dispositions.json` and pass it to `receipt.py`.

## 4. Mandatory Advisory-Only G4.5 Finding Triage Observer (OP-G4-REAL Active, Auto-Observed)
- **Zero Authority Over G4/G5:** `harness/scripts/semantic_gate_g4.py` is strictly advisory-only and **never** alters 2-pass `codex_room_review.py` verdicts, `receipt.py` exact-SHA acceptance, or Coordinator-owned `dispositions.json`. Even Row 3 (`CANDIDATE_REFUTE_REVIEW`) carries zero automatic dismissal authority.
- **Owner-Authorized Activation & Fail-Closed Guard:** `harness/semantic-gate-g4-policy.json` is currently configured for Owner-authorized `OP-G4-REAL` (`"mode": "advisory_with_fallback"`, `"outbound_data_policy": "redacted_g4_allowed"`). Transport remains strictly fail-closed (`0` calls) unless a matching non-revoked `g4_triage_grant` exists in `%LOCALAPPDATA%/topstep-harness/paid-deployment-binding.json` (provisioned exclusively via interactive TTY confirmation in `provision_paid_binding.py`) and `TOPSTEP_SEMANTIC_GATE_DISABLE != "1"`.
- **Causal Decision Barrier & Auto-Triggered `observe`:** `build_verifier.py` (`G3`) automatically initializes/advances `harness/runs/<root_task_id>/ledger.json` into `REVIEW_FROZEN_G4` on every `VERIFIED` run under `harness/runs/` (when `packet.md` and a `VALID` `readiness*.json` are present), so `codex_room_review.py` (`G4`) automatically binds the ledger and records `CHANGES_REQUESTED` provenance for `G4.5`. On every finalized G4 `CHANGES_REQUESTED` (unless `TOPSTEP_SEMANTIC_GATE_DISABLE=1`), Coordinator **must** commit write-once `g4_triage_decision.json` via `python harness/scripts/semantic_gate_g4.py record-decision --review-json <CONSOLIDATED_REVIEW_JSON> --ledger-json <LEDGER_JSON> --tracker-json <G4_TRACKER_JSON> --readiness-json <READINESS_JSON> --decisions-json <DECISIONS_JSON>`. Immediately after `record-decision` completes without error, `.agents/hooks.json` (`topstep-semantic-gate-g4-observer` `PostToolUse` on `run_command`) **automatically** spawns detached `semantic_gate_g4.py observe` (no prompt reminder or second command required). All Phase 1 real-shadow observations are tagged `exposure_cohort = "visibility_unverified"` (`INSUFFICIENT_EVIDENCE` for promotion).
