# `topstep-chart-app` Harness Operations Guide

The harness synthesizes three engineering control systems:
1. **Small-Codebase S-L-P Topology (`harness/model-policy.json` `v3.0.0`)**:
   - **Coordinator** (`gemini-4-neon-medium` CLI primary and sole recommended Coordinator across `T0`–`T3`; `gemini-4-neon-high` not promoted after `0/3` timeout / `2.01x` cost in `T3` benchmark; App `Orchestrator` `deprecated/optional` with `required: false`, Internal Executor forbidden from editing Peer-owned product files): Guards scope & Prop Firm Read-Only compliance, authors Task Packets, runs `brief_gate.py` (`G0.5`), debates Peer signals as equal colleagues, verifies commit reachability before `swarm(action="kill")`, runs `build_verifier.py` (`G3`), dispatches Independent Review (`G4`), and issues write-once receipts (`G5`).
   - **Peer** (`swarm(action="add", model="gemini-helium-high", workspace="share")` default `T1` Peer since `2026-12-20`, replacing `gemini-4-hydrogen-high` with live performance tracking; `gemini-helium-low` constrained to `G0.5` zero-risk pure domain packets; `gemini-4-neon-medium` escalation Peer active strictly via Option 1 single-use HMAC grant `mint-escalation-grant` after `failed_candidates >= 2`, keeping unbound `swarm(action="add")` and `swarm(action="model")` denied per `R2 §4B`): Implements the scoped Task Packet in an isolated `share` worktree, writes value-first tests per `test-required.md`, challenges flawed specs (`REOPEN_REQUEST`, `DEPENDENCY_REQUEST`, `BLOCKED`) via `post_message`, and delivers an immutable `CANDIDATE_READY` commit SHA. Legacy `peer-coder` subagents and `flash` tiers are discontinued (`MOD-001`).
   - **Independent Reviewer** (`codex-room`: parallel `topstep-review-pass1` & `topstep-review-pass2` on `gpt-6.2-sol` `medium` primary; sequential `gemini-4-neon-medium` `agy` fallback only per `v3.0.0`, with `gemini-4-carbon-high` removed and `claude-opus-5-5-medium` not promoted): Executes 2 independent **read-only** passes against a materialized `frozen-src` snapshot of the exact candidate SHA.
2. **Lauren Tan Inverted Pyramid**: Enforces invariants mechanically via `.agents/hooks.json`, `safety_hook.py` (including Option 1 single-use HMAC grant guard for Neon Peer escalation), `arch_check.py`, `brief_gate.py` (including 5-column `Boundary & Failure Matrix` for `persistence`, `concurrency`/`websocket`, and `session_calendar` packets), `task_runner.py` (dual-axis `usage_schema_version = 2` accounting and `route_plan` execution), `build_verifier.py`, `verify_app.py`, statecharts, and the feature map.
3. **`test-required.md`**: Value-first tests protecting observable behavior, zero self-confirming mocks/tautologies, mandatory pre-fix **RED → GREEN** evidence for bug fixes, 2-pass consolidated review on identical SHAs, and write-once receipts (`VERIFIED` / `FAILED` / `BLOCKED`).

---

## Daily Operations Commands (run from `D:\01_DCMvn\Workspace\Lightchart`)

### 1. Environment, Hook & Policy Health (`doctor`)
```powershell
python topstep-chart-app/harness/scripts/verify_app.py doctor --json
```

### 2. Codex Login Routing & Verified AppContainer Box (No Login Sync Required)
`codex_room_sync.py` no longer copies `auth.json` or creates `~/.codex-runtime/topstep-review-*` folders. Old runtime folders under `%USERPROFILE%\.codex-runtime\topstep-review-*` are unused and may be deleted by the user.

- **With AI Quota (shim enabled in User PATH):** G4 automatically routes to the AI Quota auto target (`codex_route=ai_quota`).
- **Without AI Quota (or shim disabled):** G4 uses the user's native `codex login` (`codex_route=native`). Override with `--codex-route auto|ai_quota|native`.
- **In-memory credential hand-over (D8, D10):** Each boxed `codex exec` runs inside a zero-network-capability Windows AppContainer (`codex_box.py`) with a made-up login. The host-side `NetGate` (`codex_net_gate.py`) obtains the live ChatGPT authorization header in memory from the pinned folder's `codex app-server` helper and injects it only when forwarding to `https://chatgpt.com/backend-api/codex/responses` over TLS. Headers are never logged, stored, or placed in the box.
- **Verified outer sandbox (D11):** `-s danger-full-access` is permitted strictly inside a verified zero-capability AppContainer (Windows ACLs enforce read-only on the frozen snapshot and deny all user folders).
- **Run given back (pre-dispatch release):** If preflight stops before dispatch (missing/revoked login, API key, managed context, failed locks/box), the reservation is released (`run_released=true`) without mutating ledger state or consuming a round; the same SHA can be re-reviewed immediately after logging in.
- **API keys (D4):** Refused by default (`BLOCKED_AUTH`). `--allow-api-key-login` currently exits `BLOCKED_INFRA` (`api_key_handover_unproven`) until API-key hand-over is qualified.
- **Account comparison (D7):** Post-pass account drift in the pinned folder sets `account_changed=true` with a warning.
- **Not verified / not supported for Codex route:** Real ChatGPT logins in the Windows credential store are **not verified**; macOS/Linux (`platform_not_supported`, use `--backend agy`), company-managed Codex accounts (`managed_context`), and PCs behind an outbound corporate proxy are **not supported**.
- **After a Codex update (D5):** Untested versions run with a warning and `tested_version=false` only if effective locks, the running-process tool probe, and all gates pass. To promote a new version into `QUALIFIED_BINARY_HASHES`, re-run the GATE-1/GATE-2 test suite on it and record its SHA-256 hashes in `codex_launch.py`.

```powershell
# Verify command lock profile (no files written, no auth.json copied):
python topstep-chart-app/harness/scripts/codex_room_sync.py --verify-only
```

### 3. Validate Task Packet (`G0.5`) & Static Gates (`arch_check.py`, `build-verifier`)
```powershell
# One-time verifier dependency install (required whenever full harness/tests runs in parallel):
python -m pip install -r topstep-chart-app/harness/requirements-verifier.txt

python topstep-chart-app/harness/scripts/brief_gate.py --packet <PACKET_PATH> --repo-root topstep-chart-app --out <READINESS_JSON>
python topstep-chart-app/harness/scripts/arch_check.py --root topstep-chart-app
python topstep-chart-app/harness/scripts/build_verifier.py --root topstep-chart-app --phase 0 --strict-clean --commit <SHA> --out <VERIFIER_JSON>

# When invoking build_verifier.py manually on commits touching harness/, .agents/, or AGENTS.md (or with --full-harness-tests):
python topstep-chart-app/harness/scripts/build_verifier.py --root topstep-chart-app --phase 6 --strict-clean --commit <SHA> --step-timeout 600 --total-timeout 900 --out <VERIFIER_JSON>
```
*(Replace `--phase 1` .. `6` for the target phase. Commits touching `harness/`, `.agents/`, `AGENTS.md`, unreadable SHAs, worktree mode without `--commit`, or `--full-harness-tests` run the full `harness/tests` suite in parallel via `pytest-xdist` (`-n 8` with a short `bv-*` `--basetemp` cleaned up in `finally`); missing `pytest-xdist` fails closed with `BLOCKED` (`exit 2`). Product/docs commits run the serial core guard suite without requiring `pytest-xdist`, using product defaults `--step-timeout 360 --total-timeout 600` via `task_runner.py`.)*

### 4. Run 2-Pass Independent Lead Review (`G4`)
```powershell
# Dry-run prompt rendering & schema validation without API calls:
python topstep-chart-app/harness/scripts/codex_room_review.py --commit HEAD --task-id P1-01 --dry-run

# Execute 2 independent read-only passes against frozen-src for the exact candidate SHA:
python topstep-chart-app/harness/scripts/codex_room_review.py --commit <SHA> --task-id P1-01 --task-packet <PACKET_PATH> --fail-on-blocking

# Strict Codex CLI only, or explicit v3.0.0 canary-qualified Antigravity fallback (sequential):
python topstep-chart-app/harness/scripts/codex_room_review.py --commit <SHA> --task-id P1-01 --backend codex --fail-on-blocking
python topstep-chart-app/harness/scripts/codex_room_review.py --commit <SHA> --task-id P1-01 --backend agy --fallback-model gemini-4-neon-medium --fail-on-blocking
```

### 5. Generate Write-Once Acceptance Receipt (`G5`)
```powershell
python topstep-chart-app/harness/scripts/receipt.py `
  --task-id P1-01 --phase 1 --base-sha <BASE_SHA> --candidate-sha <CANDIDATE_SHA> `
  --verifier-json <VERIFIER_JSON> `
  --review-json <CONSOLIDATED_REVIEW_JSON>
```
*(For bug fixes, add `--bugfix --red-proof-json <RED_PROOF_JSON>`.)*

### 6. Phase 1 Semantic Gate Post-Launch Shadow Observer (`redacted_packet_allowed`, Non-Gating)
```powershell
# Verify Paid Prepay deployment binding matches current process GEMINI_API_KEY:
python topstep-chart-app/harness/scripts/provision_paid_binding.py --verify-only

# Standalone synthetic smoke run:
python topstep-chart-app/harness/scripts/semantic_gate.py `
  --repo-root topstep-chart-app `
  --synthetic-case-id smoke_pure_domain_low_risk

# Post-launch shadow observer on redacted real packet (run ONLY after swarm(action="add") is accepted):
python topstep-chart-app/harness/scripts/semantic_gate.py `
  --repo-root topstep-chart-app `
  --packet <PACKET_MD> `
  --readiness <READINESS_JSON> `
  --post-launch `
  --dispatch-attempt-id <ATTEMPT_ID> `
  --worker-handle <WORKER_HANDLE> `
  --selected-peer-model gemini-helium-high

# Report-only shadow aggregation & offline eval comparison (target checkpoint 2026-12-13):
python topstep-chart-app/harness/scripts/semantic_gate_report.py --repo-root topstep-chart-app
```
*(Set `TOPSTEP_SEMANTIC_GATE_DISABLE=1` for an instant hash-neutral operational stop without modifying `harness/model-policy.json`. Real-packet egress requires verified `%LOCALAPPDATA%/topstep-harness/paid-deployment-binding.json` and allowlist-only 3-field projection; Phase 2 enforcement remains deferred.)*

### 7. G4.5 Finding Triage & Disposition Advisor (Phase 1, Advisory-Only, OP-G4-REAL Active)
```powershell
# Commit write-once Coordinator triage decisions after finalized G4 CHANGES_REQUESTED:
python topstep-chart-app/harness/scripts/semantic_gate_g4.py record-decision `
  --review-json <CONSOLIDATED_REVIEW_JSON> `
  --ledger-json <LEDGER_JSON> `
  --tracker-json <G4_TRACKER_JSON> `
  --readiness-json <READINESS_JSON> `
  --decisions-json <DECISIONS_MAP_JSON>

# Detached Phase 1 real-shadow observer (fail-closed without matching interactive-TTY g4_triage_grant):
python topstep-chart-app/harness/scripts/semantic_gate_g4.py observe `
  --repo-root topstep-chart-app `
  --policy-path harness/semantic-gate-g4-policy.json `
  --review-json <CONSOLIDATED_REVIEW_JSON> `
  --ledger-json <LEDGER_JSON> `
  --tracker-json <G4_TRACKER_JSON> `
  --readiness-json <READINESS_JSON>

# Report-only G4.5 census, golden sensitivity & offline eval (independent of G0.5b):
python topstep-chart-app/harness/scripts/semantic_gate_report.py --repo-root topstep-chart-app --g4
```
*(G4.5 uses standalone `harness/semantic-gate-g4-policy.json`, preserving `harness/model-policy.json` and G0.5b parity untouched. Enabling paid grants via `provision_paid_binding.py --enable-g4-synthetic` / `--enable-g4-triage` unconditionally requires interactive TTY confirmation under the `trusted_local_operator_v1` boundary regardless of `--state-dir`; `--revoke-g4-synthetic` / `--revoke-g4-triage` linearize under `paid-deployment-binding.lock`, and `TOPSTEP_SEMANTIC_GATE_DISABLE=1` provides an instant kill switch. Supervisor and child worker share one absolute `time.monotonic()` cutoff (`QueryPerformanceCounter`/`QueryPerformanceFrequency` on Windows, `CLOCK_MONOTONIC` on POSIX). All Phase 1 real-shadow observations unconditionally record `exposure_cohort = "visibility_unverified"` and yield `INSUFFICIENT_EVIDENCE` for promotion.)*

### 8. Peer Model Performance Tracking (Hydrogen vs Helium)
```powershell
# Compare live Helium runs against the frozen pre-cutover Hydrogen baseline:
python topstep-chart-app/harness/scripts/peer_model_benchmark_report.py `
  --repo-root topstep-chart-app `
  --baseline topstep-chart-app/harness/evidence/peer-model-tracking/baseline-hydrogen.json `
  --format markdown

# Export updated JSON + Markdown comparison report:
python topstep-chart-app/harness/scripts/peer_model_benchmark_report.py `
  --repo-root topstep-chart-app `
  --baseline topstep-chart-app/harness/evidence/peer-model-tracking/baseline-hydrogen.json `
  --out-json topstep-chart-app/harness/evidence/peer-model-tracking/latest-comparison.json `
  --out-md topstep-chart-app/harness/evidence/peer-model-tracking/comparison-report.md
```

---

## Starting Phase 1 with Coordinator (S-L-P)
1. Confirm `verify_app.py doctor --json` reports `ok=true`, `hooks.ok=true`, and `model_policy.ok=true`, and `codex_room_sync.py --role all --verify-only` passes.
2. Prompt Coordinator (`gemini-4-neon-medium`) to start the target task from [task.md](../task.md) using the `slp-orchestrator` skill.
3. Coordinator authors the Task Packet, validates it through `brief_gate.py` (`G0.5`), dispatches Peer via `swarm(action="add", model="gemini-helium-high", workspace="share")`, verifies commit reachability and lands `<candidate_sha>` before `swarm(action="kill")`, runs `build_verifier.py` (`G3`) and `codex_room_review.py` (`G4`), and only marks [task.md](../task.md) complete when `receipt.py` (`G5`) exits `0` (`VERIFIED`).
