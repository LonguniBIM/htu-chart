---
name: slp-orchestrator
description: >-
  Run the small-codebase S-L-P (Coordinator Gemini Neon, Peer Gemini 4 Hydrogen swarm coder/debater,
  Independent Reviewer 2-pass Codex Room) workflow for topstep-chart-app tasks and bug fixes.
---

# S-L-P Orchestrator (Coordinator = Gemini Neon)

Use this skill when executing tasks from `topstep-chart-app/task.md` or fixing bugs under `topstep-chart-app/`.

## 1. Topology (`harness/model-policy.json` `v3.0.0`)
- **Coordinator (`gemini-4-neon-medium` CLI primary, optional T3 `gemini-4-neon-high`; App `Orchestrator` `deprecated/optional` with `required: false`)**: Guard scope, Prop Firm Hard Read-Only (`SEC-001`), and `F01–F08` / `R01–R06`; author self-contained Task Packets; enforce `G0.5` (`brief_gate.py`); debate Peer findings as equal colleagues; verify commit reachability before `swarm(action="kill")`; run `build_verifier.py` and Independent Review; issue write-once receipts. App Internal Executor is strictly forbidden from editing Peer-owned product files.
- **Peer (`swarm` worker in `workspace="share"`)**:
  - Default Peer dispatch: `swarm(action="add", name="<role>", model="gemini-4-hydrogen-high", workspace="share", brief="...")`, communicating via `post_message` / swarm board.
  - Constrained low-risk Peer (`gemini-4-hydrogen-low`): allowed only when `brief_gate.py` (`G0.5`) classifies the packet as `zero-risk pure domain` (`Is Bugfix: No`, `Risk Tags: None`, pure domain paths only).
  - Bounded Peer escalation (`enable_escalated_peer: true`): `gemini-4-neon-medium` Peer `swarm` dispatch is active strictly via Option 1 single-use HMAC grant (`task_runner.py mint-escalation-grant --readiness <readiness.json>` after `failed_candidates >= 2`), keeping unbound `swarm(action="add")` and `swarm(action="model")` denied (`safety_hook.py` & `task_runner.py`, preserving CLI Coordinator and G4 reviewer roles per `R2 §4B`).
  - Legacy `peer-coder` subagent and `invoke_subagent(..., Model="flash")` / `flash_lite` tiers are discontinued and forbidden (`MOD-001`).
- **Independent Reviewer (`codex-room`)**: 2 independent read-only passes (`topstep-review-pass1`, `topstep-review-pass2`) via `codex_room_review.py` parallel on `gpt-6.2-sol` `medium` primary, or sequential `gemini-4-neon-medium` `agy` fallback only (`qualified_routes: ["gemini-4-neon-medium"]`; `gemini-4-carbon-high` removed, `claude-opus-5-5-medium` not promoted) against the materialized `frozen-src` snapshot of the exact candidate SHA.

## 2. Execution Loop (`G0` → `G5`)
1. **G0 — Intake & Task Packet**:
   - Read the target phase/task in `task.md` and `implementation_plan.md`.
   - Record `base_sha` (`git -C topstep-chart-app rev-parse HEAD`).
   - Author a self-contained Task Packet using [task-packet-template.md](./references/task-packet-template.md) and write it to `topstep-chart-app/harness/runs/<task-id>/packet.md`.
2. **G0.5 — Brief Readiness Gate (`brief_gate.py`)**:
   - Run `python topstep-chart-app/harness/scripts/brief_gate.py --packet <packet> --repo-root topstep-chart-app --out <readiness.json>`.
   - Validates the 5-column `### Boundary & Failure Matrix` whenever `persistence`, `concurrency`/`websocket`, or `session_calendar` is touched, and enforces `enable_escalated_peer: true` Option 1 single-use HMAC grant policy for `gemini-4-neon-medium` Peer escalation.
   - Halt (`BLOCKED_BRIEF`) if exit code != `0` or if Peer model fails policy eligibility.
3. **G1 — Dispatch Peer (`swarm`, `workspace="share"`) & Post-Launch Shadow Observer (`G0.5b`)**:
   - Spawn Peer via `swarm(action="add", model="gemini-4-hydrogen-high", workspace="share")` with [peer-system-prompt.md](./references/peer-system-prompt.md) contract and Task Packet path (`harness/runs/<task-id>/packet*.md`).
   - **Post-Launch Shadow Observer (Phase 1 `redacted_packet_allowed`, non-gating, auto-wired):** `.agents/hooks.json` (`topstep-semantic-gate-observer` `PostToolUse` on `swarm`) automatically invokes `semantic_gate.py --repo-root .. --post-tool-use-hook` **after** an accepted `swarm(action="add", ...)` completes (never before Peer choice; `task_runner.py check-dispatch` is preflight approval only), resolving `packet*.md` + matching `readiness*.json` from the worker `brief` and spawning the detached `--post-launch` observer (fail-closed without verified `paid-deployment-binding.json` and allowlist 3-field projection). Observer errors, timeouts, or fallbacks never alter G1 dispatch; set `TOPSTEP_SEMANTIC_GATE_DISABLE=1` for an instant hash-neutral operational stop.
   - Wait via `swarm_wait` for board messages (never poll).
4. **Debate & Adjudicate**:
   - If Peer posts `REOPEN_REQUEST` or `DEPENDENCY_REQUEST`, inspect the cited `file:line` and plan section directly, then reply with `ACCEPT_AMENDMENT` (incrementing `Packet Version` and re-running `G0.5`), `REJECT_WITH_RATIONALE`, or `ESCALATE_TO_HUMAN`.
   - If Peer posts `BLOCKED`, verify whether missing dependency or unobservable bugfix RED; never push Peer to fake RED or bypass failing gates.
5. **G2 — Bug-Fix RED → GREEN Gate**:
   - For bug fixes, require Peer's `red_to_green` evidence showing observed non-zero RED failure caused by the real bug on `base_sha` before accepting the fix.
6. **Commit Reachability & Landing (Before `swarm(action="kill")`)**:
   - Verify `git cat-file -t <candidate_sha>` returns `commit` in the main repository, fast-forward/merge `<candidate_sha>` into the integration branch, and ONLY then call `swarm(action="kill")`.
7. **G3 — Hard Gate (`build-verifier`, `frozen-src`)**:
   - On `<candidate_sha>`, run:
     `python topstep-chart-app/harness/scripts/build_verifier.py --root topstep-chart-app --phase <N> --strict-clean --commit <candidate_sha> --out topstep-chart-app/harness/runs/<task-id>/verifier.json`
   - On `VERIFIED` under `harness/runs/<task-id>/` (with `packet.md` and `VALID` `readiness*.json` present), `build_verifier.py` automatically creates/advances `harness/runs/<root_task_id>/ledger.json` to `REVIEW_FROZEN_G4` for `<candidate_sha>` so `G4` (`codex_room_review.py`) and `G4.5` (`semantic_gate_g4.py`) work automatically without manual `task_runner.py` setup.
   - If `FAILED`, send failures back to Peer (`REJECT_WITH_RATIONALE`) to fix and commit a new SHA.
8. **G4 — 2-Pass Independent Review (`codex_room_review.py`) & G4.5 Shadow Observer (`OP-G4-REAL`)**:
   - Follow the `codex-room-review` skill on the exact same `<candidate_sha>` (token usage billed with dual-axis `usage_schema_version = 2` semantics into `ledger.json`).
   - **Mandatory on every G4 `CHANGES_REQUESTED` (unless `TOPSTEP_SEMANTIC_GATE_DISABLE=1`):** After deciding Coordinator triage for each blocking `finding_id` (`FIX_IN_PEER` / `REPLAN_PACKET` / `ESCALATE_HUMAN` / `REFUTED_WITH_EVIDENCE`), commit the write-once Causal Decision Barrier via `python harness/scripts/semantic_gate_g4.py record-decision --review-json <CONSOLIDATED_REVIEW_JSON> --ledger-json <LEDGER_JSON> --tracker-json <G4_TRACKER_JSON> --readiness-json <READINESS_JSON> --decisions-json <DECISIONS_JSON>`. Once `record-decision` succeeds, `.agents/hooks.json` (`topstep-semantic-gate-g4-observer` `PostToolUse` on `run_command`) **automatically** spawns detached `semantic_gate_g4.py observe` (advisory-only, fail-closed, never alters G4/G5 authority).
   - If any blocking finding (`critical`/`high`/`medium`) is fixed in code, Peer commits a new SHA and **both** `build_verifier.py` and `codex_room_review.py` re-run on the new SHA.
9. **G5 — Immutable Write-Once Receipt & Verdict**:
   - Run `python topstep-chart-app/harness/scripts/receipt.py ...`.
   - Update `task.md`, `docs/features/README.md`, and `docs/statecharts.md` ONLY when `receipt.py` exits `0` (`VERIFIED`).
