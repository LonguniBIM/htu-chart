# Workspace Protocol — Small-Codebase S-L-P + Codex Room

> Shared operational contract for `topstep-chart-app`, synthesizing `pstack-codex-room.md`, `lauren-tan-harness.md`, and `test-required.md`.

---

## 1. Authority & Role Separation

| Actor | Model / Tool | Owns | Forbidden Actions |
| :--- | :--- | :--- | :--- |
| **Human** | User | Product intent, priorities, `.env` secrets, trade-offs, irreversible approvals. | — |
| **Coordinator** (Supervisor + Lead) | **Gemini Neon** (`gemini-4-neon-medium` CLI primary, optional T3 `gemini-4-neon-high`; App `Orchestrator` deprecated/optional `required: false`) | Scope & Prop Firm compliance guard; self-contained Task Packets; `G0.5` `brief_gate.py`; debating & adjudicating Peer signals; landing Peer commits before `swarm(action="kill")`; running `build_verifier.py`, `codex_room_review.py`, `receipt.py`; final `ACCEPT` / `REJECT`. | App Internal Executor editing Peer-owned product files; accepting unverified claims or stale-SHA reviews; modifying `../lightweight-charts/`. |
| **Peer** (Coder & Debater) | **`swarm(action="add", model="gemini-helium-high", workspace="share")`** (`gemini-helium-low` constrained to `G0.5` zero-risk pure domain packets; `gemini-4-neon-medium` escalation Peer active strictly via Option 1 single-use HMAC grant after `failed_candidates >= 2`; legacy `peer-coder` subagent and `flash` tiers are forbidden) | Technical execution of scoped Task Packet in isolated `share` worktree, writing value-first tests, producing RED→GREEN proof for bugfixes, challenging flawed specs via `post_message`, committing immutable candidate SHA. | Inventing unapproved requirements, requesting/using escalated Neon Peer `swarm` dispatch, modifying `../lightweight-charts/`, `.env*`, `.agents/hooks.json`, or `harness/runs/**`, bypassing failing checks, marking `VERIFIED` without evidence, spawning sub-agents or swarm helpers. |
| **Independent Reviewer** | **Codex CLI** (`topstep-review-pass1`, `topstep-review-pass2` parallel on `gpt-6.2-sol` `medium` primary; sequential `gemini-4-neon-medium` `agy` fallback only per `harness/model-policy.json` `v3.0.0`; `gemini-4-carbon-high` removed, `claude-opus-5-5-medium` not promoted) | Strictly read-only, 2-pass cross-model inspection on exact candidate commit SHA (`frozen-src`). | Editing files, bypassing `read-only` sandbox, enabling native multi-agent (`[features].multi_agent = false`), running excluded or unqualified models. |

---

## 2. Self-Contained Task Packet Contract & `G0.5` Brief Gate

Every assignment from Coordinator to Peer must stand on its own (Peer starts fresh with no chat history) and pass `harness/scripts/brief_gate.py` (`G0.5`) before Peer dispatch:
1. **`Root Task ID`, `Task ID`, `Packet Version` & `Phase`**: Reference to `task.md` and `implementation_plan.md` findings (`F01–F08`, `R01–R06`).
2. **`Outcome` & `Contract`**: Exact observable behavior to build/fix and invariants to preserve.
3. **`Write Scope` & `Do-Not-Touch`**: Exact disjoint `Owned Paths` and `Denied Paths` (one writer per write scope at a time).
4. **`Base SHA`**: Current git commit SHA Peer builds from.
5. **`Bugfix? (Yes/No)` & `Risk Tags`**: If `Yes`, Peer MUST record pre-fix RED output before fixing. Whenever `touches_persistence || touches_concurrency_or_ws || touches_session_calendar`, the packet MUST include the 5-column `### Boundary & Failure Matrix` (`Input / State Class | Required Observable Outcome | Permitted Side Effects | Rollback / Failure Behavior | Acceptance Oracle / Test Ref`). `G0.5` (`brief_gate.py` & `safety_hook.py`) also enforces `enable_escalated_peer: false` (unconditionally blocking `gemini-4-neon-medium` Peer `swarm` dispatch while preserving CLI Coordinator and G4 reviewer roles per `R2 §4B`).
6. **`Budget USD` & `Required Local Checks`**: Exact `arch_check.py`, `pytest`, `ruff`, `pnpm`, `verify_app.py`, and `build_verifier.py` checks.

---

## 3. Equal-Colleague Debate & Escalation Signals

Peer is an **equal engineering colleague**, not an obedient assistant. Peer MUST stop and message Coordinator (`post_message` on the swarm board) when specs/code conflict:

### Peer Signals
- **`REOPEN_REQUEST`**: The Task Packet premise, API assumption, or audit constraint is wrong or incomplete. Must include: `evidence` (exact `file:line` or command output), `consequence`, and `proposed_change`.
- **`DEPENDENCY_REQUEST`**: Task requires an interface or file outside assigned `Write Scope`.
- **`BLOCKED`**: Missing dependency, environment failure, or unable to observe legitimate pre-fix RED on a bugfix (`BLOCKED — cannot reproduce regression on pre-fix code`).
- **`CANDIDATE_READY`**: Task scope implemented, local gates passed, changes committed cleanly to git in the Peer `share` worktree. Must include: `base_sha`, `candidate_sha`, `changed_paths`, `commands_run` (with exit codes), `red_to_green` (if bugfix), and `remaining_risks`.

### Coordinator Adjudication Responses
- **`ACCEPT_AMENDMENT`**: Updates Task Packet scope/contract (`Packet Version + 1`), re-runs `brief_gate.py`, and logs judgment if non-obvious.
- **`REJECT_WITH_RATIONALE`**: Explains technical justification with code/plan evidence; instructs Peer to proceed as specified.
- **`ESCALATE_TO_HUMAN`**: Pauses task when decision alters user product intent, security boundary, or cost.

---

## 4. `swarm` `workspace="share"` Commit Reachability Before `kill`

Because `swarm(action="kill")` permanently deletes the Peer's `share` worktree, Coordinator MUST:
1. Verify `git cat-file -t <candidate_sha>` returns `commit` in the main repository (fetching from the Peer worktree branch if needed).
2. Fast-forward or merge `<candidate_sha>` onto the target integration branch (`main`) and run `G3`/`G4`/`G5` on the immutable commit SHA.
3. Call `swarm(action="kill")` **only after** commit reachability and landing are verified.

---

## 5. Verification & Test Quality Policy (`test-required.md`)

1. **Value-First Contract**: Before writing any test, state: *"When [scenario] occurs, if the product has [defect], this test fails at [assertion], because the contract requires [expected]."*
2. **Forbidden Patterns** (enforced by `arch_check.py TEST-001` & Pass 1):
   - Comparing a value to itself (`assert True`, `assert x == x`).
   - Mocking the logic under test and asserting mock config.
   - Copying production math/formulas into the test helper to compute expected values.
   - Weak `not None` / "does not throw" assertions when concrete outputs are specified.
   - Swallowing exceptions (`except Exception: pass`) or unapproved `@pytest.mark.skip`/`xfail`.
3. **Bug-Fix RED → GREEN Gate**:
   - Reproduce failing behavior on pre-fix code (`base_sha`) with a targeted regression test -> observe non-zero exit due to the real bug (not import/syntax/fixture error) -> record exact RED evidence -> apply fix -> observe GREEN on `candidate_sha`.
   - If pre-fix RED cannot be observed -> **`BLOCKED`** (never fake RED by editing expected values or breaking setup).
4. **2-Pass Independent Review (`codex_room_review.py`)**:
   - Run `python harness/scripts/codex_room_review.py --commit <candidate_sha> --task-id <id> --task-packet <file> --fail-on-blocking`.
   - Pass 1 (`topstep-review-pass1`) audits correctness, concurrency, statecharts, and test sensitivity on `frozen-src`.
   - Pass 2 (`topstep-review-pass2`) audits security, Prop Firm Read-Only, `F01–F08`, and `R01–R06` on `frozen-src`.
   - Consolidation forbids majority-vote dismissal: **any blocking finding (`critical`, `high`, `medium`) from either pass keeps status `OPEN`**.
   - **Code fix after review invalidates prior review approvals**: Peer commits a new SHA and Coordinator re-runs both `build_verifier.py` and `codex_room_review.py` on the new SHA.
5. **No Gate Weakening & Model Governance (`MOD-001`)**: Never delete tests, weaken assertions, add unapproved skips, mask exit codes, or use models excluded by `harness/model-policy.json`.

---

## 6. Gate Lifecycle (`G0` → `G5`)

```text
G0   (Intake)      -> Coordinator writes Task Packet, confirms scope & Base SHA
G0.5 (Brief Gate)  -> brief_gate.py validates Packet, model eligibility & write-once readiness.json
G1   (Dispatch)    -> Peer (swarm workspace="share", gemini-helium-high) executes; may debate
G2   (RED Proof)   -> [Bugfix only] Peer proves real RED on pre-fix base_sha before fixing
G3   (Hard Gate)   -> build_verifier.py --commit <sha> runs gates inside frozen-src snapshot
G4   (Review)      -> codex_room_review.py runs 2 independent passes on identical frozen-src SHA (capped by ledger.json + attempts/: max_g4_rounds_per_root_task=6, max_g4_rounds_per_packet_version=3, max_g4_invocations_per_candidate_sha=2)
G5   (Acceptance)  -> Coordinator adjudicates findings + generates write-once receipt.py (VERIFIED/FAILED/BLOCKED; verifies ledger.json + attempts/ ceilings and transitions ledger to VERIFIED)
```

`G4 ↔ ledger.json ↔ G5` Hard Round-Cap Invariants (`R03`):
- `harness/model-policy.json` (`circuit_breakers`) and `task_runner.py` enforce `max_g4_rounds_per_root_task = 6` (`PAUSED_BUDGET`), `max_g4_rounds_per_packet_version = 3` (`NEEDS_REPLAN`, reset on `record_replan` while preserving `g4_rounds_total`), and `max_g4_invocations_per_candidate_sha = 2`.
- `codex_room_review.py` enforces OS-locked canonical `harness/runs/<task_id>/g4-tracker.json` (keyed by `Root Task ID` when declared, failing closed on corrupt trackers and persisting discovered child/sibling attempts) + `attempts/` caps and `ledger.json` caps (`spent + reserved` preflight budget guard, `packet_version` / `packet.md` epoch enforcement, and atomic `in_flight` / `active_g4_reservations` with `pid`, `process_create_time`, and whole-attempt `hard_deadline_utc`) **before** creating `out_dir`, `.review-attempt.lock`, `.dispatch-started.json`, or `frozen/`, or spawning any CLI subprocess. Lock acquisition across `_preflight_g4_caps`, `reclaim_stale_g4_reservations`, and `record_replan` follows a global lock DAG (`task_runner.collect_sorted_g4_lock_paths`: deduplicated root + child/sibling tracker locks sorted lexicographically before `_ledger_lock(ledger_path)`).
- While a reviewer pass executes, `_run_subprocess_with_watchdog` writes `.active-pass-<pass_name>.pid.json` (`pid`, `process_create_time`, `pass_name`) immediately after `spawn_managed_process` (unlinking it on process exit) and streams stdout/stderr line-by-line with `flush()` into `pass*.raw.jsonl` and `pass*.stderr.log` (`SR-01`), preserving incurred token usage across hard kills. Stale reservations (dead/reused PID or expired `hard_deadline_utc` with verified tree kill) are reclaimed idempotently by `task_runner.reclaim_stale_g4_reservations`: before classifying Stage A/B/C, `_cleanup_active_reviewer_children` terminates any live matching child recorded in `.active-pass-*.pid.json` (failing closed if child identity cannot be verified or terminated), and `_materialize_tracker_legacy_counts` snapshots legacy `completed_rounds` / `packet_rounds` before Stage-A/B/C tracker mutations. Reclaim covers `PRE_DISPATCH` (`.reclaimed.json` + SHA-invocation refund), `CONSOLIDATED`, and `PARTIAL_PASS_INTERRUPTED`/`DISPATCHED_INTERRUPTED` (`G4_RESERVATION_RECLAIMED`, billing raw logs once, quarantining corrupt pass JSONs to `pass{1,2}.corrupt.json`, preserving valid partial-pass blockers + historical standalone pass blocker checks in `_has_prior_blocking_review`, and auto-linking `--resume-from` within `max_g4_invocations_per_candidate_sha`). `record_replan` also fails closed (`exit 2`) if any non-dry-run `.review-attempt.lock` remains without `consolidated-review.json` or a `PRE_DISPATCH` `.reclaimed.json`.
- `_finalize_and_exit` / `_record_g4_outcome` (`SR-02`) verify active `reservation_id` + epoch/SHA/state (`_is_matching_ledger_reservation`) across tracker and ledger under `_ledger_lock` **before** calling `_write_once_outputs`, failing closed as `STALE_RESERVATION` (`exit 2`, zero outputs written, zero round increments, idempotent raw-log billing + `G4_STALE_RESERVATION_IGNORED` preserved when ledger exists) whenever missing/reclaimed, epoch/SHA-mismatched, corrupt tracker without a proving ledger, or configured `ledger_path` is missing. Reviewer pass defaults enforce +50% safety ceilings (`1800s` CLI pass ceiling / `900s` runner pass ceiling, `270s` Codex idle, `630s` AGY silent-thinking idle floor). When `fallback_on_5h_window_exhausted` (`true`, default `primary_window_exhausted_percent = 90.0`) is enabled, it probes `codex app-server` `account/rateLimits/read` preflight (`init_timeout_sec=3.0`, `read_timeout_sec=6.0`) and routes directly to the `v3.0.0` canary-qualified `agy` fallback (`qualified_routes: ["gemini-4-neon-medium"]`, `gemini-4-carbon-high` removed, `claude-opus-5-5-medium` not promoted) on window exhaustion without invoking `codex exec`. `codex` passes execute in parallel (`parallel_passes: true`) while `gemini-4-neon-medium` `agy` passes execute sequentially (`parallel_passes: false`, `launch_stagger_sec: 0.0`) to prevent Antigravity daemon conversation-init contention, and 0-token `agy` startup races retry once before `BLOCKED_INFRA`. Post-run, it bills all non-reused `pass{1,2}*.raw.jsonl` logs using dual-axis v2 usage semantics (`usage_schema_version = 2` with canonical 4-tuple `(usage_schema_version, source_format, cache_included_in_input, thinking_included_in_output)` via `normalize_usage_counters` / `apply_usage_counters`), transitions `ledger.json`, and exits `2` if `PAUSED_BUDGET` or `STALE_RESERVATION` triggers.
- `receipt.py` (`G5`) evaluates canonical/child/sibling `g4-tracker.json` (failing closed on corrupt trackers), `attempts/`, and `ledger.json` atomically under `_ledger_lock` before writing `receipt.json`, blocking (`exit 2`, `conclusion="BLOCKED"`) whenever `ledger.json` is halted (`PAUSED_BUDGET`, `BLOCKED*`), skipped `G4`, or `g4_rounds_total` / `g4_rounds_in_packet` / `candidates_in_packet` / `g4-tracker.json` / `attempts/` exceeds policy caps.
- Post-`VERIFIED` frozen working-tree cleanup: once `G5_VERIFIED` and `receipt.{json,md}` are durably persisted, `receipt.py` invokes `cleanup_verified_frozen_trees` (only when `ledger.state == "VERIFIED"`, `active_g4_reservations` / `in_flight` are empty, and no unresolved `.review-attempt.lock` exists) to remove `<run_dir>/frozen/topstep-chart-app`, `<run_dir>/frozen/_site_guard`, and `<attempt_dir>/frozen/topstep-chart-app` strictly inside `harness/runs/` while preserving audit artifacts (`candidate.patch`, `prompts/`, hashes, logs, `consolidated-review.*`, `verifier*.json`, `receipt.*`, `ledger.json`, `packet*.md`, `readiness*.json`). Outcomes are written atomically to `frozen-cleanup.json` beside `receipt.json`; per-target `OSError`s warn without rolling back `G5_VERIFIED` and can be retried via `receipt.py --cleanup-frozen-only --receipt-json <path>`.

Only **`VERIFIED`** from `receipt.py` allows Coordinator to mark a task complete in `task.md`.


## G4 Codex Login Routing (`TP-20261229-02`)
- **Route resolution:** On Windows, G4 uses AI Quota (`%LOCALAPPDATA%\AI-Quota\bin\codex.exe` when in User PATH) by default and falls back to native `codex login` when AI Quota is absent or disabled. On macOS/Linux, the Codex route exits `BLOCKED_INFRA` (`platform_not_supported`) and directs the caller to `--backend agy`.
- **Zero auth copying & verified isolation:** `auth.json` is never copied; old `~/.codex-runtime/topstep-review-*` folders are unused. Each Codex pass runs in a zero-network-capability Windows AppContainer (`codex_box.py`) behind a per-launch host-side `NetGate` (`codex_net_gate.py`) with in-memory credential hand-over (`D8`/`D10`), running-process local tool probe, `AsyncFunction` script guard, full 64-hex SHA-256 rehearsal validation, and Gate 1/Gate 2 checks.
- **Pre-dispatch release:** Preflight failures release the reservation (`run_released=true`) without mutating ledger state or consuming a round.
- **Receipt qualification:** `receipt.py` refuses reports marked `qualified=false` (such as `--consolidate-only`) while remaining backward-compatible with historical reports.
