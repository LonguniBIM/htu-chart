# G4 Codex Login Routing — Implementation Plan (Candidate v1)

- **Status:** Waiting for Human review. No code has been changed.
- **Aligned with:** `11-g4-codex-login-routing-spec-candidate-v2.md`
- **Baseline:** branch `main`, commit `fefef959b4e6a660cf197101332d813865479c55`
- **Scope:** `harness/` and harness docs only. No edit in `backend/`, `frontend/`, `research/`, `.agents/hooks.json`, `harness/model-policy.json` or `harness/runs/`.

---

## 0. Gates Before Coding

1. **Decisions D1–D3:** approved by the Human on 2026-12-29.
2. **Risk R1:** tested on 2026-12-29 (Spec E12, E13). Solved in the design.
3. **Spec v2 and this Plan:** pending. New for the Human: RC-9 and Spec section 3.8 (a missing login does not use up the run).
4. The Coordinator writes the Task Packet with the matrix of Spec section 4, and `brief_gate.py` passes. `Bugfix? Yes`.

---

## 1. Slices

Each slice is one commit with its tests, in this order. All tests use fake codex programs and passed-in paths. No test reads the real registry, the real `~/.codex` or the AI Quota folder.

### Slice 1 — Route and launch command

**Files:** new `harness/scripts/codex_launch.py`; `harness/tests/test_codex_launch.py`

A new module keeps this logic out of the 7,700-line review script and lets `verify_app.py` use it.

| Function | Job |
| :--- | :--- |
| `resolve_codex_route(mode, *, local_appdata, user_path, path)` | Spec 3.1. Returns route, command prefix and reason. |
| `build_child_env(route, base_env)` | Removes `CODEX_HOME` for `ai_quota` only; removes `WindowsApps` folders from the child PATH on Windows. |
| `build_codex_exec_command(...)` | The one place for all locks of Spec 3.3, with the login-store value if there is one. |
| `verify_codex_command(argv, env)` | Fails closed when a lock is missing, changed or repeated with another value. |

**Tests:** T1, T2, T4, T6, T7, T10, T12; T13 (value passed when set, absent when not set). T10 has one case for each lock.

### Slice 2 — Login preflight and release of the run

**Files:** `codex_room_review.py` (`probe_codex_rate_limits` at `:878`, start of `_execute_after_preflight`), `task_runner.py` (Stage A of `reclaim_stale_g4_reservations`, about `:3867-3953`), `test_codex_room.py`, `test_task_runner.py`

1. **RED first (RC-9, RC-8):** no login → log in → run again on the same SHA. Today the second run is refused. Also `Not logged in` must give `BLOCKED_AUTH`.
2. Extend the probe to return a small result object: `codexHome`, login store, quota, error text. `evaluate_codex_window_exhaustion` keeps its input format.
3. Run the preflight after `_preflight_g4_caps` has reserved the run and before the frozen tree is made. It starts no pass, so `.dispatch-started.json` is not written. Skip it for `--backend agy`, `--dry-run` and when both passes are reused.
4. Move Stage A into a shared function `release_pre_dispatch_reservation(...)`. The reclaim and the login block both call it. The lock order stays as it is: sorted tracker locks, then the ledger lock.
5. Add `not logged in` and `authentication required` to `CODEX_AUTH_RE`.
6. The quota guard uses the same probe result, so codex is asked once per run.

**Tests:** T3, T5a, T5b, T8; the release gives back exactly one invocation, also when called twice; a login error after a pass has started still counts as today; every existing reclaim test passes **unchanged**.

### Slice 3 — Use the new launch path in G4

**Files:** `codex_room_review.py` (`resolve_codex_command` `:278`, `_run_codex_pass` about `:3950-4010`, `main` options, report fields), `harness/codex-room/prompts/pass1-correctness.md`, `pass2-security.md`, `overlays/`, `test_codex_room.py`

1. **RED first (RC-7):** every command refused, exit 0, valid JSON. Today the pass is accepted.
2. Both passes use Slice 1. The harness no longer sets `CODEX_HOME`.
3. Move `developer_instructions` from the two overlay files into the top of the two prompt files, and add the UTF-8 rule for Windows (Spec 3.4). Remove the overlay files. The `agy` route uses the same prompts: its text must stay valid there, and its tests must pass.
4. Add the read-evidence gate for new and for reused passes. It applies to codex passes only; `agy` logs have another format.
5. Add `--codex-route` and the audit fields of Spec 3.7.
6. Keep `resolve_codex_command` as the `native` lookup, because about 30 tests replace it.

**Tests:** T9 for a new and a reused pass; T11; report fields present and free of tokens, emails and full home paths; parallel and `--sequential` runs.

### Slice 4 — Doctor, sync and docs

**Files:** `verify_app.py`, `codex_room_sync.py`, `codex-room-sync.ps1`, `test_verify_app.py`, `test_codex_room.py`, `harness/README.md`, `docs/WORKSPACE_PROTOCOL.md`, `docs/harness-portability-setup-guide.md`, `docs/features/README.md`, `.agents/skills/slp-orchestrator/SKILL.md`

1. `codex_room_sync.py`: remove `sync_role`, auth copying and `verify_role`. Keep `is_excluded_model`, `load_model_policy` and the model constants, which `receipt.py`, `reviewer_canary.py` and `task_runner.py` import.
2. `--verify-only` checks the command. `--role` alone prints that sync is no longer needed and exits 0, so old runbooks do not break.
3. `doctor` shows the route, version, login and locks. A missing codex login is a warning, not a failure, as today.
4. Docs: how to log in with and without AI Quota; the old `~/.codex-runtime/topstep-review-*` folders can be deleted by the user; the old troubleshooting row for `token_revoked` is replaced.
5. Rewrite the tests that build `.codex-runtime`. **The number of checks for model, effort, read-only and approval must not go down.**

---

## 2. Verification

**After each slice:** the slice's test files, plus `ruff` and `arch_check.py`.

**After Slice 4 (G3):** `build_verifier.py --commit <sha> --phase 6 --strict-clean --step-timeout 600 --total-timeout 900`. A commit in `harness/` runs the full harness suite.

**G4 for this change:** use the **current** harness on `main` with `--backend agy`, the qualified fallback route. The new code must not be the only judge of itself, and the old codex route has no valid login.

**Live checks after G4, before G5**

| # | Check | Pass when |
| :--- | :--- | :--- |
| L1 | One full run with AI Quota on | Both passes finish; the report names the target account |
| L2 | The user runs `codex login`, then a run with `--codex-route native` | Both passes finish; account is `default` |
| L3 | Turn the shim off in AI Quota, run `doctor`, turn it on again | `doctor` shows `native`, then `ai_quota` |
| L4 | `reviewer_canary.py` | All cases pass with one `execution_contract_sha256` |
| L5 | Ask the reviewer to start a sub-agent and to write a file | Both are impossible |
| L6 | With `--codex-route native` and no default login: run G4, then `codex login`, then run the same SHA again | First run `BLOCKED_AUTH`, second run starts |

L2, L3 and L6 need the user, because they change the user's login or AI Quota settings. L6 can use a scratch task id. L1, L2 and L4 use codex quota; the real run of 2026-12-29 used about 1.46 million input tokens for both passes, 89% of them cached.

---

## 3. Risks During the Work

| Risk | Handling |
| :--- | :--- |
| Moving Stage A changes the reclaim of stale runs | Move only, no logic change; existing reclaim tests stay unchanged. |
| The prompt change makes reviews weaker | The instruction text is moved word for word; the canary must pass. |
| A later codex version changes a flag | `verify_codex_command` checks our command, not codex. The version is recorded in every run, and L4 and L5 are repeated for a new version. |
| Another G4 run is active when the change lands | Land it when no reservation is active; `doctor` and the tracker show this. |

---

## 4. Rollback

Revert the four commits. There is no data migration, and old attempt folders stay readable. The old route needs a new login in both `~/.codex-runtime` folders before it works again.

---

## 5. Out of Scope

- Findings of the trial review of `TP-20261229-01` (1 high, 5 medium). They need their own decision.
- Any change in AI Quota.
- A normal (non-Store) installation of PowerShell 7. It would also solve the encoding problem, but the harness must work without it.
