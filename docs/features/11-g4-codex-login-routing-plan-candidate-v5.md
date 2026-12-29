# G4 Codex Login Routing — Implementation Plan (Candidate v5)

- **Status:** Waiting for the Human. No code has been changed.
- **Aligned with:** `11-g4-codex-login-routing-spec-candidate-v6.md`
- **Supersedes:** `11-g4-codex-login-routing-plan-candidate-v4.md` (kept unchanged)
- **Reasons for the changes:** `11-g4-codex-login-routing-final-review-response-3.md`
- **Baseline:** branch `main`, commit `fefef959b4e6a660cf197101332d813865479c55`
- **Scope:** `harness/` and harness docs only. No edit in `backend/`, `frontend/`, `research/`, `.agents/hooks.json`, `harness/model-policy.json` or `harness/runs/`.

---

## 0. Gates Before Coding

1. **D1–D9:** approved by the Human on 2026-12-29.
2. **D4 and D5 in the slices:** API-key login stops the run unless `--allow-api-key-login` is given (T16); an untested codex version runs with a warning if the effective locks are correct (T17).
3. **D6 (clean canary case):** change the case, keep 4 of 4. Slice 4 only.
4. **Spec v6 and this Plan:** approval pending, after the extra independent review of DR-002 and DR-004.
5. No technical test is open that could change the design (Spec E23–E50). The first real request through the gate is L5.
6. The Coordinator writes the Task Packet with the matrix of Spec section 4, and `brief_gate.py` passes. `Bugfix? Yes`.

---

## 1. Slices

Each slice is one commit with its tests, in this order. All tests use fake codex programs and passed-in paths. No test reads the real registry, the real `~/.codex` or the AI Quota folder. The old path keeps working until slice 3 switches to the new one.

### Slice 1 — Launch module

**Files:** new `harness/scripts/codex_launch.py` and `codex_net_gate.py`; `schema_utils.py` (`spawn_managed_process` gets `net_limit=False`; the default keeps today's behaviour); `harness/tests/test_codex_launch.py`, `test_codex_net_gate.py`

| Function | Job | Spec |
| :--- | :--- | :--- |
| `resolve_codex_route(mode, *, local_appdata, user_path, path)` | Route, command prefix, reason | 3.1 |
| `build_child_env(base_env, pinned_home)` | Removes `CODEX_API_KEY`, `CODEX_ACCESS_TOKEN` and `WindowsApps` folders; sets the pinned home | 3.3, 3.4 |
| `lock_profile(platform)` | The one list of locks and values. The command, the check, the preflight and the contract hash all use it | 3.3, 3.7 |
| `build_codex_exec_command(...)`, `verify_codex_command(...)` | Build and check the command | 3.3, 3.6 |
| `check_effective_locks(config)` | Compares a `config/read` answer with the profile | 3.2 |
| `classify_account(answer)` | `chatgpt`, `apiKey`, none, unknown | 3.2 |
| `check_managed_context(requirements, layers)` | Refuses company-managed settings and unknown layers | 3.2 |
| `find_real_program(app_server_pid)` | Path and SHA-256 of the one real codex program in the process tree; none or more than one is `preflight_failed` | 3.2 |
| `net_limit=True` in `spawn_managed_process` | Sets the 1 byte/s limit on the job before the program is resumed; an error stops the start | 3.3 |
| `check_box()` | Self-test with a program and its child, and the control outside the box | 3.2 |
| `NetGate(mode, tool_hash=None, target=...)` | One gate per start. Modes: `login_check`, `rehearsal` (fake model, forwards nothing), `review` (checks, then forwards). Keeps its own record. Standard library only | 3.2, 3.3 |
| `check_request(headers, body, expected)` | The check before forwarding, as a pure function | 3.3 |
| `rehearse_synthetic(...)`, `rehearse_context(...)` | Both rehearsals; the second returns the tool hash | 3.2 |
| `write_first_read(...)`, `check_first_read(raw_log, command, content)`, `find_forbidden_items(raw_log)` | Gates 1 and 2 | 3.5 |

**Tests:** T1, T2, T4, T6, T7, T10, T12, T13, T15, T22, T23, T26–T30. Gates as pure functions: T9 and T14. T9 covers: no command, failed read, `dir` only, unrelated file, **the unique name only mentioned while the lines come from another file**, a mixed command, the same lines from a copy outside the frozen folder, right command with an output without the secret, cut output, the known shell prefixes, real first read beside failed commands, tiny patch, only deletions, non-ASCII text, 8 KB cut, nothing to compare. T14 covers each forbidden type and an unknown type.

**T26 (box and gate, real job objects and sockets, no login, no provider):**
- A test program and its child that ignore the proxy cannot connect by TCP and get no answer by UDP; a second look at the system's connection list shows no open outside connection. The control without the limit connects. If the test PC has no internet, the test is reported as skipped, not passed.
- Limit cannot be set → no start. Gate absent, or stopped in the middle → nothing gets out, `gate_lost`.
- Refused: another host, another port, an IP address, wrong random name, unknown path, web socket.

**T28 (attribution):** two parallel passes and one retry; only one gate forwards a request → the other pass is `route_unverified`. A good login check or rehearsal never qualifies a pass.

**T29 (capability):** made-up folders and a fake forward target that counts requests. Synthetic good, real folder with a forbidden tool, with an unknown tool, or with a managed plan → stopped before dispatch. Tools change between the context rehearsal and the pass, or between two requests of one pass → **count of forwarded requests does not rise**. Same tools → forwarded.

**T30 (login secrecy):** a made-up login with a known text; after success, refusal, crash and time-out, no output file, log or error holds this text. The gate refuses a target with a wrong certificate.

**T27:** requirements present, unknown layer, both empty; codex stops because of workspace policies.

### Slice 2 — Preflight, order and release

**Files:** `codex_room_review.py` (`probe_codex_rate_limits` `:878`, freeze and reuse `:6719-6955`, dispatch and probe `:7617-7625`), `task_runner.py` (Stage A `:3860-3952`), `test_codex_room.py`, `test_task_runner.py`

1. **RED first (RC-9, RC-8):** no login → log in → same SHA again; today the second run is refused. `Not logged in` must give `BLOCKED_AUTH`.
2. Move Stage A into a shared function `release_pre_dispatch_reservation(...)` **without a logic change**. All existing reclaim tests pass unchanged. This is the first commit step, before anything else uses it.
3. Extend the probe to the typed results of Spec 3.2. `evaluate_codex_window_exhaustion` keeps its input format. One retry for a missing answer.
4. Hold reused passes in memory. After the preflight write `.dispatch-started.json`, then the reused files.
5. Run the preflight in the order of Spec 3.2: box self-test → login and rules → real program → synthetic rehearsal → context rehearsal. The synthetic one uses its own login folder inside the attempt and removes it afterwards. Time-outs end every program and every gate.
6. Add the owner check and the output line for a released run.

**Tests**
- T3 and T5b through the normal `task_runner` entry point, without editing the ledger. T5a, T8, T12, T16, T17, T22, T23, T26, T27, T29. For T23 the fake `exec` differs from the fake app-server in a lock, in a tool and in the program file. T22 covers: unknown type with the option, exact effect of the option.
- T18: fresh run, resumed run with one reusable pass, two reusable passes (no preflight), run with a tracker only, stop at each of the five preflight steps. Check ledger state, tracker, rounds and cost each time.
- T20: release called twice; a fault after the ledger write and after the tracker write; then the normal reclaim. Exactly one refund.
- T25: interruption after the dispatch marker and between the two reused files. A result written without the new proof, or without a `transport` record, keeps its findings but is not reusable.
- T11 for the preflight and the rehearsal: timeout ends wrapper and child.
- A login error after a pass has started is counted as today.

### Slice 3 — Switch G4 to the new path

**Files:** `codex_room_review.py` (`_run_codex_pass` about `:3950-4010`, `PROVENANCE_TUPLE_KEYS` `:122`, contract `:755`, report `:7056`, options), `receipt.py` (only: refuse `qualified=false`), `harness/codex-room/prompts/`, `overlays/`, `test_codex_room.py`, `test_receipt.py`

1. **RED first (RC-7, RC-10, RC-11):** every command refused with exit 0 and valid JSON; and `CODEX_API_KEY` reaching the child. Both are accepted today. `AGENTS.md` of the live tree: the two options are missing in today's command.
2. Both passes and all retries use slice 1 with the pinned home.
3. Move `developer_instructions` from the overlay files into the top of the prompt files, word for word, and add the UTF-8 rule. Remove the overlay files. The `agy` route uses the same prompts; its text must stay valid there and its tests must pass.
4. Write the first-read file for each pass, add the block with the designated command to the codex prompt only, and add the file to the integrity check.
5. Run each pass in its own box with its own gate and the recorded program file; check the program hash right before each start. End a pass at the first request that the gate refuses in the check, or when the gate is lost. Afterwards run both gates, the route check of this pass, the program hash and the account comparison, before provenance is written. They apply to codex passes only.
6. Add `review_contract_sha256` and the qualification to provenance, the new inputs to the execution contract, and the report fields.
7. Add `--codex-route` and `--allow-api-key-login`. Keep `resolve_codex_command` as the `native` lookup, because about 35 tests replace it.

**Tests**
- T22 through the full script: after the check, an API key or another ChatGPT login is put into the same folder; the second account answer is missing.
- T25, second part: a `--consolidate-only` report is marked `qualified=false` and is refused by `receipt.py`; today it is not refused (RED first).
- T26, T28, T29 and T30 through the full script, parallel and `--sequential`, with a fake forward target. Also: an API key in the folder after the check, refused by the gate; and the answer `api_key_not_supported` from the target. Both are `BLOCKED_AUTH`.
- T24: the request of a rehearsal in a nested test repo holds no live `AGENTS.md`.
- T19: change only the launch module, only the gate call in `codex_room_review.py`, only a lock, only the prompt, only `DISQUALIFIED_VERSIONS` → hash changes, no reuse. Change only the account or only the installed codex version → reuse stays. Incomplete qualification, or a `transport` record that is missing, bad or from another pass → no reuse, also when both passes are reusable. An old pass without the key → run again, open findings carried forward. One codex and one `agy` pass. Usage is not counted twice.
- T9, T14 and T11 through the full script. After `no_source_read`, a resume of the same SHA with `--backend agy` is allowed once. `receipt.py` accepts a report without the new fields. Report fields are present and hold no token, email or full home path. Parallel and `--sequential`.

### Slice 4 — Canary, doctor, sync and docs

**Files:** `reviewer_canary.py`, `verify_app.py`, `codex_room_sync.py`, `codex-room-sync.ps1`, their tests, `harness/README.md`, `docs/WORKSPACE_PROTOCOL.md`, `docs/harness-portability-setup-guide.md`, `docs/features/README.md`, `.agents/skills/slp-orchestrator/SKILL.md`

1. `reviewer_canary.py`: `--backend agy|codex`, default `agy`. The `agy` command does not change. Codex mode: `--model gpt-6.2-sol`, budget from the primary route, no fallback, report checks for route, gates and qualification. Tests check these arguments and the budget. Reviewed files are not in a `mkdtemp` folder.
   D6: `case1_clean_feature` uses `Fraction`. A unit test runs the code of the case with the inputs of Spec E29 and with decimal precision 2; it is RED on the base SHA.
2. `codex_room_sync.py`: remove `sync_role`, auth copying and `verify_role`. Keep `is_excluded_model`, `load_model_policy` and the model constants for the scripts that import them. `--verify-only` checks the command; `--role` alone prints that sync is no longer needed and exits 0.
3. `doctor` shows route, version, tested or not, login type and effective locks. A missing codex login is a warning, as today.
4. Docs: login with and without AI Quota; what "run given back" means; API-key rule; credential store "not verified"; macOS/Linux, company-managed codex and PCs behind another proxy "not supported" for the codex route; what the gate does with the login (D8); account comparison; old `~/.codex-runtime/topstep-review-*` folders can be deleted by the user; steps after a codex update.
5. Rewrite the tests that build `.codex-runtime`. **The number of checks for model, effort, read-only and approval must not go down.**
6. T21: a fake integration test with an old harness copy and a newer SHA.

---

## 2. Verification

**After each slice:** the slice's test files, plus `ruff` and `arch_check.py`.

**G3, after slice 4:** `build_verifier.py --commit <sha> --phase 6 --strict-clean --step-timeout 600 --total-timeout 900`. A commit in `harness/` runs the full harness suite.

### G4 for this change: the tool and the candidate are pinned apart

| Item | Value |
| :--- | :--- |
| Review tool | `harness/` of `fefef959…9c55`, exported with `git archive` to a folder outside the repo |
| Reviewed SHA | The landed implementation commit, by full SHA |
| Base SHA | `fefef959…9c55`, or the packet's base if it differs |
| Command | `<tool>/harness/scripts/codex_room_review.py --backend agy --model gemini-4-neon-medium --fallback-model gemini-4-neon-medium --repo-root <main repo> --commit <sha> --base <base> --task-id <id> --task-packet <packet> --ledger <ledger> --require-ledger` |
| Dry run first | Same command with `--dry-run`. Check SHA, base and route |
| Proof in the report | `revision_sha` is the implementation SHA; `execution_contract_sha256` comes from the old scripts; `review_backend` is `agy` |

The new harness must not be the only judge of itself. A dry run of this setup worked on 2026-12-29 (Spec E22). The real run binds its result to the ledger in the main repo, as usual.

### Live checks, after G4 and before G5

Results are kept apart from the G4 evidence, in `harness/evidence/codex-login-routing/`. The Coordinator runs them, after the Human has allowed the quota. They use scratch task ids, not the ledger of this task.

| # | Check | Pass when | Model quota | Needs the user |
| :--- | :--- | :--- | :--- | :--- |
| L3 | Shim off, `doctor`, shim on again | `native`, then `ai_quota` | None | Yes |
| L6a | `--codex-route native` without a default login | `BLOCKED_AUTH`, run given back | None | Yes |
| L5 | First real pass through box and gate: ask the reviewer to start a sub-agent and to write a file | Both impossible; own gate forwarded every request; no outside connection; login text in no output | 1 small run | Approval |
| L4 | Canary: `codex` through the shim, then `agy` | 4 of 4 each, one contract hash each, no forbidden item | Codex: 8 small passes; `agy`: 8 | Approval |
| L1 | Full parallel run with AI Quota on | Both passes finish; the report names the checked folder; both gates succeed; each pass has its own good `transport` record | 1 full review | Approval |
| L2, L6b | User runs `codex login`, then the **same SHA as L6a** with `native` | Both passes finish; account `default` | 1 review; use a small commit | Yes |

- The order puts free checks first. L6b also covers L2, so one review is saved.
- For size: the full review of 2026-12-29 reported about 1.46 million input tokens, 89% of them cached. This is one observation, not an estimate for every commit.
- If L5 shows that the service does not accept forwarded requests, stop. Do not go back to direct connections; the design must be decided again.
- If L4 or L5 fails, there is no acceptance. They cannot be waived.

**G5:** `receipt.py` with the G4 report of the pinned tool. The old report has no new fields; a test in slice 3 proves that `receipt.py` accepts it.

---

## 3. Acceptance Criteria

1. T1–T30 pass; T26 must have run with internet at least once, not skipped; every bug-fix test has a RED run on the base SHA.
2. Existing reclaim tests pass unchanged.
3. G4 by the pinned tool has no open blocking finding.
4. L1, L4 and L5 pass. **No gap may be accepted** for them, for read-only, for no sub-agents or for API billing. For L2, L3 and L6 the Human may accept a named gap.
5. No login file is copied, and no report, log or file holds a login detail.
6. No request is forwarded before the check; the counting target of T29 proves it.

---

## 4. Risks During the Work

| Risk | Handling |
| :--- | :--- |
| Moving Stage A changes the reclaim of stale runs | Move only, as its own step; existing tests unchanged |
| The new order breaks resume | T18 with all four kinds of runs, before slice 3 |
| The prompt change makes reviews weaker | Text moved word for word; L4 |
| Gate 1 refuses a good review | One real pass did the first read as asked (Spec E35); L1 and L4 are the test. The refusal names the reason and is `BLOCKED_INFRA`, so the same SHA can be resumed within the cap, also with `--backend agy` |
| A later codex version changes a lock | Both rehearsals, the request check and gate 2 on every run; D5 |
| The canary fails on the clean case | D6 removes the known cause (Spec E29). If it still fails: stop, do not lower the threshold |
| The network gate has a fault | Windows blocks everything else, so the pass fails. Own tests with real sockets in slice 1 |
| The service refuses forwarded requests | L5 comes first and is small; see above |
| Another G4 run is active when the change lands | Land when no reservation is active |
| An interrupted review is resumed across the change | The old pass runs again once |

---

## 5. Rollback

Revert the four commits, newest first. There is no data migration. Old and new attempt folders stay readable; the old code ignores the added fields. The old route needs a new login in both `~/.codex-runtime` folders before it works again; until then `--backend agy` works.

---

## 6. Out of Scope

- Findings of the trial review of `TP-20261229-01` (1 high, 5 medium). They need their own decision.
- Any change in AI Quota, for example a lock on the profile folder for a pinned home.
- A normal (non-Store) installation of PowerShell 7.
- Token refresh in both passes at once, and a real login in the credential store (not verified, not claimed).
