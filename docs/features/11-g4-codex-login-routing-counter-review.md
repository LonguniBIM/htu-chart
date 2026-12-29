# G4 Codex Login Routing — Counter-Review of the Independent Review

- **Status:** Candidate documentation. No production code was changed.
- **Task:** `TP-20261229-02`
- **Review answered:** `TP-20261229-02-lightchart-g4-codex-login-routing-independent-review.md` (DR-001 to DR-006)
- **Reviewed pair:** Spec v2 (SHA-256 `2f999d30…4d8e19`) and Plan v1 (`3dcdc759…0f24`). Both hashes match the review.
- **Repository:** `main`, `fefef959b4e6a660cf197101332d813865479c55`. This is the review's baseline; no tracked file has changed since.
- **Result:** Spec v3 and Plan v2 (paths in section G)

---

## A. Executive Assessment

**The review is good.** All six findings point at a real problem, and its code references are correct. Two of its remedies are replaced by simpler ones that were measured on this PC.

**Weaknesses confirmed in our design**
1. The read-evidence rule was wrong in both directions. It accepts `dir` as a source read, and it would have refused 288 of 659 past passes that did read the source, through another tool.
2. The login that is checked was not tied to the login that is used.
3. The launch module was missing from the contract hash and from the reuse check.
4. Plan v1 used the reviewer canary to qualify codex. **The canary can only run `agy`.** The review did not notice this either.
5. Spec v2 would report an API-key login as "not logged in".

**Decisions that stay:** D1–D3; no login copies; the shim or native codex owns the login; one command builder; giving back the run when no login exists; review of this change by the old harness with `agy`.

**Most valuable changes**
- The preflight pins the login home it checked, for both passes.
- The preflight reads the **effective** lock values from the real codex program. This costs no model quota.
- A source read is proven by content, not by command names.

**Remaining risk:** a real ChatGPT login in the Windows credential store, and a token refresh in both passes at the same moment, are not tested.

**Readiness:** `READY_FOR_FINAL_REVIEW` (section H).

### Decision classes

| Class | Items |
| :--- | :--- |
| Mandatory requirement | G4 follows the AI Quota auto target; G4 works without AI Quota after `codex login`; no code before approval |
| Security and operations | Read-only reviewer; no sub-agents; caps before any CLI start; `agy` never for a login error; protected files unchanged |
| Approved decisions | D1, D2, D3; D4 and D5 after this counter-review |
| Engineering choices (open to change) | Read rule, preflight order, probe use, prompt placement, slices |
| Assumptions now tested | A pinned home works through the shim; locks are visible in `config/read`; an inherited API key changes billing |

---

## B. Recommendation Disposition Matrix

| Finding ID | Original Decision | Reviewer Recommendation | Disposition | Technical Rationale | Evidence | Expected Benefit | Risk / Cost | Next Action |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| DR-001 | Any command with exit 0 proves a read | Require an observed content read; list supported event shapes | **ADAPT** | Problem is real. A list of commands is fragile; matching output against the candidate's own lines is simpler and does not depend on the command | C1: 659 of 659 past passes and both new-command runs qualify | Closes goal 5 | One small function | Spec 3.5, Plan slice 3 |
| DR-002 | Probe once; two launches may differ | Typed outcomes; tie the probe to each launch; handle inherited auth | **ADAPT** | Pinning `CODEX_HOME` to the checked home removes the drift, so no second probe is needed | C2, C3, C4, C5 | One account per run; no hidden API billing | The shim's own folder lock is not held (section C, D-2) | Spec 3.1–3.3, 3.7; slices 1–2 |
| DR-003 | Probe before the frozen tree; reuse Stage A | Freeze and decide reuse first; write artifacts after the login decision | **ACCEPT** | The conflict is in the code: reuse needs the tree hash, and Stage A treats `pass*.json` and the dispatch marker as "started" | `codex_room_review.py:6719`, `:6855-6879`, `:7617-7625`; `task_runner.py:3860-3866`; C8 | A refund that works for fresh and resumed runs | Reordering in a long function | Spec 3.8; slice 2 |
| DR-004 | Check our argument list | Version gate or capability gate; negative checks; canary on the real binary | **ADAPT** | A version list would block users whenever codex updates. Effective values can be read from the real program, and forbidden tools can be seen in the log | C5, C6, C7 | Fail closed on behaviour, on any version | One more RPC call; canary needs a codex mode | Spec 3.3, 3.6; slices 1, 3, 4; decision D5 |
| DR-005 | Contract hash unchanged | Put the launch module and safety profile into the contract and reuse check | **ACCEPT** | Confirmed: 11 contract inputs and 7 provenance keys, none covers a new module or the prompts used for a pass | `codex_room_review.py:122-130`, `:755-783` | No reuse across the migration | One pass may be repeated once | Spec 3.5, 3.7; slice 3 |
| DR-006 | "Current harness on main" | Pin the reviewer tool apart from the reviewed SHA | **ACCEPT** | The protocol lands the commit on `main` before G4, so the phrase would select the new harness | `WORKSPACE_PROTOCOL.md` section 4; C9 | An independent judge | A folder outside the repo | Plan section 2 |
| DT-1 | Passes run in parallel | Stay sequential during qualification | **REJECT** | Production runs in parallel; a sequential test would not qualify it. Parallel runs showed no login or SQLite error | Spec E1, E3 | — | Refresh race stays untested (section D, V2) | None; `--sequential` stays available |
| DT-2 | Pass the user's login-store setting | Prove a real ChatGPT keyring login, or defer the claim | **DEFER** | The setting is cheap and correct, but only a made-up key was tested | Spec E12 | — | A user with such a login gets a clear stop, not a wrong review | Listed as "not verified"; trigger: first such user |
| DT-3 | macOS and Linux run `native` | Defer combinations that are not qualified | **DEFER** | Nothing was run there. Unit tests cover the logic only | — | — | None for the current PC | Docs say "not verified"; trigger: first such machine |

---

## C. Alternative Solution Comparison

### New measurements (2026-12-29, this PC)

| # | Test | Result |
| :--- | :--- | :--- |
| C1 | Read rule over all past codex passes that have a verdict and a patch: 659 | Lines of the candidate found in shell output: 333. In shell **or** MCP output: **659**, each with at least 5 lines. New-command runs: 840 and 375 lines of 866. |
| C2 | `CODEX_HOME` set to the probed profile, started through the shim | Same account and quota in the probe; a small `codex exec` finished with exit 0. |
| C3 | Made-up `CODEX_API_KEY` in the environment, valid ChatGPT login in the home | Probe: account `chatgpt`. **`codex exec` used the key**: 401 from `api.openai.com`. A real key would be billed without a warning. `OPENAI_API_KEY` had no effect. |
| C4 | API-key login in the home, 0.179.0 and 0.170.0 | `account/read` gives `apiKey`. The quota call fails with `chatgpt authentication required…`, which Spec v2 would read as "no login". |
| C5 | `config/read` with the lock options, 0.179.0 and 0.170.0 | Returns the effective sandbox, approval, web search, `agents.enabled`, Windows sandbox and all six features. All were locked. |
| C6 | Unknown feature name | Exit 1 before any work. |
| C7 | Child processes of the probe, with 5 MCP servers in the config | Only `codex.exe`. No MCP server was started. |
| C8 | Existing tests: Stage A with a fault between ledger and tracker writes, dead owner, repeated preflight | 3 passed. The refund happens once. |
| C9 | `harness/` of `fefef95` exported to another folder, `--dry-run --backend agy` against this repo | Exit 0, qualified route `gemini-4-neon-medium`, nothing written in the repo. |

**Limits.** C1 uses lines of 20 or more ASCII characters. It shows that good passes are accepted; no past pass without any read was found, so refusals must be proven by tests. C3 is one run. C7 is one sample. C9 is a dry run, not a real G4.

### D-1. How to prove a source read (DR-001)

| | Original: any exit 0 | Reviewer: list of read commands | **Chosen: content match** |
| :--- | :--- | :--- | :--- |
| `dir`, `cd`, `python --version` | Accepted (wrong) | Refused | Refused |
| Read by an unlisted command | Accepted | Refused (wrong) | Accepted |
| New codex log form | Works | List must be extended | Works while the output is in the log |
| Effort | Smallest | Largest | Small |

**For the reviewer's form:** it is explicit and easy to audit. **Against:** past passes use `cmd`, `pwsh`, `git`, `python` and pipes. **Reconsider** if a real review is refused with `no_source_read`.

### D-2. How to tie the check to the launch (DR-002)

| | Original: probe once | Reviewer option: probe per pass | **Chosen: pin the checked home** |
| :--- | :--- | :--- | :--- |
| Same account in both passes and retries | No | No: the target can still change after the probe | **Yes** |
| Login-store value valid for the launch | Not certain | Nearly | **Yes** |
| Extra time | None | About 1–2 s per launch | None |
| Shim's folder lock during the pass | Held | Held | **Not held** |

The last row is the cost. The shim holds a handle on the profile folder so that AI Quota cannot delete an account in use. With a pinned home the shim passes through and does not hold it. While codex runs, its open database files protect the folder: AI Quota's test `t60_other_programs_with_something_open_inside` shows that an open file stops the deletion, and codex database files in the profile were seen open during a pinned run. A gap of a few seconds remains between check and launch. A deletion in that gap gives a login error, never a review on another account.

### D-3. How to stop an unsuitable codex (DR-004)

| | Original: check arguments | Reviewer: qualified versions | **Chosen: effective values + log check** |
| :--- | :--- | :--- | :--- |
| Option renamed or ignored in a new version | Missed | Blocked until qualified | Blocked if the effective value is wrong |
| Works after a normal codex update | Yes | No | Yes, recorded as `tested_version=false` |
| Forbidden tool used anyway | Missed | Missed | Pass is refused |

The Human chose this in D5; a strict version list was the alternative.

### D-4. Order of steps (DR-003)

Chosen as the reviewer proposed: reserve → freeze → decide reuse in memory → login check → write reused files → dispatch marker → passes. **For the old order:** no tree is built for a run that cannot start. **Against:** the reuse decision needs the tree hash. The unused tree is removed by the existing cleanup after `VERIFIED`.

### Dimensions

- **Business logic:** covered by D-1, D-2 and D-4.
- **Algorithms:** set lookup over log lines; the slowest full scan of all past logs took about 21 s, so one pass is negligible.
- **Architecture:** one new module; no new service or dependency.
- **Platform:** same stack.
- **Performance:** no speed gain is claimed. The preflight adds two RPC calls to the existing probe; their cost was not measured alone.
- **Reliability, security, maintainability:** main gain. Scalability and infrastructure cost: not applicable, this is a local tool.

---

## D. Validation and Benchmark Plan

**Before implementation:** none is open. C1–C9 answered the questions that could change the design.

**Before acceptance (mandatory)**

| # | V1 — Codex canary |
| :--- | :--- |
| Hypothesis | gpt-6.2-sol with the new command finds the canary defects and uses no forbidden tool |
| Baseline / candidate | None exists for codex / new launch path |
| Workload | The 4 existing canary cases, 2 passes each, on this PC through the shim |
| Metrics | Cases passed, contract hash, forbidden items in the log |
| Threshold | 4 of 4, one contract hash, zero forbidden items |
| Time budget | 30 minutes |
| Decision rule | Any failure: no acceptance, back to design |
| Dependency | Canary `--backend codex` (slice 4); user's approval for the quota |

**Optional**

| # | Question | Smallest test | Rule |
| :--- | :--- | :--- | :--- |
| V2 | Does a token refresh in two passes at once lose the login? | One parallel run right after the access token has expired, then one probe | Probe fails: make `--sequential` the default for a shared home |
| V3 | Real ChatGPT login in the Windows credential store | User logs in with `keyring`, one `doctor`, one small run | Works: remove the "not verified" note |

---

## E. Proposed Spec Revision

`docs/features/11-g4-codex-login-routing-spec-candidate-v3.md` (complete document).

| Spec v3 section | Change | Finding |
| :--- | :--- | :--- |
| 3.1 | Forced route never changes; exit 127 handled only at the preflight | DR-002 |
| 3.2 | Typed results, `account/read`, effective locks, new order | DR-002, 003, 004 |
| 3.3 | Pinned home; `CODEX_API_KEY` and `CODEX_ACCESS_TOKEN` removed for the child | DR-002, NF-1 |
| 3.5 | Content match; forbidden-tool check | DR-001, 004, NF-2 |
| 3.6 | Canary gets a codex mode | DR-004, NF-3 |
| 3.7 | Contract and reuse identity; new audit fields | DR-005 |
| 3.8 | Order and refund for fresh, resumed and tracker-only runs | DR-003 |
| 4, 5, 7 | New rows T14–T21, E14–E22, live checks | all |
| 8 | D4 and D5 decided | DR-002, 004 |

## F. Proposed Plan Revision

`docs/features/11-g4-codex-login-routing-plan-candidate-v2.md` (complete document). Four slices stay. New: runtime gates in slice 3, canary mode in slice 4, pinned review tool, quota list for live checks.

---

## G. Decision Log and Change Summary

| Group | Items |
| :--- | :--- |
| Accepted | DR-003, DR-005, DR-006 |
| Adapted | DR-001, DR-002, DR-004 |
| Rejected | DT-1 |
| Deferred | DT-2, DT-3 |
| Pending validation | V1 (mandatory before acceptance); V2, V3 (optional) |
| Approved decisions to reopen | None. D1–D3 stay as approved |

**New findings, in neither the design nor the review**

| # | Finding | Handling |
| :--- | :--- | :--- |
| NF-1 | An inherited `CODEX_API_KEY` silently moves G4 to API billing (C3). The review suspected a gap; the test confirms it. It also exists today. | Spec 3.3, T15 |
| NF-2 | Past reviewers often read through `node_repl.js`, an MCP tool: 429 of 659 passes, 7,424 calls. In 151 passes a call named a repo path without `frozen`, so the live working tree may have been read. This is a text search, not proof for each pass. | The new command has no MCP; the log check refuses it |
| NF-3 | `reviewer_canary.py` always runs `--backend agy` (`:547-549`). Codex was never covered by it. | Slice 4, V1 |
| NF-4 | Spec v2 said that RC-7 passes may have read nothing. Past passes with a broken shell did read, by MCP. The new command removes that second way, so a working shell becomes essential. | Spec 3.4, 3.5, L1 |
| NF-5 | Refusing a pass with `BLOCKED` would halt the task, the same trap as RC-9. | `no_source_read` is `BLOCKED_INFRA`, which can be resumed within the cap (Spec 3.5) |

**Synthesis**
- Pinning (DR-002) makes the login-store value and the audit label certain, and removes the need for per-pass probes.
- The contract key (DR-005) also settles old evidence (DR-001): a pass without the key is run again, so no rule for old log forms is needed.
- Dependency: the order of DR-003 must exist before the refund can work. Both are in slice 2.
- Shifted risk: without MCP the review depends on the shell. The read gate turns a broken shell into a clear stop.
- Several gates now run before a pass. All of them end before dispatch and give the run back, so a false stop costs no review round.

**Documents for the reviewer**
1. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-counter-review.md`
2. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-spec-candidate-v3.md`
3. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-plan-candidate-v2.md`
4. For comparison: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-spec-candidate-v2.md`
5. For comparison: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-plan-candidate-v1.md`
6. The review: `E:\Download\Data Analysis\TP-20261229-02-lightchart-g4-codex-login-routing-independent-review.md`

**Closure gates**

| Finding | Where the gate is met |
| :--- | :--- |
| DR-001 | T9, T14, T19 |
| DR-002 | T5a, T5b, T7, T13, T15, T16, T17 |
| DR-003 | T3, T18, T20 |
| DR-004 | T10, T11, T14, T17; V1; L5 |
| DR-005 | T19 |
| DR-006 | C9 (dry run); T21; Plan section 2 |

These are planned tests. Only C1–C9 have been run.

---

## H. Final Readiness Assessment

**Status: `READY_FOR_FINAL_REVIEW`**

The Human decided on 2026-12-29:
- **D4 — API-key login:** stop with a clear message, unless the run is started with `--allow-api-key-login`.
- **D5 — Untested codex version:** allow it when the effective locks are correct, with a warning and `tested_version=false`.

Remaining before implementation:
1. Final independent review of Spec v3 and Plan v2.
2. The Human approves the pair, including RC-9, RC-10 and the pinned home.

The codex canary (V1) is a gate before acceptance, not before coding. Implementation has not started.
