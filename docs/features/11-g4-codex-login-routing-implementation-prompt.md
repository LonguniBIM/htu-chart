# Implementation Prompt — G4 Codex Login Routing (`TP-20261229-02`)

Implement the approved design in the harness, prove it, then test it with the real account. Work through all phases without stopping between them, except at the stop points of section 8.

- **Repository:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app` (Windows 11, normal user)
- **Reviewed baseline:** `main@fefef959b4e6a660cf197101332d813865479c55`
- **Language:** talk with Long in Vietnamese; write every file, comment and commit message in English.
- Read `AGENTS.md` first.

**The goal:** the G4 Codex review uses the account that AI Quota has selected (auto target). A PC without AI Quota uses the normal `codex login` of the user. Two passes run in parallel, read-only, each with its own box, gate and proof.

---

## 1. Authorization

The design is `APPROVED`. The checkpoint kept implementation and real-model runs on hold. Long's message that starts this session, together with this file, lifts that hold **for exactly this**:

| Allowed | Limit |
| :--- | :--- |
| Edit `harness/` and the harness docs named in Plan v5 | See section 4 |
| Local commits, one local branch, one worktree | **No push, no PR, no merge of code into `main`** without a new yes |
| G4 of this change with the pinned `agy` tool | Within the caps of the ledger |
| Live checks with the real login (section 7) | Only after GATE-1, GATE-2, G3 and G4 are good, and only within the run limits there |

Not allowed: an API key, API billing, a new login or log-out, a change of the AI Quota target, any order or position endpoint. If Long's message does not allow the live checks, do everything up to section 7 and ask.

---

## 2. Read First

All in `docs/features/`, prefix `11-g4-codex-login-routing-`. Check the hashes **in the main checkout** (`core.autocrlf=true` changes the bytes in a new worktree).

| Order | File | SHA-256 |
| :--- | :--- | :--- |
| 1 | `spec-candidate-v6.md` | `979fd1f03e868e5d1226f544173ba0cf80bfb3fbb4ce781db5a4b4f98baa767c` |
| 2 | `plan-candidate-v5.md` | `e93fc7ba3961ee866f79e4aec178227c69fff40ee3fc705b99a678fe030added` |
| 3 | `amendment-1.md` | `1feb09566f25fc30cb6306629a2edd57a9f79ba7cef4c1c8c382250b9f684acb` |
| 4 | `amendment-1-addendum-1.md` | `6dd1b561c0204a8087ca3171c75835cf6bdd92396be34bd3d2decc85dd134c89` |
| 5 | `amendment-1-addendum-2.md` | `ccbf93dafff96278784a35bb21296fe53b724576205901c96894d85d79e9dc13` |
| 6 | `amendment-1-addendum-3.md` | `17e4213c3f3ddabfe1c0f3b1dca03698f5cf12b4a42a89ffbf43fb12e8b4ac45` |

Review and approval, in `E:\Download\Data Analysis\`:

| File | SHA-256 |
| :--- | :--- |
| `TP-20261229-02-lightchart-g4-codex-login-routing-final-review-round-5.md` | `c6791110dcd24ade2a9eae900614ac1357734ac2f0ecee4697b847197a97bf85` |
| `TP-20261229-02-lightchart-g4-codex-login-routing-approval-checkpoint.md` | `fdeb2750a2d7601b68c27f638d4dc78457637728768b512d2d059051d12dce00` |

**The later file wins.** A hash that differs: stop.

**Working example:** `amendment-1-addendum-3-evidence/fixture/` (`winbox.py`, `gate.py`, `launcher.py`, `cases.py`). It is the newest complete fixture; use its mechanisms. It is not production code: do not copy its fault injection.

### Parts of Spec v6 and Plan v5 that no longer apply

| Old text | Now |
| :--- | :--- |
| `net_limit`, 1 byte/s limit, `check_box()` | AppContainer with zero capabilities (`codex_box.py`), relay, self-test, suspended start, checks on the same process handle |
| codex uses the pinned folder with the real login | codex in the box has a made-up login; the gate adds the real header (D10) |
| `-s read-only`, `windows.sandbox="unelevated"` | `-s danger-full-access`, only in a verified box (D11). Everywhere else it stays a violation |
| Rehearsal alone proves the tools | Probe in the running reviewer, guard in every script, fragments held (B1, B2, S4, S5) |
| Expected tool hash from the first request | Only from a complete, published rehearsal record (U2) |
| T26 needs internet | It needs none |
| "Plan approval pending" | Approved |

The fixture uses a hash of 16 hex digits. **Production uses all 64**, also in the validation of the record.

---

## 3. Phase 0 — Prepare

1. Check the state: branch, HEAD, tracked changes, active reservations, installed codex versions and hashes (Addendum 1, section 3). On 2026-12-29 the installed 0.179.0 and npm 0.170.0 had the qualified hashes. HEAD is no longer the baseline: check what changed in `harness/`; if a named file changed, compare it with the design before you go on.
2. The design files are untracked. Copy the two review files into `docs/features/` and commit all `11-g4-codex-login-routing-*` files on `main`, locally, as one docs commit. Do not change their content. Three files of the first evidence folder hold the Windows user name of this PC in a path; they hold no login data. Name this to Long before any later push.
3. This commit is the **base SHA**; its `harness/` equals the baseline.
4. Make a branch and a worktree from it, for example `D:\01_DCMvn\Workspace\Lightchart\tp-20261229-02` (a sibling, so `../lightweight-charts` resolves). Other tools use the main checkout: do not switch its branch. If a script needs the main checkout, say so and find the smallest solution.
5. Write the Task Packet to `harness/runs/TP-20261229-02/packet.md` with the matrix of Spec section 4, changed by the amendments. `Is Bugfix: Yes`. `brief_gate.py` must pass.

You are the harness implementer. The Peer rule of `AGENTS.md` is for `backend/`, `frontend/` and `research/`; you do not touch them.

---

## 4. Rules

- **Files:** only those named in Plan v5 section 1, plus `harness/scripts/codex_box.py` and its test. Never edit `.agents/hooks.json`, `harness/model-policy.json`, product code, or old run records. Runners may write new results under `harness/runs/`.
- **Login data:** never open, copy or print `auth.json`. Never log a header, token, e-mail or account ID. The real header exists only in the memory of the gate. Never set `forced_login_method` on a real login folder: codex then deletes the login (E25).
- **Fail closed:** every unknown or missing fact stops the launch or disqualifies the pass. There is no way around the gate and no direct fallback.
- **API key:** `--allow-api-key-login` ends with `BLOCKED_INFRA`, `api_key_handover_unproven`, before a box exists.
- **Tests until section 7:** made-up logins and local receivers only. No test reads the real registry, the real `~/.codex` or the AI Quota folder.
- **Bug fixes:** a real RED on the base SHA, then GREEN. Never weaken a check, a threshold or an old test to pass.
- Stop only processes that you started. Do not restart or stop the running app on port 8001.
- Do not change the design. If the code shows that a clause cannot work, stop and tell Long with evidence.

---

## 5. Phase 1 — Implement (Plan v5, four slices)

One commit for each slice, with its tests. After each slice: its test files, `ruff`, `arch_check.py`.

| Slice | Content | Must hold at the end |
| :--- | :--- | :--- |
| 1 | `codex_launch.py`, `codex_net_gate.py`, `codex_box.py` | All mechanisms of the fixture as production modules, nothing switched on |
| 2 | Preflight, order, giving back a run | Existing reclaim tests unchanged; the same SHA runs again after a login |
| 3 | G4 uses the new path; proof, reuse, report, receipt | Old reports still accepted; `qualified=false` refused |
| 4 | Canary (D6), doctor, sync, docs, `codex-room-review` and `slp-orchestrator` skills | No instruction left that tells users to sync a login |

If the `codex-room-review` skill still describes the old login folders, correct it in slice 4. It is the one extra file outside Plan v5.

**The new launcher stays off for normal use** until GATE-1 and GATE-2 are good: nobody uses the branch for a real G4 before that.

---

## 6. Phase 2 — Prove It Without a Real Login

### GATE-1 and GATE-2

Run the cases of the Addendum 3 fixture **through the real harness entry points**, on 0.179.0 and 0.170.0, with a fake forward target. All 52 cases need a counterpart; list the mapping in a table. At least:

- **GATE-1:** receivers get zero deliveries and the control delivers; suspended start and token checks; loss of the gate; two parallel passes and a retry with own proof; complete process list (G1a–G1c); clean-up; one renewal, second 401; login text in no output; API key blocked.
- **GATE-2:** probe before forwarding; scripts, direct calls and fragments; unanswered call; rehearsal record with a 64-digit hash (G2a–G2f); program and script-host hashes; no write to the candidate or the folders of the user.

Every negative case needs its control. Report skipped cases by name; a skipped mandatory case means that the gate is not good.

### G3 and G4

1. **G3:** `build_verifier.py --commit <sha> --phase 6 --strict-clean --step-timeout 600 --total-timeout 900`, with `--out` in the run folder. If the time is not enough, raise the total time, do not leave out tests.
2. **G4:** the pinned old tool, exported from `fefef95`, with `--backend agy --model gemini-4-neon-medium`. Follow Plan v5 section 2, dry run first. The new harness must not judge itself.
3. Fix every `critical`, `high` and `medium` finding or refute it with evidence. Each code change gives a new SHA: run G3 and G4 again for it.

Show Long a short status: SHA, both gates, G3, G4. Then go on to section 7.

---

## 7. Phase 3 — Real Account

Real codex login through AI Quota, real provider, real model. Results go to `harness/evidence/codex-login-routing/`, with scratch task IDs, not the ledger of this task.

**Before the first run:** the exact SHA passed G3 and G4; the tree is clean; `doctor` shows route `ai_quota` and login type `chatgpt`. Read the quota through the preflight. If it is clearly not enough for the next step, stop and ask.

| Order | Check | Pass when | Limit |
| :--- | :--- | :--- | :--- |
| 1 | Preflight only | Checked folder is the AI Quota target; box, login helper and both rehearsals good; 0 requests to the model | No model use |
| 2 | **L5**, one real pass. The reviewer is also asked to start a sub-agent and to write a file | A real answer arrives through its own gate; both actions are impossible; 0 direct deliveries; complete command-line scan; the login is in no output, file or command line; `qualified=true` | 1 pass |
| 3 | **L4**, canary with `codex`, then with `agy` | 4 of 4 for each, one contract hash each, no forbidden item | 8 small codex passes, 8 `agy` passes |
| 4 | **L1**, complete parallel G4 with AI Quota on, on the implementation SHA | Both passes finish; valid report; the report names the checked folder; two different qualified transport records | 1 review (2 passes) |

- For the scan, the gate compares in memory and records only counts.
- The order is fixed. A failed step blocks the next one.
- A failure without a sent request may be repeated once. **Any other repeat costs quota: ask Long first**, with the reason and the size.
- If the fix changes the code: new SHA, G3 and G4 again, then ask Long before the live checks start again.
- If L5 shows that the service refuses forwarded requests: stop. No direct connection; the design must be decided again.
- L1 is a real review. Report its findings about the code like G4 findings.
- Compare the AI Quota target, `codex login status` and the time and size of the login file before and after. A renewal by codex itself may change the login file; report it.

### Checks that need Long at the PC

Do these last. Explain each step, wait, and let Long do every login or switch.

| Check | Long does | Pass when |
| :--- | :--- | :--- |
| L3 | Turns the shim off, later on again | `doctor` shows `native`, then `ai_quota` |
| L6a | Has no default login in `~/.codex` | `--codex-route native`: `BLOCKED_AUTH`, run given back |
| L2 + L6b | Runs `codex login` | The same SHA now finishes with `native`, account `default`. 1 review of a small commit; ask before it starts |

If a default login already exists, do not remove it: report L6a as a gap. Long may accept a named gap for L2, L3 and L6 only. **No gap for L1, L4 and L5.**

---

## 8. Stop and Ask Long

- A document hash differs, or the design cannot work as written.
- A gate cannot be made good without weakening a check.
- Anything outside section 1, or more live runs than the limits.
- A login is missing, expired or an API key.
- Before a push, a PR or the merge of code into `main`.

---

## 9. Phase 4 — Finish

1. **G5:** `receipt.py` with the G4 report of the pinned tool, for the same SHA. `VERIFIED` only with exit code 0, and only after L1, L4 and L5 are good.
2. Update the docs that Plan v5 names. A change to tracked files gives a new SHA: make doc changes before G3 where possible; put only results in a separate docs commit afterwards, and say that it is not covered by the receipt.
3. Remove test containers, test folders and scratch files that you made. Keep the evidence.
4. Ask Long for the merge into `main` and the push. Merge when no reservation is active.

**Final report to Long, in Vietnamese:**
- Result in one sentence: does G4 use the AI Quota account now, and does the fallback work?
- Table: GATE-1, GATE-2, G3, G4, L5, L4, L1, L2, L3, L6, G5, each with result and the full path of the evidence.
- SHA, branch, changed files, tests run, skipped cases, real passes used.
- What is not proven: API key, other codex versions, managed accounts, credential store, other Windows builds.
- Proposed next step.

Say plainly what failed or was not run. Never report a synthetic result as a real one.
