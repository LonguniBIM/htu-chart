# Feature / Fix Spec 11: G4 Codex Login Routing — AI Quota Auto Target with Native Fallback

- **Status:** Candidate v2 — the Human approved D1–D3 of v1 on 2026-12-29. New in v2: section 3.8, the login-store setting (R1), the blocked-run rule. No code has been changed.
- **Supersedes:** `11-g4-codex-login-routing-spec-candidate-v1.md` (kept unchanged)
- **Plan:** `11-g4-codex-login-routing-plan-candidate-v1.md`
- **Date:** 2026-12-29
- **Incident:** `TP-20261229-01`, attempt `20261229T024843.640790Z-17888-fefef959b4e6`: both passes ended `BLOCKED_AUTH` (`refresh token was revoked`)
- **Affected modules:** `harness/scripts/codex_room_review.py`, `codex_room_sync.py`, `task_runner.py`, `verify_app.py`, `harness/codex-room/`, `harness/tests/test_codex_room.py`, `test_task_runner.py`, `test_verify_app.py`, harness docs
- **Not affected:** `backend/`, `frontend/`, `research/`, the `agy` route, findings consolidation, `receipt.py` rules, AI Quota itself

---

## 1. Problem and Verified Root Causes

| # | Root cause | Evidence |
| :--- | :--- | :--- |
| RC-1 | The harness sets `CODEX_HOME` itself, so the AI Quota shim passes through by design. | `codex_room_review.py:887`, `:3986`; AI Quota ADR 0004 |
| RC-2 | The harness does not call the shim: it looks for `codex.cmd` (npm) first. | `codex_room_review.py:278`; the log shows `client_version=0.170.0`, the shim runs 0.179.0 |
| RC-3 | Each pass has its own **copy** of `auth.json`. Copies of one login compete for a single-use refresh token. This risk is already recorded in `docs/harness-portability-setup-guide.md:1308`. Which event revoked this token is not known. | Copies dated 2026-12-24; server answer `token_revoked` |
| RC-4 | Sync cannot repair the copies: `~/.codex/auth.json` no longer exists, and `sync_role` then keeps the old copy without an error. | `codex_room_sync.py:947-977` |

The tests for this Spec also found five defects that exist today, whichever login is used:

| # | Defect | Evidence |
| :--- | :--- | :--- |
| RC-5 | **The multi-agent lock does not work.** With `multi_agent`, `multi_agent_v2` and `agent_message_board` all off, the reviewer still has `spawn_agent`; it called it and reported the sub-agent's reply. | E7 (0.170.0 and 0.179.0) |
| RC-6 | The reviewer can see account apps (automations, Revizto and others), web search and image generation. | E7 |
| RC-7 | The Store version of `pwsh` does not start in the `unelevated` Windows sandbox on this PC, with either codex version. A review can then end with **exit 0 and schema-valid JSON without having read a file**. | E4, E5 |
| RC-8 | `CODEX_AUTH_RE` does not match `Not logged in`, so a missing login is reported as a general failure instead of `BLOCKED_AUTH`. | E9 |
| RC-9 | **A login failure stops the task for good.** `BLOCKED_AUTH` is a halted ledger state, and only `BLOCKED_INFRA` runs may resume. After the user logs in, G4 still refuses the same SHA. | `codex_room_review.py:4617-4627`, `:4897-4911`, `:5043-5095`; `task_runner.py:2667-2674` (read, not run) |

---

## 2. Goals and Non-Goals

**Goals**
1. With AI Quota installed and its shim enabled, G4 uses the AI Quota auto target.
2. **Without AI Quota, G4 works with the user's own `codex login`.** AI Quota is never a requirement.
3. No login file is ever copied.
4. The read-only and no-sub-agent rules hold, and are checked on the command that really runs.
5. A review that read nothing cannot pass.
6. After a missing login is fixed, the same SHA can be reviewed again without editing the ledger.

**Non-goals:** changing AI Quota, choosing an account inside the harness, changing the reviewer model, the prompts' review criteria, or the round caps.

---

## 3. Technical Design

### 3.1. Choose the login route

New function `resolve_codex_route()`, called once per G4 run. It replaces direct use of `resolve_codex_command()`.

| Route | Condition | Command | `CODEX_HOME` for the child |
| :--- | :--- | :--- | :--- |
| `ai_quota` | Windows, `%LOCALAPPDATA%\AI-Quota\bin\codex.exe` exists, **and** that folder is in the User PATH (`HKCU\Environment`) | That `codex.exe`, by absolute path | Removed, so that the shim can choose |
| `native` | Anything else: not installed, shim turned off, or another OS | The first `codex` on PATH, in today's order, ignoring the AI Quota folder | Unchanged: the user's own value, else the default `~/.codex` |

- Turning the shim off only removes its PATH entry; the file stays. The User PATH check therefore respects the user's choice. The registry is read because the PATH of an already open IDE can be old.
- New option `--codex-route auto|ai_quota|native` (default `auto`). A forced `ai_quota` that is not available ends as `BLOCKED_INFRA`.
- If the shim cannot start the real codex (exit 127), `auto` changes to `native` once and records the reason.
- The harness never sets `CODEX_HOME`, and never reads or writes inside `AI-Quota\profiles`.

### 3.2. Login preflight

Before any pass starts, and even when the quota window guard is off, run `codex app-server` on the chosen route: `initialize`, then `config/read` and `account/rateLimits/read`. The existing probe is extended to return `codexHome`, the login-store setting and the error. It runs after the round caps are checked and the run is reserved, and before the frozen tree is made.

| Result | Action |
| :--- | :--- |
| Quota returned, home is under `AI-Quota\profiles\codex\` | Go on. Record `ai_quota` and the account folder name. |
| Quota returned, home is elsewhere, route `ai_quota` | The shim passed through (for example AI Quota was closed for 30 minutes). **D1:** the default login works, so go on, print a clear warning and record `ai_quota_passthrough`. |
| Quota returned, route `native` | Go on. Record `native`. |
| `authentication required`, `Not logged in`, or a revoked token | `BLOCKED_AUTH`, no pass is started. The message names the route and the fix: `native` → run `codex login`; `ai_quota` → open AI Quota, check the target or log in again. |
| No answer or another error | As today: go on without quota data, and record `login_check=unknown`. |

- `BLOCKED_AUTH` found here follows section 3.8.
- The preflight is skipped when no codex pass will run: `--backend agy`, `--dry-run`, or both passes reused.
- `agy` is still **not** used as a fallback for a login error (today's rule).
- The two passes are separate launches. If the user changes the target between them they can use different accounts. This is accepted: a running pass keeps its account.

### 3.3. One launch command for both routes

`build_codex_exec_command()` is the only place that builds the command:

```text
codex exec --ignore-user-config --ephemeral --skip-git-repo-check
  -s read-only -m gpt-6.2-sol
  -c model_reasoning_effort="medium" -c approval_policy="never"
  -c agents.enabled=false
  --disable multi_agent --disable multi_agent_v2 --disable agent_message_board
  --disable apps --disable plugins --disable image_generation
  -c web_search="disabled"
  -c windows.sandbox="unelevated"        (Windows only)
  -C <frozen> --output-schema <schema> -o <pass>.json --json -
```

- `--ignore-user-config` is needed because the user's config has `danger-full-access`, MCP servers and plugins. The login is still read from `CODEX_HOME`.
- `windows.sandbox` must be passed again. Without it, codex refuses every command, including reads (E4).
- **Login store (R1):** if `config/read` returns `cli_auth_credentials_store`, pass that exact value with `-c`. 0.179.0 otherwise does not find a login kept in the Windows credential store (E12). Never pass a value the user did not set: `keyring` hides a login kept in a file, and `auto` was not tested with a real login.
- `agents.enabled=false` is the switch that removes `spawn_agent`. It is deprecated in 0.179.0 in favour of `--no-subagents`, which 0.170.0 does not have. The deprecated form works in both.
- **Role instructions move from `developer_instructions` into the prompt sent on stdin.** As an argument they break when codex is npm's `codex.cmd` (E8), which is a common `native` case. The text stays in one tracked file per pass.

### 3.4. Shell and text encoding (Windows)

- Remove `WindowsApps` folders from the PATH of the **child process only**. Codex then uses Windows PowerShell 5.1, or a normally installed `pwsh`. This also hides other Store aliases, such as Store Python, from the reviewer.
- PowerShell 5.1 corrupts UTF-8 text, and the sandbox does not allow changing its output encoding. Add this rule to the role instructions: print files with `cmd /d /c type <path>`; `git` and `python` output is also correct (E6).

### 3.5. Read-evidence gate

A codex pass is accepted only if its raw log has **at least one `command_execution` item with exit code 0**. Otherwise the pass is `BLOCKED` with `no_successful_read`, even when the exit code is 0 and the JSON is valid. This applies to new passes and to passes reused from an earlier attempt.

This proves that the shell worked, not that the review was complete. Single failed commands are normal and do not block (E3).

### 3.6. Preflight, doctor and sync

- `verify_role` is replaced by `verify_codex_command(argv, env)`, which checks the real argument list for every lock in 3.3 and fails closed if one is missing, changed or repeated with another value.
- `verify_app.py doctor` shows the route, the codex version, the login check and the lock check.
- `codex_room_sync.py` stops copying `auth.json` and no longer builds runtime homes. Its shared policy functions stay, because other scripts import them. `--verify-only` checks the command. `--role` without it prints that sync is no longer needed and exits 0.
- `~/.codex-runtime/topstep-review-*` is no longer used. **The harness does not delete it.** The user can remove it after the change is accepted; it holds old login copies.

### 3.7. Audit data

Add to `consolidated-review.json`: `codex_route`, `codex_version`, `codex_account_label` (folder name such as `codex-acc2`, else `default`), `login_check`, `route_fallback_reason`. Never record tokens, email addresses, account ids or full home paths.

---

### 3.8. A missing login does not use up the run

When the preflight ends as `BLOCKED_AUTH`, no pass has started. The harness then releases its own reservation in the same way as the existing `PRE_DISPATCH` reclaim:

- The SHA invocation is given back in the tracker and the ledger; no round is counted; nothing is billed.
- The ledger state stays `REVIEW_FROZEN_G4`. The attempt folder gets `.reclaimed.json` with stage `PRE_DISPATCH` and reason `login_required`.
- No `consolidated-review.json` is written. The command prints the reason and exits 2.

A login error **after** a pass has started keeps today's rules: it is a real `BLOCKED_AUTH` attempt.

---

## 4. Boundary & Failure Matrix

| Input / State Class | Required Observable Outcome | Permitted Side Effects | Rollback / Failure Behavior | Acceptance Oracle / Test Ref |
| :--- | :--- | :--- | :--- | :--- |
| AI Quota on, valid target | Both passes run on the target | Shim refreshes `config.toml` in the profile | — | T1, L1 |
| AI Quota not installed, user logged in | Both passes run on the user's login | None outside the run folder | — | T2, L2 |
| AI Quota not installed, no login | `BLOCKED_AUTH`, text says `codex login` | Reservation released, no round used | Same SHA runs again after login, ledger not edited | T3 |
| Shim installed but turned off | `native` | None | — | T4 |
| Shim passes through, default login works | Go on with a warning, recorded | None | — | T5a |
| Shim passes through, no default login | `BLOCKED_AUTH`, text says to open AI Quota | Reservation released | Same SHA can run again | T5b |
| `CODEX_HOME` set by the user | `native` keeps it; `ai_quota` removes it for the child | None | — | T6 |
| Shim exit 127 | One change to `native`, recorded | None | Then normal `native` rules | T7 |
| Login revoked during a pass | `BLOCKED_AUTH` as today | Raw logs kept | — | T8 |
| Every command refused, valid JSON returned | `BLOCKED`, `no_successful_read` | Raw logs kept | Never `agy`, never accepted | T9 |
| Login kept in the Windows credential store | Both passes find it | None | — | T13 |
| A lock is missing or changed | `BLOCKED` before start | None | — | T10 |
| Timeout | Shim and real codex both ended | Raw logs kept | — | T11 |
| macOS / Linux | `native`, no Windows-only parts | None | — | T12 |

---

## 5. Evidence (2026-12-29, this PC, read-only tests)

| # | Test | Result |
| :--- | :--- | :--- |
| E1 | Quota probe through the shim, 10 runs, 3 of them during a live review | All correct. `initialize` 0.08–0.12 s, quota 0.69–2.28 s (today's limits: 3 s and 6 s). `codexHome` names the account. |
| E2 | Probe with the shim forced to pass through, no default login | `codexHome=~/.codex`, error `authentication required`. Pass-through can be detected before a pass starts. |
| E3 | The **real** `TP-20261229-01` prompts, schema and frozen tree, both passes in parallel through the shim | Exit 0 in 183 s and 120 s; no harness validation errors; frozen tree unchanged; no login or SQLite error; 28 of 33 and 15 of 18 commands succeeded. |
| E4 | `--ignore-user-config` without `windows.sandbox` | Every command refused, but exit 0 and valid JSON. |
| E5 | Store `pwsh` in the sandbox, 0.170.0 and 0.179.0 | `CreateProcessAsUserW failed: 5` in both. Windows PowerShell 5.1 works in both. Reviews on 2026-12-24 could still use Store `pwsh`; the reason for the change is not known. |
| E6 | Vietnamese UTF-8 file in the sandbox | `Get-Content` corrupts it. `cmd /d /c type`, `git` and `python` are correct. |
| E7 | Ask the reviewer to start a sub-agent | Today's locks: it did, in 0.170.0 and 0.179.0. With the locks of 3.3: no such tool, no apps, no web. In 1,070 older raw logs no `spawn_agent` call was found. |
| E8 | Role instructions through npm's `codex.cmd` | As an argument: exit 2, broken. In the prompt: correct, also through the shim. |
| E9 | No shim: 0.179.0 and npm 0.170.0 with a logged-in home; 0.179.0 with an empty home | The first two work with the same locks. The empty home gives exit 1 and `Not logged in`. |
| E10 | End the shim with `terminate_process_tree` | Shim and real codex both gone. |
| E11 | AI Quota's own tests for target change, re-login and expiry | 43 passed, 1 ignored. A started process keeps its account; an invalid or expired target passes through. |
| E12 | Made-up key saved with `cli_auth_credentials_store="keyring"`, no `auth.json` | 0.179.0 with `--ignore-user-config`: `Not logged in`. With the setting passed again: found. 0.170.0 finds it in both cases. A login kept in a file is **not** found when `keyring` is passed. |
| E13 | `config/read` in `codex app-server` | Returns the login-store setting in 0.170.0, 0.179.0 and through the shim. |

**Not tested**
- A real PC without AI Quota. E9 imitates it by calling codex directly with a logged-in home.
- A live target change in the AI Quota window during a review. E11 covers it with automated tests only.
- A real ChatGPT login kept in the Windows credential store. E12 used a made-up API key.
- A token refresh happening in both passes at the same moment.
- macOS and Linux.

---

## 6. Risks

| # | Risk | Handling |
| :--- | :--- | :--- |
| R1 | A login in the OS credential store is not found by `codex exec` | **Confirmed** (E12). Solved by passing that one setting again (3.3). |
| R2 | A later codex version renames a feature or removes `-c` | An unknown setting must fail the preflight, not be ignored. Record the codex version in every run. |
| R3 | Both passes share one home | Codex then has one login file instead of two copies. No SQLite error in any parallel run of these tests. `--sequential` stays available. |
| R4 | The reviewer loses `gitnexus` and `context7` | Accepted: the review must rest on the frozen tree. It also stops both passes sharing `neural-memory`. |
| R5 | The change alters `execution_contract_sha256` | Run the reviewer canary again before the new code is used for acceptance. |

---

## 7. Verification Plan

**Automated (`harness/tests`, fake codex programs, no network):** T1–T13 from section 4. T3, T9, T10 (sub-agent lock) and T8 with `Not logged in` are bug fixes and need a RED run on the base SHA first. Tests that use `~/.codex-runtime` are rewritten for the new contract, not deleted. No test may read the real AI Quota folder or registry: both are passed in.

**Live, before acceptance**
1. **L1:** one full G4 run with AI Quota on; the report names the target account.
2. **L2:** the same with `--codex-route native` after the user runs `codex login`.
3. **L3:** turn the shim off, confirm that `auto` picks `native`, turn it on again.
4. **L4:** reviewer canary passes with one `execution_contract_sha256`.
5. **L5:** ask the reviewer to start a sub-agent and to write a file; both must be impossible.

**Rollback:** revert the commit. No data or file format is migrated; the new report fields are additions.

---

## 8. Decisions (approved by the Human, 2026-12-29)

| # | Decision |
| :--- | :--- |
| D1 | When the shim passes through and the default login works, G4 goes on with a clear warning and records it. Without a login it stops with `BLOCKED_AUTH`. |
| D2 | Account apps, plugins, web search and image generation are blocked for the reviewer. |
| D3 | RC-5 to RC-8 are fixed in this change. RC-9 was found later; it is included because goal 2 fails without it. |
