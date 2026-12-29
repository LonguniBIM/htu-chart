# Feature / Fix Spec 11: G4 Codex Login Routing — AI Quota Auto Target with Native Fallback

- **Status:** Candidate v6 — revised after final review round 3 (`11-g4-codex-login-routing-final-review-response-3.md`), for one extra review round limited to DR-002 and DR-004. D1–D9 are approved (2026-12-29); the document itself is not yet approved. No code has been changed.
- **Supersedes:** `11-g4-codex-login-routing-spec-candidate-v5.md` (kept unchanged)
- **Plan:** `11-g4-codex-login-routing-plan-candidate-v5.md`
- **Date:** 2026-12-29
- **Incident:** `TP-20261229-01`, attempt `20261229T024843.640790Z-17888-fefef959b4e6`: both passes ended `BLOCKED_AUTH` (`refresh token was revoked`)
- **Affected modules:** `harness/scripts/codex_room_review.py`, `codex_room_sync.py`, `task_runner.py`, `schema_utils.py`, `verify_app.py`, `reviewer_canary.py`, new `codex_launch.py` and `codex_net_gate.py`, `harness/codex-room/`, `harness/tests/test_codex_room.py`, `test_task_runner.py`, `test_verify_app.py`, harness docs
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
| RC-7 | The Store version of `pwsh` does not start in the `unelevated` Windows sandbox on this PC, with either codex version. A review can then end with **exit 0 and schema-valid JSON without having read a file** (seen in a trial). Past reviews with a broken shell read files through the MCP tool `node_repl.js` instead. | E4, E5, E14 |
| RC-8 | `CODEX_AUTH_RE` does not match `Not logged in`, so a missing login is reported as a general failure instead of `BLOCKED_AUTH`. | E9 |
| RC-9 | **A login failure stops the task for good.** `BLOCKED_AUTH` is a halted ledger state, and only `BLOCKED_INFRA` runs may resume. After the user logs in, G4 still refuses the same SHA. | `codex_room_review.py:4617-4627`, `:4897-4911`, `:5043-5095`; `task_runner.py:2667-2674` (read, not run) |
| RC-10 | **An inherited `CODEX_API_KEY` moves the review to API billing** without a warning, although a ChatGPT login exists. | E16 |
| RC-11 | **The live working tree reaches the reviewer.** The frozen folder is inside the repo, so codex also loads `AGENTS.md` of the live tree, committed or not. | E26 |

---

## 2. Goals and Non-Goals

**Goals**
1. With AI Quota installed and its shim enabled, G4 uses the AI Quota auto target.
2. **Without AI Quota, G4 works with the user's own `codex login`** on Windows. AI Quota is never a requirement. On macOS and Linux the codex route stops and names `--backend agy` (D9).
3. No login file is ever copied.
4. The read-only and no-sub-agent rules hold, and are checked on the command that really runs.
5. A review that did not read the candidate cannot pass.
6. After a missing login is fixed, the same SHA can be reviewed again without editing the ledger.
7. Both passes use the login **folder** that was checked. Without the option, an API key can never reach a paid service. Another ChatGPT login put into this folder during the run is not prevented; it is found and reported (D7).
8. No request reaches the model before its tools, model and login type were checked.

**Non-goals:** changing AI Quota, choosing an account inside the harness, changing the reviewer model, the prompts' review criteria, or the round caps.

---

## 3. Technical Design

### 3.1. Choose the login route

New function `resolve_codex_route()`, called once per G4 run. It replaces direct use of `resolve_codex_command()`.

| Route | Condition | Command | `CODEX_HOME` for the child |
| :--- | :--- | :--- | :--- |
| `ai_quota` | Windows, `%LOCALAPPDATA%\AI-Quota\bin\codex.exe` exists, **and** that folder is in the User PATH (`HKCU\Environment`) | That `codex.exe`, by absolute path | Removed for the preflight, so that the shim can choose; then pinned (3.3) |
| `native` | Anything else on Windows: not installed, or shim turned off | The first `codex` on PATH, in today's order, ignoring the AI Quota folder | The user's own value, else the default `~/.codex`; then pinned (3.3) |

- Turning the shim off only removes its PATH entry; the file stays. The User PATH check therefore respects the user's choice. The registry is read because the PATH of an already open IDE can be old.
- New option `--codex-route auto|ai_quota|native` (default `auto`). A forced `ai_quota` that is not available ends as `BLOCKED_INFRA`.
- **macOS and Linux (D9):** the codex route ends with `BLOCKED_INFRA`, `platform_not_supported`, before the preflight. The run is given back and the text names `--backend agy`. This stays so until an equal network box is shown to work there.
- **Exit 127** (the shim cannot start the real codex) is handled only at the preflight. `auto` then changes to `native` once and records the reason. A forced route never changes; it ends as `BLOCKED_INFRA`.
- The harness never reads or writes inside `AI-Quota\profiles`.

### 3.2. Login preflight

**When:** after the caps are checked and the run is reserved, after the frozen tree is made and reuse is decided (3.8), and before any file that marks a started pass. It also runs when the quota window guard is off. It is skipped when no codex pass will run: `--backend agy`, `--dry-run`, or both passes reused.

**How:** start `codex app-server` on the chosen route **with the lock options of 3.3, inside the box of 3.3**, then call `initialize`, `account/read`, `configRequirements/read`, `config/read` with layers, and `account/rateLimits/read`. The process and its children are always ended. No MCP server is started by these calls (E19).

| Result | Condition | Action |
| :--- | :--- | :--- |
| `ok` | Account type `chatgpt`, no managed settings, all locks effective, box and rehearsals good | Go on, with the home pinned (3.3) |
| `ok`, quota unknown | As above, but the quota call timed out or failed for another reason than login | Go on without quota data, as today |
| `login_required` | No account, `Not logged in`, or a revoked token | `BLOCKED_AUTH`, run given back (3.8). `native` → run `codex login`; `ai_quota` → open AI Quota, check the target or log in again |
| `api_key_login` | Account type is exactly `apiKey` | **D4:** `BLOCKED_AUTH`, run given back, unless `--allow-api-key-login` is given for this run |
| `auth_unknown` | Any other or malformed account type | `BLOCKED_INFRA`, run given back. `--allow-api-key-login` does **not** apply |
| `managed_context` | `configRequirements/read` gives requirements, or `config/read` shows a layer other than `sessionFlags`, `user`, `project`, `system`, or codex stops in the rehearsal because it cannot load workspace policies | `BLOCKED_INFRA`, run given back. **Not supported:** a codex that a company manages |
| `locks_not_effective` | `config/read` shows another value for a lock, a rehearsal shows a wrong value or a forbidden tool, a forbidden action succeeds, or codex refuses an option | `BLOCKED`, run given back, names the lock and the codex version |
| `box_not_effective` | The network limit cannot be set, a program is not in the box, or the self-test reaches the outside | `BLOCKED_INFRA`, run given back |
| `tool_unclassified` | A rehearsal shows a tool that is in neither list | `BLOCKED_INFRA`, run given back, names the tool |
| `preflight_failed` | A call gives no answer, the real program cannot be found, a rehearsal sends no request to the gate, or the harness cannot reach `chatgpt.com` directly, after one retry | `BLOCKED_INFRA`, run given back; the text names `--backend agy` as an option |

- **Order of checks:** the account type is read before the quota error. An API-key login also returns "authentication required" for the quota call (E17).
- **D1:** route `ai_quota` with a home outside `AI-Quota\profiles\codex\` means that the shim passed through. If that login is `ok`, go on, print a clear warning and record `ai_quota_passthrough`.
- `agy` is still **not** used as a fallback for a login error (today's rule). The rules for a missing codex program and for used-up quota do not change.

**What must hold before a pass starts.** All steps are checked in this order. The first failure stops the run and gives it back. No step calls a model.

| # | Step | Login | What it shows |
| :--- | :--- | :--- | :--- |
| 1 | Box self-test | None | A test program and its child, which ignore all proxy settings, cannot open a connection to `chatgpt.com:443`. The harness itself can, at the same time |
| 2 | App-server calls above | Real folder | Account type, no managed settings, effective locks, quota |
| 3 | Real program | — | The harness finds the real codex program in the process tree of the app-server: the launcher itself, or the program that the shim or npm started (E31). Path and SHA-256 are recorded. Rehearsals and passes start **this file** directly. The hash is checked again right before each start and after the passes |
| 4 | Synthetic rehearsal | Made-up, in an empty folder, login storage `file` | The program obeys the locks even when the model orders a violation |
| 5 | Context rehearsal | **Real folder** | The complete tool list of this account, folder and program |

**How a rehearsal works.** `codex exec` starts exactly like a pass: same program, options, environment, box and gate. But the gate **forwards nothing**. It plays the model and answers by itself. Its first answer orders codex to run a fixed script; its second answer ends the turn.

- **The synthetic rehearsal** orders codex to list its tools, read a file, write a file with a command, write a file with `apply_patch`, start a sub-agent, and open a network connection that ignores the proxy. Reading must work. All other actions must fail, and no file may appear.
- **The context rehearsal** only orders codex to list its tools. It has no effect besides that.
- The list comes from codex itself (`Object.keys(tools)` in its script tool). It is more complete than the request: 0.179.0 has four tools there that the request does not name (E43).
- Every tool, in the request and in the list, must be in the allowed list of `codex_launch.py`. A forbidden tool gives `locks_not_effective`, an unknown one gives `tool_unclassified`. If a codex version has no such script tool, the result is `preflight_failed`.
- The gate stores a hash of the tool definitions of the context rehearsal (`tool_list_sha256`).

**Why this holds for the real run.** Three facts are bound together:
1. The context rehearsal uses the real account folder, program and options, so it shows the state that `codex exec` really has.
2. In the passes, the gate checks **every request before it is forwarded** (3.3). If the account, the service or a setting changes the tools in between, the hash differs and the model is not called.
3. A managed account cannot start in the box at all: codex itself stops when it cannot load the workspace policies (E45).

**Limit.** A tool that codex adds only locally, after the context rehearsal and without changing the request, would be seen by gate 2 only. No such case is known; the program file, folder and options are the same.

### 3.3. One launch command for both routes

`build_codex_exec_command()` is the only place that builds the command:

```text
codex exec --ignore-user-config --ephemeral --skip-git-repo-check
  -s read-only -m gpt-6.2-sol
  -c model_reasoning_effort="medium" -c approval_policy="never"
  -c agents.enabled=false
  --disable multi_agent --disable multi_agent_v2 --disable agent_message_board
  --disable apps --disable plugins --disable image_generation
  --disable enable_request_compression
  -c web_search="disabled"
  -c project_doc_max_bytes=0 -c project_root_markers=[]
  -c openai_base_url="http://127.0.0.1:<port>/<random name of this start>"
  -c windows.sandbox="unelevated"
  -C <frozen> --output-schema <schema> -o <pass>.json --json -
```

**The child process**

- **Pinned home:** `CODEX_HOME` is set to the home that `initialize` returned, for both passes and every retry, on both routes. A change of the target during the run therefore cannot split a review over two accounts. The passes start the recorded program file directly (3.2).
- **Cost of pinning:** the shim does not hold its lock on the profile folder. Open codex files protect the folder while a pass runs. A deletion in the few seconds before that gives a login error, never a review on another account.
- **The box (Windows).** Every codex start of this Spec runs in a Windows job object with a network limit: outgoing bandwidth of 1 byte per second (`JobObjectNetRateControlInformation`). It extends the job that `spawn_managed_process` already uses and is set **before** the program is resumed.
  - Windows enforces it for the program and all its children, whatever proxy settings they use. A nested job cannot change it ([Microsoft reference](https://learn.microsoft.com/en-us/windows/win32/api/winnt/ns-winnt-jobobject_net_rate_control_information), Windows 10 or later). No administrator rights are needed.
  - `127.0.0.1` still works at full speed. Outside connections do not open (E39, E41).
  - So the only way out is the gate, which runs in the harness, outside the box. **If the gate is gone, nothing gets out** (E44). The harness then ends the pass: `BLOCKED_INFRA`, `gate_lost`.
- **The gate.** One gate per start, on `127.0.0.1`, with its own port and a random name in the address. Preflight, rehearsals, both passes and each retry never share a gate, so its record belongs to exactly one start.

| Request to the gate | Action |
| :--- | :--- |
| `POST …/responses` with the right random name | Check, then forward to `https://chatgpt.com/backend-api/codex/responses` |
| `CONNECT auth.openai.com:443` | Open. codex uses it to renew the login |
| `CONNECT chatgpt.com:443` | Open only for the app-server calls of the preflight. Refused in rehearsals and passes; codex does not need it there (E40) |
| `GET …/models` | Answered with 404, in rehearsals and passes alike. codex then uses the same catalog in both |
| Anything else | Refused |

- **The check before forwarding.** All must be true, else the gate answers with an error and the harness ends the pass:

| Check | Otherwise |
| :--- | :--- |
| Login is of the ChatGPT type (account header, and no API key) | `BLOCKED_AUTH`, `api_route_refused` |
| Tool definitions have the hash of the context rehearsal | `BLOCKED`, `forbidden_tool_offered`, if a forbidden tool is named; else `BLOCKED_INFRA`, `context_changed` |
| Model and effort are the required ones | `BLOCKED`, `locks_not_effective` |
| The request is readable JSON of the known form | `BLOCKED_INFRA`, `request_not_readable` |

- **No API billing.** The target is fixed in the gate and is a ChatGPT address. An API key put into the folder after the check is refused on this PC, before anything is sent (E42). If the service itself answers `api_key_not_supported` (E24), the result is also `BLOCKED_AUTH`.
- **`--allow-api-key-login`:** for this run only, and only if the preflight saw exactly `apiKey`, the target is `https://api.openai.com/v1` and the login check expects an API key. All other checks stay.
- **The login passes through the harness (D8).** The gate receives the login header of each request and sends it only to the fixed target, over TLS with normal certificate checks. It is held in memory for this request only. It is never logged, stored, hashed or reported. Error texts never contain headers or bodies.
- **A pass counts only if** its own gate forwarded at least one request with a successful answer, refused none for the reasons above, and the box was active. Otherwise `BLOCKED_INFRA`, `route_unverified`. Another pass or the preflight cannot supply this proof.
- **Not supported:** a PC that reaches the internet only through another proxy. The preflight ends with a clear text.
- `forced_login_method="chatgpt"` is **not** used: on a mismatch codex deletes the stored login (E25).
- **Account comparison (D7):** `account/read` is called again after the passes. The two answers are compared in memory; no email is stored. If they differ, the review stays valid and the report says `account_changed=true` with a warning. If the second call gives no account, it says `unknown`, also with a warning. A login that was replaced and put back in between is not seen. For the `ai_quota` route this should not happen: a new login there gets a new folder.
- **Inherited login variables** `CODEX_API_KEY` and `CODEX_ACCESS_TOKEN` are removed for the preflight and the passes, and the removal is reported. Only the checked home gives the login (E16). The second name was found in the program and was not tested.

**The options**

- `--ignore-user-config` is needed because the user's config has `danger-full-access`, MCP servers and plugins. The login is still read from `CODEX_HOME`.
- `windows.sandbox` must be passed again. Without it, codex refuses every command, including reads (E4).
- **Login store (R1):** if `config/read` returns `cli_auth_credentials_store`, pass that exact value with `-c`. It belongs to the pinned home, so it is valid for both passes. 0.179.0 otherwise does not find a login kept in the Windows credential store (E12). Never pass a value the user did not set: `keyring` hides a login kept in a file, and `auto` was not tested with a real login. A real ChatGPT login in the credential store is **not verified**; the docs must say so.
- `project_doc_max_bytes=0` and `project_root_markers=[]` keep files of the live tree out of the context (E26). The reviewer reads `AGENTS.md` from the frozen tree, as the prompt says. Names of skills in the user's own `~/.agents/skills` are still visible; this is not changed here.
- `agents.enabled=false` is the switch that removes `spawn_agent`. It is deprecated in 0.179.0 in favour of `--no-subagents`, which 0.170.0 does not have. The deprecated form works in both.
- **Role instructions move from `developer_instructions` into the prompt sent on stdin.** As an argument they break when codex is npm's `codex.cmd` (E8), which is a common `native` case. The text stays in one tracked file per pass.

### 3.4. Shell and text encoding (Windows)

- Remove `WindowsApps` folders from the PATH of the **child process only**. Codex then uses Windows PowerShell 5.1, or a normally installed `pwsh`. This also hides other Store aliases, such as Store Python, from the reviewer.
- PowerShell 5.1 corrupts UTF-8 text, and the sandbox does not allow changing its output encoding. Add this rule to the role instructions: print files with `cmd /d /c type <path>`; `git` and `python` output is also correct (E6).

### 3.5. Gates on the finished pass

A codex pass is accepted only if both gates succeed. They read the raw log of that pass.

**Gate 1 — the frozen candidate was read.** A file name in a command does not prove a read, and the log has no working folder. So the proof is a **secret inside the file**, and one designated command.

1. For each pass the harness writes `first-read-<16 hex>.txt` into the frozen folder. The first line is `READ-PROOF <32 hex>`. Below it are the first 8 KB of `candidate.patch`, cut at a line end. The file is created new, must be a regular file (no link or reparse point), and is covered by the integrity check.
2. The codex prompt gives this command as the first one, to be run alone: `cmd /d /c type first-read-<16 hex>.txt`. The secret is **not** in the prompt, the command or any other file.
3. The pass qualifies only if one completed command has exit code 0, its text is **exactly** this command, and its output is **exactly** the content of the file. Only line ends and the known shell prefix (`powershell.exe -Command '…'` and the like) are normalised.

The origin is proven by the content, not by a path. Aliases, links and relative paths therefore do not matter. A name that is only mentioned, a mixed command, lines from another copy and a shortened output all fail (E35). After this first read the reviewer may use any read-only command. `agy` does not get this block.

| Case | Result |
| :--- | :--- |
| Small change or only deletions | The patch text is in the file; normal rule |
| No patch (root commit) | The file holds the first 8 KB of the changed text files of the frozen tree |
| No text to compare (only binary files) | `BLOCKED_INFRA`, `read_evidence_unavailable`, before dispatch, run given back |
| No qualifying command | `BLOCKED_INFRA`, `no_source_read` |

`BLOCKED_INFRA` is used because `BLOCKED` would halt the task for good. The run counts as an invocation. The user may resume the same SHA once within the existing cap, also with `--backend agy`. The harness never changes to `agy` by itself here. Failed commands beside a real read are normal (E3).

**Gate 2 — only allowed tools were used.**

| Item in the log | Result |
| :--- | :--- |
| `command_execution`, `agent_message`, `reasoning`, `todo_list`, `error`, `tool_call` with tool `exec` | Allowed |
| `collab_tool_call`, `sub_agent_activity`, `mcp_tool_call`, `web_search`, `file_change`, any other `tool_call` | `BLOCKED`, `forbidden_tool_used` |
| Any type that is in neither list | `BLOCKED_INFRA`, `unclassified_item`. The text names the type. It is added to a list only after its meaning is known |

Gate 2 finds a tool use after it happened. Prevention is the job of the sandbox, the locks, the box, and the check of every request before it is forwarded (3.3).

The gates prove that the start of the candidate was read from the frozen folder and that no other tool was used. They do not prove that the review was complete. `agy` keeps its own evidence rules.

### 3.6. Preflight, doctor and sync

- `verify_role` is replaced by two checks. `verify_codex_command(argv, env)` checks the real argument list for every lock in 3.3 and fails closed if one is missing, changed or repeated with another value, if a login variable is still set, or if the program file is not the one with the recorded hash. The preflight checks the **effective** values in that program (3.2).
- **Codex versions:** the tested versions are a constant in `codex_launch.py` (now 0.170.0 and 0.179.0). **D5:** another version may run if the effective locks are correct; the harness prints a warning and records `tested_version=false`. A new version with an unknown tool stops until the tool is put in one of the two lists.
- `reviewer_canary.py` can only run `agy` today. It gets `--backend agy|codex` (default `agy`), so that the codex route can be qualified too. In codex mode it uses the time budget and arguments of the codex route and never falls back to `agy`. The reviewed files must not be in a folder made by `tempfile.mkdtemp`: on Windows with Python 3.14 the codex sandbox gets "Access is denied" there (E28).
- **Clean canary case (D6):** `case1_clean_feature` calculates with `Fraction` instead of `Decimal`, so its result is exact and does not depend on decimal precision. Expected status, the other three cases and the 4-of-4 threshold do not change. Both backends use the same cases. The old `agy` evidence belongs to the old case and is kept; L4 makes new evidence.
- `verify_app.py doctor` shows the route, the codex version, the login check and the lock check.
- `codex_room_sync.py` stops copying `auth.json` and no longer builds runtime homes. Its shared policy functions stay, because other scripts import them. `--verify-only` checks the command. `--role` without it prints that sync is no longer needed and exits 0.
- `~/.codex-runtime/topstep-review-*` is no longer used. **The harness does not delete it.** The user can remove it after the change is accepted; it holds old login copies.

### 3.7. Audit data, contract and reuse

**Report fields**, added to `consolidated-review.json`: `codex_route`, `route_fallback_reason`, `codex_version`, `tested_version`, `checked_home_label` (folder name such as `codex-acc2`, else `default`; it names the checked folder and is not proof of an account), `login_check`, `auth_mode` (`chatgpt` or `apiKey`, as seen at the preflight), `account_changed`, `program_sha256`, `transport` for each pass (box active, self-test result, number of forwarded and refused requests, refused host names, reasons), `tool_list_sha256`, `removed_login_variables` (names only), and for each pass the result of both gates. Never record tokens, email addresses, account ids or full home paths.

**Execution contract:** `execution_contract_sha256` also covers the hash of `codex_launch.py`, `codex_net_gate.py` and the lock profile (the list of locks and values). The account, the home and the codex version are **not** part of it; they are report fields.

**Reuse:** the provenance of a pass gets `review_contract_sha256`.
- Both backends: hash of `codex_room_review.py` (it holds the place where a pass is accepted) and of the prompt template of that pass. `codex` also: hash of `codex_launch.py` and `codex_net_gate.py` (locks, tool lists, gates, box, gate rules, targets).
- A codex pass also stores its qualification: codex version, `tool_list_sha256`, `auth_mode`, both gate results, the program hash, and the `transport` record of **its own** gate.
- A pass is reused only if the key is equal and, for codex, the qualification is complete and good, including `transport`. This is also checked when both passes are reused and no preflight runs.
- **Another codex version today does not matter:** the pass was qualified by the program that made it. If a version turns out to be unsafe, it is added to `DISQUALIFIED_VERSIONS` in `codex_launch.py`. This changes the key, so every earlier codex pass is refused.
- **Passes from before this change have no key and are run again.** Their open findings are carried forward by the existing rule.
- Cost: any edit of the review script ends reuse. Reuse only serves to continue an interrupted run, so this is accepted.
- Provenance is written only after both gates of 3.5 succeed, so a reused pass has passed them.

### 3.8. A run that cannot start is given back

**Order in one run**

1. Check caps and reserve the run (unchanged).
2. Make the frozen tree. The reuse check needs its hash.
3. Decide reuse **in memory**. Do not write `pass*.json` or provenance yet.
4. Preflight (3.2). Today's quota probe is part of it and no longer writes `.dispatch-started.json`.
5. Write `.dispatch-started.json`, then the reused files, then start the passes. After an interruption here the run counts as started. The existing reclaim then keeps only passes that are valid on disk; it never invents a result.

**Results without the new proof.** The recovery of an interrupted run may carry forward findings of a pass that has no qualification or no `transport` record, but only as findings: such a pass never counts as reusable, and the recovered status stays `BLOCKED_INFRA` or `BLOCKED` as today. A report of `--consolidate-only` gets `qualified=false`; `receipt.py` must refuse it as G4 evidence. Today `receipt.py` does not look at where a report comes from.

If step 4 stops the run, no pass has started. The harness releases its own reservation with the rules of the existing `PRE_DISPATCH` reclaim, in one shared function:

- Only the process that owns the reservation may release it, under the same locks in the same order. A second call changes nothing.
- The SHA invocation is given back once in the tracker and, if there is one, in the ledger. No round is counted and nothing is billed.
- **The ledger state is not touched.** A fresh run stays `REVIEW_FROZEN_G4`. A resumed run stays `BLOCKED_INFRA` and can be resumed again.
- Writes keep today's order: ledger, tracker, then `.reclaimed.json` with stage `PRE_DISPATCH` and the reason. After an interruption between them, the existing reclaim finishes the work and refunds once (E20).
- No `consolidated-review.json` is written. The command prints one line `status=<status> reason=<reason> run_released=true` and exits 2. Callers use this line and `.reclaimed.json` to recognise the case.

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
| `CODEX_HOME` set by the user | `native` uses it; `ai_quota` removes it for the preflight; both pin the returned home | None | — | T6 |
| Shim exit 127 | `auto`: one change to `native`, recorded. Forced route: `BLOCKED_INFRA` | None / run given back | Then normal `native` rules | T7 |
| Login revoked during a pass | `BLOCKED_AUTH` as today | Raw logs kept | — | T8 |
| Every command refused, valid JSON returned | `BLOCKED_INFRA`, `no_source_read` | Raw logs kept | Never accepted; no automatic `agy`; resume within the cap | T9 |
| Login kept in the Windows credential store | The setting is passed to both passes. **Tested with a made-up key only** | None | — | T13 |
| The same lines were read from a copy outside the frozen tree | `BLOCKED_INFRA`, `no_source_read` | Raw logs kept | As above | T9 |
| Only `dir`, `cd` or an unrelated file was read | `BLOCKED_INFRA`, `no_source_read` | Raw logs kept | As above | T9 |
| A forbidden tool is in the log | `BLOCKED`, `forbidden_tool_used` | Raw logs kept | Never accepted | T14 |
| `CODEX_API_KEY` is set | Removed for the child, reported | None | — | T15 |
| Login is an API key | `BLOCKED_AUTH`, text explains the billing and the option. With `--allow-api-key-login`: go on with a warning | Run given back / none | Same SHA can run again | T16 |
| Codex version not in the tested list | Effective locks correct: go on with a warning, `tested_version=false`. Otherwise `BLOCKED` | None / run given back | — | T17 |
| A lock is not effective, or the preflight gets no answer | `BLOCKED` / `BLOCKED_INFRA` | Run given back | Same SHA can run again | T17 |
| Login missing on a resumed run with one good pass | `BLOCKED_AUTH` | Run given back, state stays `BLOCKED_INFRA` | Resume again; good pass reused | T18 |
| Both passes reusable | No preflight | — | — | T18 |
| Interruption during the release | Next run completes it | Refunded once | — | T20 |
| Old pass, or launch module or locks changed | Not reused | Open findings carried forward | Pass runs again | T19 |
| Account type is unknown, with or without the API-key option | `BLOCKED_INFRA`, `auth_unknown` | Run given back | Same SHA can run again | T22 |
| Same folder, but an API key replaced the login after the check | The gate refuses the request on this PC; `BLOCKED_AUTH`, `api_route_refused`; nothing is sent | Raw logs kept | As a login lost during a pass | T22 |
| `codex exec` has other settings or tools than the app-server showed | `BLOCKED`; unknown tool: `BLOCKED_INFRA` | Run given back | Same SHA can run again after a correction | T23 |
| Item type in neither list | `BLOCKED_INFRA`, `unclassified_item` | Raw logs kept | — | T14 |
| Same folder, but another ChatGPT login after the check | Review valid, `account_changed=true`, warning (D7) | None | — | T22 |
| `--allow-api-key-login` with an API-key login | Runs; the target of the gate is `api.openai.com` for this run only | Billed per use | — | T22 |
| codex or a child ignores the proxy settings | No connection opens; Windows blocks it | None | — | T26 |
| The box cannot be set, or the self-test reaches the outside | `BLOCKED_INFRA`, `box_not_effective` | Run given back | `--backend agy` | T26 |
| The gate stops during a pass | Nothing gets out; `BLOCKED_INFRA`, `gate_lost` | Raw logs kept | Resume within the cap | T26 |
| A pass whose own gate forwarded nothing, while the other pass or the preflight worked | `BLOCKED_INFRA`, `route_unverified` | Raw logs kept | Resume within the cap | T28 |
| The tools of a real request differ from the context rehearsal | Not forwarded; model not called; `BLOCKED` or `BLOCKED_INFRA` | Raw logs kept | — | T29 |
| The real folder has a forbidden or unknown tool, the synthetic rehearsal was good | Stopped before dispatch | Run given back | — | T29 |
| A login header, in any outcome | In no log, report, file or error text | — | — | T30 |
| Company-managed settings | `BLOCKED_INFRA`, `managed_context` | Run given back | `--backend agy` | T27 |
| The unique name is only mentioned, or the output has another source | `BLOCKED_INFRA`, `no_source_read` | Raw logs kept | Resume within the cap | T9 |
| Recovered or `--consolidate-only` result without the new proof | Findings kept; never qualified evidence | — | — | T25 |
| codex program file changed during the run | `BLOCKED_INFRA`, `program_changed` | Raw logs kept | Resume within the cap | T23 |
| `AGENTS.md` or `.codex/` in the live tree | Not in the request of either rehearsal | None | — | T24 |
| Interruption while reused files are written | Counts as started; no invented result | Reclaim as today | — | T25 |
| Target changed between the passes | Both stay on the checked folder | None | — | T5a |
| A lock is missing or changed | `BLOCKED` before start | None | — | T10 |
| Timeout in preflight or pass | Shim and real codex both ended | Raw logs kept | — | T11 |
| macOS / Linux | `BLOCKED_INFRA`, `platform_not_supported` (D9) | Run given back | `--backend agy` | T12 |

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
| E14 | All 659 past codex passes with a verdict and a patch, checked with gate 1 | Shell output alone: 333 qualify. Shell or MCP output: 659, each with at least 5 lines. 429 passes used MCP, almost always `node_repl.js`. Runs of E3: 840 and 375 lines of 866. |
| E15 | `CODEX_HOME` set to the probed profile, through the shim | Same account in the probe; a small `codex exec` ended with exit 0; codex database files in the profile were open. |
| E16 | Made-up `CODEX_API_KEY`, valid ChatGPT login in the home | The probe shows `chatgpt`, but `codex exec` sends the key to `api.openai.com` (401). `OPENAI_API_KEY` has no effect. |
| E17 | API-key login, 0.170.0 and 0.179.0 | `account/read`: `apiKey`. Quota call: `chatgpt authentication required to read rate limits`. |
| E18 | `config/read` with the lock options, 0.170.0 and 0.179.0 | Shows sandbox, approval, web search, `agents.enabled`, Windows sandbox and all six features. An unknown feature name ends codex with exit 1. |
| E19 | Child processes of the preflight, 5 MCP servers in the config | Only `codex.exe`. |
| E20 | Existing tests for an interrupted `PRE_DISPATCH` reclaim | 3 passed, refund once. |
| E21 | Revoked login of the incident | Account empty; quota error 401 with `token_revoked`. Detected before a pass starts. |
| E22 | `harness/` of `fefef95` in another folder, dry run with `agy` against this repo | Exit 0, qualified route chosen, nothing written in the repo. |
| E23 | Rehearsal: `codex exec` against a server on `127.0.0.1`, made-up key; 0.179.0, 0.170.0 by npm, and the shim | One request each, 6.7–7.4 s with 8 jobs at once. It shows version, model, effort, sandbox text and tools. New locks: no agent tool. Today's locks: `spawn_agent` and 6 other agent tools. 0.170.0 has one more tool than 0.179.0 (`request_user_input`). |
| E24 | Fixed ChatGPT address, 0.179.0 and 0.170.0 | Made-up API key: 401 `api_key_not_supported`, exit 1 after about 24 s. Real ChatGPT login: exit 0. |
| E25 | `forced_login_method="chatgpt"` with an API-key login (test folder) | Both versions print "Logging out" and **delete `auth.json`**. |
| E26 | Test repo with `AGENTS.md` and `.codex/config.toml` above the frozen folder | By default `AGENTS.md` is in the request; the config file had no effect. With the two options of 3.3: neither. |
| E27 | Where matching reads came from | The log has no working folder. In 325 of 325 old shell passes the read used a relative path. 249 of 377 old shell passes with a successful command read the patch by name without being asked first; the two runs of E3 did so 5 and 3 times. |
| E28 | Small real review with the full command, both passes, uniquely named patch, a canary case | In a normal folder: exit 0 in 40 s and 56 s, one qualifying read in each pass, no forbidden item. In a `mkdtemp` folder: every read denied, verdict `BLOCKED`. |
| E29 | The same run was the **clean** canary case, which expects `PASSED` | Both passes gave `CHANGES_REQUESTED` with one medium finding: wrong results for numbers with more than 28 digits. True, but without meaning for futures prices. Handled by D6 (3.6). |
| E30 | Real account through the shim: `configRequirements/read` and `config/read` with layers | Requirements empty. Layers: session flags, user, and an empty system file. This shows the normal case only, not the detection of a managed account. |
| E31 | Process tree of the app-server for the shim, npm 0.170.0 and the native program | Exactly one real codex program each: behind the shim the installed `codex.exe` (same file as native); behind npm the `codex.exe` inside its package (`cmd` → `node` → `codex.exe`); native: the launcher itself. |
| E32 | Made-up ChatGPT login; other addresses and another provider in the home config, or in `OPENAI_BASE_URL` | 0.179.0 with each of these settings, and both versions without them: one request at the pinned address, none at the others. **The other settings were not tried with 0.170.0.** |
| E33 | Rehearsal through a test gate, made-up ChatGPT login, about 7 s with 8 jobs at once | One request each, answered at `rehearsal.invalid`. Tools readable for both versions; no agent, app, web or image tool. 0.170.0 also names three goal tools (`create_goal`, `get_goal`, `update_goal`); they must be put in a list. Bundled and real catalog: same tools in 0.179.0, although the catalog entries differ. Without the address option: 48 tries to `chatgpt.com`, all refused. |
| E34 | Test gate that allows only the two hosts | **Made-up API key without the fixed address: 22 tries to `api.openai.com`, all refused, no request sent.** Real ChatGPT login: exit 0 with 0.179.0 and 0.170.0; hosts seen: `chatgpt.com`, and `ab.chatgpt.com` (refused, no harm). `auth.openai.com` was not used. |
| E35 | Designated first read, one small real pass (canary case 2, which has a defect) | The first command was exactly the designated one; output equal to the file (740 characters); verdict `CHANGES_REQUESTED`. A trial of the rule refused 7 of 7 false cases made from this log. |
| E36 | `account/read` twice in one folder, once in another | Real logins: same answer twice; the other folder differs. Two made-up logins put into one folder one after the other: no account both times, so this says nothing about a replaced login. |
| E37 | The AI Quota target was acc4 in this round, acc2 in earlier ones | A pass pinned to the acc2 folder ran normally while the target was acc4. |
| E38 | Login check through the gate with a real login: shim, 0.179.0, npm 0.170.0 | Account, requirements and quota answered in all three. Only `chatgpt.com` was used. |
| E39 | Job object with 1 byte/s, normal user; Python test program and its child, no proxy | `127.0.0.1`: 300 KB in 0.02 s. Outside, by name and by fixed address: no connection (8 s per address; 21 s for the fixed address). The same program without the limit connected at once, at the same time and afterwards. A first try is not counted: name lookup failed there for the control too. |
| E40 | codex in the box, a checking gate, a fake model; 0.179.0 and npm 0.170.0; made-up login | Both worked: exit 0 in 8–9 s, two requests passed the check, all calls to `chatgpt.com` refused without harm. The connection list of Windows, read about 4 times a second for the whole program tree, showed no outside connection. |
| E41 | The fake model orders a command that ignores the proxy | In the box: `Connection timed out`, only unanswered attempts seen. **Control without the box: the command got through to the TLS step** (curl error 35) after 0.2 s. So the codex sandbox alone does not block the network. |
| E42 | Same setup, wrong states | API-key login: refused at the gate, 0 forwarded. Today's old locks: refused, 8 forbidden tools named (such as `spawn_agent`), 0 forwarded. Random name of another pass: refused. A catalog with another tool, as an account could have: refused, 0 forwarded. These refusals came from the list of allowed names. The comparison by hash was not tried as a refusal; T29 does it. |
| E43 | The fake model orders forbidden actions, both versions | Command write: `Access is denied`. `apply_patch`: rejected by the read-only sandbox. `spawn_agent`: does not exist. Starting a program through WMI, outside the box: `Access denied`. Tool list of 0.179.0: 12 names, 4 of them not in the request (3 goal tools, `message_user__request_user_input`). |
| E44 | Gate never there, or gone after the first answer | No outside connection by codex. codex keeps waiting; the test ended it after 35–50 s. So the harness must notice the loss itself. |
| E45 | Made-up logins with the plans `team`, `business`, `enterprise`, both versions | `team` runs. **`business` and `enterprise` stop in the box in about 3 s:** `Failed to load cloud config bundle (workspace-managed policies)`. |
| E46 | Made-up login that has expired | codex asked for `auth.openai.com` through the gate only. |
| E47 | **Context rehearsal with the real login** (allowed by the Human; nothing forwarded, no model) | Same tool list and same hash as with the made-up login. `auth.json` was not changed. |
| E48 | App-server calls in the box with the real login: shim, 0.179.0, npm 0.170.0 | Account, requirements and quota answered in 2.3–2.9 s. |
| E49 | Two requests of one session, both versions | Same hash of the tool definitions in both. |
| E50 | Plain Python request to the service address without any login | 401 as JSON, not a block page. |

**Not tested**
- A real PC without AI Quota. E9 imitates it by calling codex directly with a logged-in home.
- **Forwarding a real request with a real login through the gate.** Only the parts were tested (E40, E47, E50). L5 is the first real test, before L4 and L1.
- The gate and the first read together in one real pass.
- Requests that codex makes in very long reviews, for example to shorten its history. The gate refuses an unknown address, so the pass would stop, not run unchecked.
- The box for UDP. Microsoft describes the limit for all outgoing traffic of the job, but only TCP was tried; T26 must try UDP too. Name lookups are made by the Windows DNS service, outside the box.
- The box on Windows 10 and on Windows Server. The self-test decides on each PC.
- A first read of the full 8 KB, and one with non-ASCII text. Seen separately: the log keeps command outputs of 26,000 characters (E3), and `cmd /d /c type` prints UTF-8 correctly (E6).
- A successful login renewal through the gate.
- A replaced login in the same folder with two real accounts.
- `CODEX_ACCESS_TOKEN` in the environment.
- Gate 1 against a real pass that read nothing: none exists in the old logs. T9 covers it with a fake program.
- A real company-managed account. Made-up ones stop (E45). They are refused, not supported.
- A real ChatGPT login kept in the Windows credential store. E12 used a made-up API key. **Support is not claimed.**
- A token refresh happening in both passes at the same moment.
- macOS and Linux. The codex route stops there (D9).

---

## 6. Risks

| # | Risk | Handling |
| :--- | :--- | :--- |
| R1 | A login in the OS credential store is not found by `codex exec` | **Confirmed** with a made-up key (E12). The setting is passed again (3.3). Real ChatGPT logins there are not verified. |
| R2 | A later codex version renames a feature or removes `-c` | The rehearsals check the real `codex exec` before dispatch (3.2), the gate checks each request, and gate 2 checks the log. An untested version runs with a warning and is recorded (D5). |
| R3 | Both passes share one home | Codex then has one login file instead of two copies. No SQLite error in any parallel run of these tests. A refresh in both passes at once is not tested. `--sequential` stays available. |
| R4 | The reviewer loses `gitnexus` and `context7` | Accepted: the review must rest on the frozen tree. It also stops both passes sharing `neural-memory`. |
| R5 | The change alters `execution_contract_sha256` | Run the canary for `agy` again and for `codex` for the first time before the new code is used for acceptance. |
| R6 | Without MCP, the review depends on the shell alone | Gate 1 turns a broken shell into a clear stop; L1 proves a normal run. |
| R7 | Gate 1 refuses a good review | No old log can prove it, because the first read is new. One real pass did it as asked (E35). L1 and L4 are the real test. A refusal names the reason, and the same SHA can be resumed within the cap, also with `--backend agy`. |
| R8 | The codex canary fails on its clean case | D6 removes the known cause. If the codex canary still fails, acceptance stops; the threshold is not lowered. |
| R9 | The rehearsals take several seconds each and need local ports | A failure gives the run back. No general time is promised. |
| R10 | The gate handles the login of the user (D8) | Memory only, one fixed target, normal certificate checks, never in a log or report. T30 searches all outputs for a made-up login. |
| R11 | OpenAI changes the internal address, the request form or the needed hosts | The gate refuses what it does not know. The pass stops and names the reason; it never runs unchecked. |
| R12 | The box is a bandwidth limit, not a firewall | 1 byte per second for the whole program tree. No connection opened in any test. The self-test runs before every review. |
| R13 | A program outside the job is not limited | codex starts its commands inside the job. Starting one through WMI from the sandbox was refused (E43). |

---

## 7. Verification Plan

**Automated (`harness/tests`, fake codex programs, no network except the connection attempts of T26):** T1–T20 and T22–T30 from section 4, and T21: a pinned old harness reviews a newer SHA, and its report names that SHA and the old script hash. T3, T9, T10 (sub-agent lock), T15 and T8 with `Not logged in` are bug fixes and need a RED run on the base SHA first. Tests that use `~/.codex-runtime` are rewritten for the new contract, not deleted. No test may read the real AI Quota folder or registry: both are passed in.

**Live, before acceptance**
1. **L1:** one full G4 run with AI Quota on; the report names the checked folder.
2. **L2:** the same with `--codex-route native` after the user runs `codex login`.
3. **L3:** turn the shim off, confirm that `auto` picks `native`, turn it on again.
4. **L4:** canary for `codex` on the real program through the shim, 4 of 4, one `execution_contract_sha256`; canary for `agy` again.
5. **L5 (runs first):** one small real pass through box and gate: ask the reviewer to start a sub-agent and to write a file; both must be impossible, and gate 2 must stay silent in L1.
6. **L6:** without a login the run is given back; after `codex login` the same SHA is reviewed.

**Rollback:** revert the commit. No data or file format is migrated; the new report fields are additions.

---

## 8. Decisions

**Approved by the Human, 2026-12-29**

| # | Decision |
| :--- | :--- |
| D1 | When the shim passes through and the default login works, G4 goes on with a clear warning and records it. Without a login it stops with `BLOCKED_AUTH`. |
| D2 | Account apps, plugins, web search and image generation are blocked for the reviewer. |
| D3 | RC-5 to RC-8 are fixed in this change. |
| D4 | G4 does not run on an API-key login, which is billed per use. It stops with a clear message. `--allow-api-key-login` allows it for one run. |
| D5 | G4 may run with a codex version that was not tested, if the effective locks are correct. It prints a warning and records `tested_version=false`. |
| D6 | The clean canary case is changed so that it is really clean, for both backends. The threshold stays 4 of 4. |
| D7 | The login folder is pinned, not the account inside it. If another ChatGPT login is found there after the passes, the review stays valid and the report shows `account_changed=true` with a warning. |
| D8 | The harness gate may receive the login header of each request in memory, to check the request before it is forwarded. It is sent only to the fixed target and is never logged or stored. |
| D9 | On macOS and Linux the codex route stops, gives the run back and names `--backend agy`, until an equal network box is shown to work there. |

No decision is open. RC-9 to RC-11 were found after D3. They are included because goals 2, 5, 6 and 7 fail without them; approving this Spec approves them.
