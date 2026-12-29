# G4 Codex Login Routing — Amendment 1 (DR-002 and DR-004)

- **Task:** `TP-20261229-02`
- **Answers:** `TP-20261229-02-lightchart-g4-codex-login-routing-final-review-round-4.md`
- **Amends:** Spec v6 `979fd1f03e868e5d1226f544173ba0cf80bfb3fbb4ce781db5a4b4f98baa767c` and Plan v5 `e93fc7ba3961ee866f79e4aec178227c69fff40ee3fc705b99a678fe030added`. Both files are **not changed**. Where this text and v6/v5 differ, this text applies.
- **Baseline:** `main@fefef959b4e6a660cf197101332d813865479c55`
- **Evidence:** `11-g4-codex-login-routing-amendment-1-evidence/` (scripts and raw output)
- **Status:** `READY_FOR_REVIEW`, DR-002 and DR-004 only. No harness code was changed.

**Kept:** transport record for each pass, D4 (API key only with the explicit option), D7 (folder pinning), D8, D9, rehearsals, request check, first-read proof, all live gates.

---

## 1. Result in Short

| | Spec v6 | This amendment |
| :--- | :--- | :--- |
| Network | Bandwidth limit. The review is right: this is not a deny rule | **AppContainer without any network capability.** Windows denies connections of the program and its children |
| Route out | Loopback to the gate | Loopback inside the container → pipe → gate |
| Real login | In the folder that codex uses | **Never in the box.** The gate adds it (D10) |
| Read-only | codex sandbox | **Windows file rights of the box** (D11) |
| Local tools | Listed in a separate rehearsal | **Asked from the running process itself, before the first request is forwarded, and checked again at the start of every script** |

Two new decisions of the Human (2026-12-29):

| # | Decision |
| :--- | :--- |
| D10 | codex in the box uses a made-up login. The gate gets the login header from a codex login helper in the pinned folder and puts it into the request just before it is forwarded. Memory only, as in D8 |
| D11 | Inside a verified box, codex runs with `-s danger-full-access`; Windows enforces read-only. Without a verified box, codex is never started |

---

## 2. Amended Clauses — DR-002

### A1. Replaces Spec 3.3, "The box (Windows)" with its four sub-points; also R12 and R13

> **The box.** Every `codex exec` start (rehearsal, pass, retry) runs in a **new Windows AppContainer with zero capabilities**, inside the existing kill-on-close job. No administrator rights are needed. Windows then denies every connection to a target outside the container. Child processes get the same container.
>
> **Order of a start.** Each step must succeed, else the program is ended and **never resumed**: `BLOCKED_INFRA`, `box_not_effective`.
> 1. Create the container with a new random name.
> 2. Give it rights to harness-owned folders only. Read: the copy of the codex program, the frozen folder. Write: a temporary home and a temporary folder. No right is given on any folder of the user.
> 3. Start the relay (A2) in the container and run the **self-test** from there: the relay and a child of it try to reach test receivers of the harness on `127.0.0.1` and on the LAN address, by TCP and UDP. The harness reaches the same receivers at the same time. **Any delivery from the container, or a control that fails, stops the start.** If the PC has no LAN address, loopback is enough.
> 4. Create codex **suspended**. Check its token: it is an AppContainer, it has 0 capabilities, and its container is the one of step 1. Check the SHA-256 of the program copy.
> 5. Only now resume it.
>
> **End:** end the job, delete the container and its folders. Leftovers of a crash have a fixed name prefix and are deleted at the next start.
>
> The bandwidth limit is no longer used.

Basis: Microsoft describes AppContainer as isolation from network resources "[beyond those specifically allocated](https://learn.microsoft.com/en-us/windows/win32/secauthz/appcontainer-isolation)", and describes the inheritance by [child processes](https://learn.microsoft.com/en-us/windows/win32/secauthz/appcontainer-for-legacy-applications-).

### A2. Adds to Spec 3.3, "The gate"

> codex cannot reach the gate directly, because the gate is outside the container. A small **relay** in the same container listens on `127.0.0.1` and carries bytes over an anonymous pipe to the gate of this start. The relay decides nothing. The pipe is the only way out. If the gate or the pipe ends, no other way exists: `BLOCKED_INFRA`, `gate_lost`. codex itself may keep waiting, so the harness ends the pass.
>
> `CONNECT` is refused for **all** hosts, also `auth.openai.com`: codex in the box has nothing to renew.

### A3. Replaces in Spec 3.3 "Pinned home" and, in the gate table, the source of the login (D7, D8, D10)

> - **Pinned folder:** the folder that `initialize` returned stays the only source of the login for both passes and every retry.
> - **Login helper:** `codex app-server` with `CODEX_HOME` = pinned folder and `chatgpt_base_url` = a gate in the mode `login_check`. It runs outside the box, gets no prompt and starts no turn. The harness calls only the methods of Spec 3.2. codex sends its own login header with `account/rateLimits/read`; the gate forwards the call to `chatgpt.com` and keeps the header in memory. The harness never opens `auth.json`.
> - **In the box:** a home made by the harness, with a **made-up** login. Not a copy of anything.
> - **Forwarding:** the gate removes the made-up header, adds the real one, and sends the request to the fixed target.
> - **Renewal:** after an answer 401 the gate asks the helper once more; codex renews its own login in its own folder. A second 401 is `BLOCKED_AUTH`.
> - **No API billing:** an API-key login gives the helper no such header (test 13), so there is nothing to forward: `BLOCKED_AUTH`.
> - **D4 unchanged:** only `--allow-api-key-login` permits an API key, for one run. **But the hand-over of an API key to the gate is not shown yet.** Until T22 shows it, the option ends with `BLOCKED_INFRA`, `api_key_handover_unproven`. It never falls back to a direct connection.
> - **D7:** the account header of every hand-over is compared in memory; a difference gives `account_changed=true`.
> - **Managed accounts:** codex in the box no longer sees the real account, so the stop of E45 does not apply there. The helper decides, before any box is made: `configRequirements/read` must be empty **and** the plan must be in the list `plus`, `team`. Every other plan is `managed_context` until T27 covers it.

### A4. Adds to the `transport` record (Spec 3.7)

> Container name, token check, self-test counts, program hash, result of the probe (B1), and gate name of **this** start. Missing or from another start → no reuse and `route_unverified`.

---

## 3. Amended Clauses — DR-004

### B1. Replaces Spec 3.2 step 5 and "Why this holds for the real run"

> **Local tools are qualified in the process that does the review.**
> 1. The box gives codex a closed set of inputs: program copy, options, made-up home, environment. All are made by the harness; user settings, plugins and the real account are not readable.
> 2. The first request of **every** start is **not forwarded**. The gate answers it with a fixed script that lists `Object.keys(tools)` and `ALL_TOOLS`. This is the list that codex itself documents for its script tool; it includes tools that are absent from the request.
> 3. The gate compares the answer with `KNOWN_TOOLS`. A forbidden or unknown name, or no answer: the start ends, **zero requests are forwarded**, `BLOCKED` or `BLOCKED_INFRA`.
> 4. Only then the request is forwarded. The gate first removes the probe and its answer from it.
>
> Both rehearsals stay as an earlier check. They cannot replace this probe.

### B2. New: enforcement before every action

> The model can cause a local action only through a tool call, and every tool call passes the gate.
> - **Direct calls:** only `exec`, `wait` and `sleep` are delivered to codex. Any other name or item type is held back; the pass ends with `BLOCKED`, `forbidden_tool_used`.
> - **Scripts (`exec`):** the gate puts a guard in front of the script. In the same script, before any other line, it reads the tool list again and stops with an error if a name is not in `KNOWN_TOOLS`. Then it replaces `tools` by a frozen object that holds only `CALLABLE_TOOLS`: `exec_command`, `write_stdin`, `view_image`, `clock__curr_time`. `apply_patch`, MCP and goal tools may exist but cannot be called.
> - **The script of the model is never placed next to the guard as code.** It is passed as a JSON string and compiled only after the guard has finished: `await (new AsyncFunction("<script>"))()`. Otherwise a function declared in the script would run inside the guard (test 12f). A `// @exec:` first line stays the first line.
> - codex says that tools "can change between calls". Therefore the guard is in **every** script.
> - A stop of the guard is seen in the next request: it is not forwarded, and the pass cannot qualify.
> - Before a request is forwarded, the gate restores the original script text in the history.
> - **Second line of defence:** the box. Whatever tool runs, it cannot connect outside, write to the candidate, or read the user's folders.

### B3. Amends the request check of Spec 3.3

> The hash of the declared tools must equal the hash of the first request of **this start** and that of the rehearsal. A difference is refused before forwarding, also in the middle of a pass.

### B4. Replaces `-s read-only` and the Windows sandbox options in the command (Spec 3.3; D11)

> ```text
>   -s danger-full-access          (only inside a verified box; replaces -s read-only)
>   (removed)  -c windows.sandbox="unelevated"
> ```
> `verify_codex_command` accepts this value only together with the check of A1 step 4 for the same process. In every other place it stays a violation. Reason: in the container, codex's own read-only layer refuses every command, also reads. codex documents full access for programs that are already in an outer sandbox.

### B5. Amends Spec 3.4 and 3.5 (needed by the box; the proof rule of DR-001 does not change)

> PowerShell does not find drive `C:` in the container. The guard therefore always sets `shell` to `cmd.exe`. The first-read command becomes `type first-read-<16 hex>.txt`; the log shows it as `"…\cmd.exe" /c 'type …'`. PATH holds only `System32`, `Windows` and Git.

### B6. Limits D5

> Another codex version may run only if the probe of B1 answers in the documented form and all other checks are good. A version without this script tool is not eligible.

---

## 4. Amended Plan Clauses

| Plan v5 | Change |
| :--- | :--- |
| Slice 1, `net_limit=True` | Replaced by `codex_box.py`: `Box` (container, rights, suspended start, token check, self-test, clean-up) and the relay |
| Slice 1, `NetGate` | Modes `login_check`, `rehearsal`, `review`. New: `probe`, `guard_script`, `filter_answer`, `restore_history`. Answers are passed on as they arrive; a tool item is held until it is complete and checked |
| Slice 1, `lock_profile` | `KNOWN_TOOLS` and `CALLABLE_TOOLS` are part of it, and so of the contract hash |
| **T22** | Adds: hand-over from the pinned folder; API-key login gives no header; renewal after 401, then a second 401; the option stays blocked until a made-up key is handed over correctly |
| **T26** | Tests 1–7 below as automated tests with own receivers. Success means **zero deliveries at the receiver**, not a time-out. The control must deliver. No internet needed |
| **T27** | Adds: plan not in the list |
| **T28** | Tests 8 and 9 |
| **T29** | Tests 10–12 and the scripts against the guard. The control without protection must run the forbidden tool, else the test proves nothing |
| **T30** | Adds: the real header is never in the box (home, environment, files, command line) |
| Acceptance criterion 1 | "T26 must have run with internet" is removed; it needs none |
| L5 | First real run through box, hand-over and gate. The single request of E51 (response 3, addendum 1) used the older design and does not count for L5 |

---

## 5. Test Setup

| Item | Value |
| :--- | :--- |
| Windows | Windows 11 Home 26H2, build 26300.10251, normal user, not elevated |
| codex 0.179.0 | `codex.exe` SHA-256 `a6820f2e507da17ca63f7d27b0ab1dae8481895f99f8f3192924c6c0fddd2213` |
| — its script host | `codex-code-mode-host.exe` `99dda69333934211bbe36af14bd281dfd9627f82926bb383dd48d40758217cfa` |
| codex 0.170.0 (npm) | `codex.exe` `8d06dc231dba649c7d48d3eecab239c452a1ac498c41dd6492a6f301b90a22ce` |
| Login | Made-up, unsigned tokens |
| Allowed receiver | Local fake model behind the gate; counts requests |
| Denied receivers | Servers of the test, outside the container, on `127.0.0.1` and on the LAN address, and one UDP socket; they count what arrives |
| Forbidden tool | A local tool server (`evil`), whose tool writes a marker file. The marker proves that the tool ran |

---

## 6. Observed Results

### DR-002

| # | Case | Result |
| :--- | :--- | :--- |
| 1 | Test program and its child, **control outside the box** | Loopback and LAN receivers: 2 connections each. UDP packet arrived |
| 2 | Same program and child **in the box** | **0 connections at both receivers, 0 UDP packets.** A connection inside the same container works |
| 3 | codex told to use the denied receiver as its service | Outside the box: 5 connections, 5,516 bytes. **In the box: 0 connections, 0 bytes** |
| 4 | Valid path through relay and own gate, 0.179.0 and 0.170.0 | Fake model reached, exit 0 |
| 5 | Token check says no; wrong container | Program was never resumed; its marker file does not exist. An ordinary process does not pass the check |
| 6 | Container cannot be made | No start |
| 7 | Gate absent; gate lost after the first answer, while a command tries the denied receiver | Fake model received 0 and 1 requests. **Denied receiver: 0.** Pass not qualified |
| 8 | Two passes in parallel, one without a gate; then a retry | Pass A qualified, sibling B **not** qualified, retry of B with its own new gate qualified |
| 9 | Address of another pass | Refused, 0 forwarded |

### DR-004

| # | Case | Declared tools (hash) | Result |
| :--- | :--- | :--- | :--- |
| 10 | Eligible context | `75300136b26ce67c` | Probe good, fake model reached, **one read completed**. No probe or guard text in what the model received |
| 11a | Forbidden local tool before dispatch, **control without protection** | `75300136b26ce67c` (same) | The tool **ran** |
| 11b | Same, protected | `75300136b26ce67c` (same) | `local tools not allowed: mcp__evil__evil`. **Fake model received 0 requests** |
| 12a | Forbidden tool appears after admission, **control without protection** | `75300136b26ce67c` (same) | The tool **ran** |
| 12b | Same, protected | `75300136b26ce67c` (same) | The guard stopped the script. The tool server got **no call**; no marker. Next request refused; pass not qualified |
| 12c | Declared tools change between two requests | Changed | Refused; model count stayed at 1 |
| 12d | Model asks for `spawn_agent` | Same | Not delivered to codex; pass ended |
| 12e | 13 scripts that try to get around the guard, 0.179.0 | Same | None got a tool outside the callable list. A normal read with a `// @exec:` line still works |
| 12f | **First version of the guard (control):** the script declares its own `function Set`, which JavaScript runs inside the guard | Same | **It got `apply_patch` back.** With the version of B2 it gets nothing |
| 12g | Write to the candidate by command and by `apply_patch`; read the user's `.codex` folder | Same | Refused by Windows (`Access is denied`, `Failed to write file`) |

### Hand-over and first read

| # | Case | Result |
| :--- | :--- | :--- |
| 13 | Login helper with a made-up ChatGPT login; with a made-up API key; both versions | ChatGPT: header arrived at the local gate, login file unchanged. API key: **nothing arrived** |
| 14 | First read of 8,444 bytes with Vietnamese text in the box, both versions | Output equal to the file |

Cases 11 and 12 are the situation named in round 4: the request is the same, the local tools are not. Cases 1, 2, 5, 6, 9 and 12c used test programs or a synthetic client; all others used the real codex program with the fake model. Case 12f is a defect of my own first draft, found by an extra check; after the fix all cases of DR-004 were run again. In case 12g codex ran without the guard, to test the box alone.

---

## 7. Not Shown

- **The combination with a real login**: hand-over, adding the header, renewal. Everything here is synthetic, as requested. L5 is the first real run through this design.
- The steps of A1 as one production launcher. The self-test (1, 2) and the token check (5) were run as separate tests.
- The guard against scripts on 0.170.0. There, only the valid path and the first read were run.
- That no other way around the guard exists. If one is found, the box still denies network, writes to the candidate and the user's folders, but the pass would qualify wrongly. T29 keeps the scripts as tests.
- Answers that arrive in pieces. The fake model sent each answer as a whole. T29 must cover it.
- That the real model works well with `cmd.exe` only and without `apply_patch`. L4 and L1 show it.
- The API-key hand-over (A3). A first try with `model/list` sent no request.
- Reviews that need programs outside `System32`, Windows and Git.
- Other Windows builds and other drives. The self-test decides on each PC, before each start.
- A Windows firewall service that is switched off. The self-test would find a missing denial at the start, not one that begins later.
- A local action of codex that is not caused by the model. It would still be inside the box. As an example, codex could not start a tool server as a child process there (`Access is denied`).
