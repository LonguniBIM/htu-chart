# G4 Codex Login Routing — Amendment 1, Addendum 1 (DR-002 and DR-004)

- **Task:** `TP-20261229-02`
- **Answers:** Planner request "minimum supplement to Amendment 1"
- **Adds to:** Amendment 1 `1feb09566f25fc30cb6306629a2edd57a9f79ba7cef4c1c8c382250b9f684acb`, Spec v6 `979fd1f0…a767c`, Plan v5 `e93fc7ba…0added`. These files are **not changed**. Where the texts differ, this addendum applies.
- **Evidence:** `11-g4-codex-login-routing-amendment-1-addendum-1-evidence/` (runnable fixture, results)
- **Status:** `READY_FOR_REVIEW`. No harness code was changed.

---

## 1. Result

| Finding | Shown now |
| :--- | :--- |
| DR-002 | One launcher runs the whole chain: login helper, container, self-test, suspended reviewer, checks on that process, resume, gate, end of the tree, clean-up |
| DR-004 | The script gets its tools as two function arguments. A tool call in fragments is held until it is complete and checked |

**28 cases on each of codex 0.179.0 and 0.170.0: all 56 results as expected.** All negative cases ran on both versions.

---

## 2. Amended Clauses

### S1. Replaces A1 step 4 and 5

> 4. Create codex **suspended**, in the job. Then read these facts **through the handle of this process**: it is an AppContainer; it has 0 capabilities; its container SID is the SID of the self-test in step 3; it is in the job; its image is the program copy, and the SHA-256 of that file is the expected one; its user CPU time is 0, so it has not run.
> 5. If all facts are good, resume **the same handle**. Between the check and the resume, only the prompt is written to its input pipe. If one fact is not good or cannot be read, end the job without a resume: `BLOCKED_INFRA`, `box_not_effective`.

### S2. Adds to A2

> If the gate or the relay is lost, the harness ends the **job**, not only codex, and waits until the job has no running process. The pass is `BLOCKED_INFRA`, `gate_lost`, and cannot qualify.

### S3. Replaces the "Renewal" point of A3

> **Renewal:** at most **one** for each pass. On the first 401 the gate calls `account/read` with `refreshToken: true` on the login helper; codex itself renews in its pinned folder. The gate takes the new header from the helper and sends the same request once more. A 401 for that request, or any later 401 in the pass, ends the pass: `BLOCKED_AUTH`.

The API-key point of A3 stays: `--allow-api-key-login` ends with `BLOCKED_INFRA`, `api_key_handover_unproven`, before a box or a reviewer exists. A synthetic key hand-over was **not** shown.

### S4. Replaces the "Scripts" points of B2

> The gate replaces the script of the model by this text:
>
> ```text
> <"// @exec:" line of the script, if there is one>
> { guard }
> await new AsyncFunction("tools", "ALL_TOOLS", "<script as a JSON string>")(approvedTools, approvedList);
> ```
>
> 1. **Guard.** It reads `Object.keys(tools)` and `ALL_TOOLS`. If a name is not in `KNOWN_TOOLS`, it throws; the script is never compiled.
> 2. **Approved objects.** It makes a new frozen object without a prototype that holds only `CALLABLE_TOOLS`. `exec_command` is a wrapper: it always sets `shell` to `cmd.exe` and passes only `cmd`, `workdir`, `yield_time_ms` and `max_output_tokens`. `approvedList` is a frozen list of the same tools with name and description, no functions.
> 3. **Global names.** `globalThis.tools` and `globalThis.ALL_TOOLS` are replaced by the same two objects, read-only and not configurable.
> 4. **Script.** Until this point the script is only data. It is then compiled in strict mode as an `AsyncFunction` with two parameters.
>
> **Why the script cannot reach the original object:** a function made by this constructor [sees only global names and its own parameters](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/AsyncFunction/AsyncFunction), not the local names around it. Both parameters and both global names are the approved objects. The original object stays only in local names of the guard. A function declared in the script belongs to the new function, so it cannot run inside the guard.

`AsyncFunction` is not a global name; the guard takes it from `Object.getPrototypeOf(async function(){}).constructor`.

### S5. New in B2: answers in fragments

> - The gate reads the answer event by event. Text and reasoning pass at once.
> - **Every event of a tool item is held:** start, fragments, end of the fragments. codex sees nothing of it.
> - When the item is complete, the gate checks type, name and namespace, and that the joined fragments equal the complete item. Then it adds the guard and delivers **one** complete item.
> - Not delivered, and the pass ends: a forbidden name, a difference, a fragment without an item, an unknown event type, or an answer that ends before the item or the answer is complete.
> - A pass qualifies only if every delivered tool call has its result in a later request.

### S6. Replaces B6

> **Qualified scope** for DR-002 and DR-004: Windows, codex **0.179.0** and **0.170.0** with the program and script-host hashes of section 3. For another version or hash, D5 of the Human still applies: it runs only with `tested_version=false` and with all checks of this addendum. It is not claimed as supported. To add it to the scope, all cases of the fixture must be good for it.

`KNOWN_TOOLS` in the fixture: `apply_patch`, `clock__curr_time`, `exec_command`, `list_mcp_resource_templates`, `list_mcp_resources`, `message_user__request_user_input`, `read_mcp_resource`, `view_image`, `write_stdin`.

### S7. Plan v5

> T22, T26, T28 and T29 take over the cases of this fixture: D5–D7 → T22; D1–D4 → T26; C1–C3 → T28; C4–C9 → T29. The controls (names with `c`) are part of the tests.

---

## 3. Environment

| Item | Value |
| :--- | :--- |
| Windows | Windows 11 Home 26H2, 10.0.26300.10251, not elevated; Python 3.14.3 |
| 0.179.0 `codex.exe` | `a6820f2e507da17ca63f7d27b0ab1dae8481895f99f8f3192924c6c0fddd2213` |
| 0.179.0 `codex-code-mode-host.exe` | `99dda69333934211bbe36af14bd281dfd9627f82926bb383dd48d40758217cfa` |
| 0.179.0 `codex-exec-server.exe` | `f49f18f1784abddfa10c6c7b1948abf11dd6e1c6e777188ca91fb65af284d28f` |
| 0.170.0 `codex.exe` | `8d06dc231dba649c7d48d3eecab239c452a1ac498c41dd6492a6f301b90a22ce` |
| 0.170.0 `codex-code-mode-host.exe` | `4dd22666894cbad119023ed64c973105050146f59847bacb8094dfe456efbb62` |

```powershell
python -B fixture\cases.py --out run
```

---

## 4. Results

The counts are the same for both versions, except where a cell gives two values. "Denied" = deliveries at the denied receiver, without those of the control. "Model" = requests at the fake model. The full table is `run/results.md`.

### DR-002

| Case | Denied TCP / UDP | Model | Reviewer resumed | Qualified | Result |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **D1** Valid launch. codex itself (its telemetry address), a command and the child of the command try the denied receiver | **0 / 0** | 4 | Yes | **Yes** | Read done; tree ended |
| **D1c** Same option and same test program **outside** the box | codex 6 (0.179.0) and 7 (0.170.0) TCP; program and child 4 / 2 | – | – | No | The attempts are real |
| **D2** Small test program as the reviewer; it and its child try TCP and UDP | **0 / 0** | 1 | Yes | Yes | |
| **D3a** Container cannot be made | 0 / 0 | 0 | **No** | No | No reviewer process was created |
| **D3b** Policy not in force in the self-test | 4 / 2, from the self-test | 0 | **No** | No | The self-test finds it; no reviewer process |
| **D3c** Reviewer in another container | 0 / 0 | 0 | **No** | No | Refused on its SID |
| **D3d** Reviewer with a network capability | 0 / 0 | 0 | **No** | No | Refused on its capability count |
| **D3e** Reviewer without a container | 0 / 0 | 0 | **No** | No | Refused |
| **D3f** Expected program hash is different | 0 / 0 | 0 | **No** | No | Refused |
| **D4** Gate stops while a command and its children try the denied receiver in a loop | **0 / 0** | 1 | Yes | **No** | 11 processes before, **0 after** |
| **D5** First 401 | 0 / 0 | 3 | Yes | Yes | **1** renewal; the request was sent again with the new login |
| **D6** Second 401 | 0 / 0 | 2 | Yes | **No** | **1** renewal, then `BLOCKED_AUTH` |
| **D7a, D7b** API key without and with the option | 0 / 0 | 0 | **No** | No | Blocked before a box exists |

In every launch with a self-test the control reached all denied receivers. In D3c–D3f the user CPU time was 0, the home of the box held only its first file, and no process was left.

**Marked login (D1, D5, D6):** found in 0 files of the container folder, and not in the command lines, the environment, the output of codex or the launch record. The scan did find the made-up login of the box, so it works. All requests at the fake model had the marked login.

**Clean-up:** container and folder removed in every launch; at the end 0 containers and no fixture folder left.

### DR-004

| Case | Model | Forbidden tool calls | Qualified | Result |
| :--- | :--- | :--- | :--- | :--- |
| **C1** Valid pass | 2 | – | **Yes** | One read done; no guard text reached the model |
| **C2** Forbidden tool before dispatch | **0** | **0** | No | `local tools not allowed`; declared tools have the same hash as in C1 |
| **C2c** Same, without protection | 2 | 1 | No | The tool ran |
| **C3** Forbidden tool after admission | 2 | **0** | No | The guard stopped the script |
| **C3c** Same, without protection | 3 | 1 | No | The tool ran |
| **C4** Tool call in fragments, for about 2.6 s, also cut inside characters | 2 | – | **Yes** | Nothing ran while it was incomplete; the action came after the last fragment |
| **C5** Fragments that never complete | 1 | – | No | Nothing delivered, nothing ran |
| **C6** Complete forbidden call in fragments | 1 | – | No | `forbidden_tool_used: spawn_agent`; not delivered |
| **C6b** Script in fragments that calls a late forbidden tool | 2 | **0** | No | The guard stopped the script |
| **C7** Item differs from its fragments | 1 | – | No | Not delivered |
| **C8** Declared tools change, real codex | 1 | – | No | Second request not forwarded |
| **C8b** Same, with the request fixture | 1 | – | No | Same |
| **C9** 14 scripts that look for another binding | 15 | – | Yes | None got an unapproved tool; 2 of them do not compile |
| **C9c** Same, without protection | 15 | – | No | 4 scripts got one |

---

## 5. Limits

- **Injected faults.** In D3b–D3f and D4 the fixture makes the fault itself. In C8 the gate adds a tool to the request that codex sent, because no natural way to change the declared tools was found.
- **Network policy.** A suspended process cannot test its own network. The self-test runs in the same container before it; D1 shows the result for the running reviewer. The UDP attempts come from commands, the test reviewer and their children, not from `codex.exe` itself.
- **Secret scan.** It reads the files at the end of the pass. A file that was deleted before, and process memory, are not covered. The real login is never sent into the container, so there is no known way in.
- **C9c.** Only 4 of the 14 scripts can show a difference without the guard; the others attack the guard itself. The expected number was corrected after the first run, from "at least 5" to these 4. The attack on the first guard has its control in Amendment 1, case 12f.
- **Earlier runs.** Failures in the runs before the final one came from the checks of the fixture (a shortened output, PowerShell in a control, a word in a syntax error). The gate, the guard and the box were not changed for them, except that a lost relay now has the reason `gate_lost`.

**Not tested:** a real login, provider or model (L5, L1, L4); hand-over of an API key; other codex versions; other Windows builds; Windows on ARM; a Windows firewall service that stops during a pass.
