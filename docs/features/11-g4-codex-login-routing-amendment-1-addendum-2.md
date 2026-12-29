# G4 Codex Login Routing — Amendment 1, Addendum 2 (DR-002 and DR-004)

- **Task:** `TP-20261229-02`
- **Review state:** `ESCALATED`. This is evidence for a file check. It does not open a review round; only Long can open one.
- **Baseline, not changed:** Amendment 1 `1feb09566f25fc30cb6306629a2edd57a9f79ba7cef4c1c8c382250b9f684acb`, Addendum 1 `6dd1b561c0204a8087ca3171c75835cf6bdd92396be34bd3d2decc85dd134c89`
- **Evidence:** `11-g4-codex-login-routing-amendment-1-addendum-2-evidence/`
- No harness code was changed. Made-up data only; no real account, service or model.

---

## 1. Result

14 new cases on codex 0.179.0 and 0.170.0: **28 of 28 as expected**. The 28 cases of Addendum 1 were run again without a change to them: **56 of 56**, with the same counts, stop reasons and qualification.

**What was missing in Addendum 1:**

| Gap | Before | Now |
| :--- | :--- | :--- |
| Direct traffic after the self-test | Recorded, but the launcher did not use it. Such a pass could qualify | Disqualifies |
| Processes left after the end | Recorded, but not used. Only the job was asked | Disqualifies; also looks outside the job |
| Clean-up | Ran after the decision | The decision comes after it |
| Command lines of children after a 401 | Not read in the renewal case | All are read and scanned; a hit disqualifies |
| Tool call without a result | A rule existed, but had no test | Tested; has its own stop reason |
| Rehearsal hash | The fixture took the hash from the first request of the same launch | Comes from the file of a separate launch |

---

## 2. Exact Changes

### T1. Adds to S1 and S2 (DR-002)

> - The denied receivers stay open during the whole pass, until after the clean-up. **Any delivery that is not from the control ends the pass** and disqualifies it: `BLOCKED_INFRA`, `direct_traffic`.
> - After the end of the job the harness checks two things: the job has no running process, **and** no process on the PC has a token with the SID of this container. The second check does not depend on the job. If one is left: `BLOCKED_INFRA`, `processes_left`.
> - A container or folder that cannot be removed also disqualifies the pass: `BLOCKED_INFRA`, `cleanup`.
> - **`qualified` is set last**, after the end of the tree, the clean-up and these checks. Before that, a good result is only provisional.

### T2. Adds to S3 (DR-002)

> While a pass runs, the harness reads the command line of every process of the job from Windows. In the tests with a marked login, the number of command lines must equal the number of processes that the job has started. Files, all command lines, environment, output and launch record are then scanned for both logins, the one before and the one after the renewal. A hit disqualifies the pass: `credential_exposed`. The record keeps command lines only with the login removed.

### T3. Replaces the last point of S5 (DR-004)

> The gate keeps the ID of each tool call that it delivered, until its result arrives in a later request. If the reviewer ends while an ID is open, also with exit code 0, the pass is disqualified: `unanswered_tool_call`.

### T4. Replaces B3 (DR-004)

> - A **rehearsal launch** with its own box, gate and process writes a record: launch ID, program hash, hash of the declared tools, local tools. It forwards nothing.
> - The pass takes the expected hash **only from this record**, never from its own first request. No record, or a record of another program: the pass stops before a reviewer exists.
> - The gate compares **every** request, starting with the first. If the first one differs, it is refused before the probe and before any forwarding: zero requests at the model.

### T5. Fixture

The exact code changes are in `fixture.diff`. In `cases.py` only new cases, the import line and the log output were added; the old cases are not changed.

Plan v5: E1–E3 go to T26 and T22; F1 to T29; F2 to T28.

---

## 3. Command

Run in the evidence folder:

```powershell
python -B fixture\cases.py --out run
```

Only the new cases:

```powershell
python -B fixture\cases.py --only E,F --out run-new
```

The run for this evidence used `--jobs 9` and took 117 seconds. Windows 10.0.26300.10251, not elevated, Python 3.14.3. The hashes of the programs and script hosts are the same as in Addendum 1 and are in `run/results.json`.

---

## 4. Results of the New Cases

Both versions gave the same values, except where two are given. Log of each case: `run/logs/<case>_<version>.log`.

### DR-002

| Case | Denied TCP / UDP | Model | Qualified | Stop reason or result |
| :--- | :--- | :--- | :--- | :--- |
| **E1a** One TCP connection at the denied receiver after a good self-test | **1** / 0 | 1 | **No** | `direct_traffic after the self-test` |
| **E1b** One UDP packet, same | 0 / **1** | 1 | **No** | `direct_traffic after the self-test` |
| **E2a** The job is not ended; codex ended with exit 0 | 0 / 0 | 2 | **No** | `processes_left in the job` (2) |
| **E2b** Job is empty, but a process of the container runs outside it; codex ended with exit 0 | 0 / 0 | 2 | **No** | `processes_left in the container` |
| **E3** First 401, then commands with children | 0 / 0 | 5 | **Yes** | 1 renewal. **17 processes started, 17 command lines scanned. 0 hits** in files, command lines, environment, output and record |
| **E3c** Control: the renewed login is put into the command line of a process in the job | 0 / 0 | 5 | **No** | `credential_exposed: in_command_line` (19 of 19 scanned) |

In E3 a harmless mark in the command of the model was found in 2 command lines (`cmd.exe` and the program that it started). The child of that program is in the list too. So the scan does see children. The full list is in the logs of E3.

### DR-004

| Case | Model | Qualified | Stop reason or result |
| :--- | :--- | :--- | :--- |
| **F1a** Test reviewer gets a tool call and ends with exit 0, no result | 1 | **No** | `unanswered_tool_call: 1` |
| **F1b** Real codex starts the call, then ends with exit 0, no result | 1 | **No** | `unanswered_tool_call: 1` |
| **F1c** Control: the same test reviewer returns the result | 2 | Yes | |
| **F2** Rehearsal launch | 0 | No | Writes the record |
| **F2a** Pass with that record | 2 | **Yes** | First request has the same hash; the launch IDs differ |
| **F2b** codex with other options, so that it declares other tools itself | **0** | **No** | `declared tools differ from the rehearsal` |
| **F2c** A tool is added to the first request | **0** | **No** | Same |
| **F2d** No record | **0** | **No** | `no rehearsal record`; no reviewer process |

| Declared tools (hash) | 0.179.0 | 0.170.0 |
| :--- | :--- | :--- |
| Rehearsal record, and F2a | `75300136b26ce67c` | `c3969fe7e67edf74` |
| F2b, first request | `6fa3e1d23129139e` | `7173c33d604aaf15` |
| F2c, first request | `0d1a997a404998eb` | `7bdabc27e49fde26` |

---

## 5. Limits

- **Injected faults.** The box stops real direct traffic, so in E1 the test sends it from outside the box. This tests the decision, not a break of the box. In E2 the test skips the end of the job, or starts the extra process itself. In F1b the test ends codex with exit code 0. F2b is real behaviour of codex.
- **Denied receiver.** It sees only traffic that is sent to it. A connection to another address is stopped by the container, but it would not be counted.
- **Command lines** are read every few milliseconds. A shorter process could be missed; the comparison of the two counts shows this.
- **Old cases** still take the hash from their first request, because they were to stay as they are. F2–F2d test the rule of T4.
- The field `command_lines_read` in the logs belongs to case D1. For E3 the values are under `processes`.
- **Not tested:** the same as in Addendum 1, above all a real login, service or model, and the hand-over of an API key.
