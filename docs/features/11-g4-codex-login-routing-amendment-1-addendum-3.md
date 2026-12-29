# G4 Codex Login Routing — Amendment 1, Addendum 3 (DR-002 and DR-004)

- **Task:** `TP-20261229-02`
- **Review state:** `ESCALATED`. This is evidence only and does not open a review round.
- **Amends:** Addendum 2 `ccbf93dafff96278784a35bb21296fe53b724576205901c96894d85d79e9dc13`. Addendum 2, Addendum 1 and Amendment 1 are not changed.
- **Evidence:** `11-g4-codex-login-routing-amendment-1-addendum-3-evidence/`
- No harness code was changed. Synthetic credentials and local receivers only; no real account, provider or model call.

---

## 1. Result

Both checks are in the fixture. **All 20 results of the new cases are as expected** (10 cases on codex 0.179.0 and 0.170.0). All 42 cases of Addendum 2 were run again with their old expectations: 84 of 84, with the same counts, stop reasons and qualification. **No case was skipped.**

Both findings of the request were right:

- Addendum 2 compared the two process counts only inside a test case. A pass with an incomplete scan could qualify.
- Addendum 2 wrote the rehearsal record before the clean-up. It did not check the hash value, and the gate used the hash of the first request when it had no expected one.

---

## 2. Amended Clauses

### U1. Replaces T2 (DR-002)

> While a launch runs, the harness reads the command line of every process of the job from Windows, until the job has ended. This holds for **every** rehearsal and pass, not only for tests.
>
> **Coverage is a condition of qualification.** The number of readable command lines must equal the number of processes that Windows counted for the job. If one process was missed, or its command line could not be read, the launch cannot qualify: `BLOCKED_INFRA`, `command_line_scan_incomplete: <scanned> of <started>`. This holds also with zero matches and exit code 0. A rehearsal with an incomplete scan publishes no record.
>
> Every command line is scanned for all logins of the launch, before and after a renewal. A match gives `credential_exposed`; this reason goes before an incomplete scan. In the tests with a marked login, the files, environment, output and launch record are scanned too. The record keeps the counts, and command lines only with the login removed.

### U2. Replaces T4 (DR-004)

> **Rehearsal**
> 1. At its start, a rehearsal deletes an older record at its path.
> 2. The captured hash stays in memory. The record is published **last, in one step**: after the end of the job, a complete command-line scan, a successful clean-up, and no direct traffic. If one of these is not good, there is no record.
>
> **Pass**
> 3. Before the login helper, the box and the reviewer are started, the pass reads and checks the record: `complete` is true; launch ID, program hash and **hash of the declared tools** are present and have the exact form; the local tools are a non-empty part of `KNOWN_TOOLS`; the program is the one of this pass.
> 4. No record: `BLOCKED_INFRA`, `no rehearsal record`. A field that is missing, empty or invalid: `BLOCKED_INFRA`, `rehearsal_record_invalid: <field>`. In both cases no reviewer process is created and nothing is forwarded.
>
> **Gate**
> 5. The gate gets the expected hash when it is made. **It never takes it from a request.** Without an expected hash it refuses the first request: `no expected hash`. It compares every request, starting with the first, before the probe and before any forwarding.

### U3. Fixture

`fixture.diff` holds the exact changes against the fixture of Addendum 2. The functions and expectations of the old cases are not changed. Because of U2, their passes now also use a record: `cases.py` first runs one rehearsal for codex and one for the small test reviewer, for each version. This replaces the limit "Old cases still take the hash from their first request" of Addendum 2.

---

## 3. Command

In the evidence folder:

```powershell
python -B fixture\cases.py --out run
```

Only the new cases:

```powershell
python -B fixture\cases.py --only G --out run-new
```

The run for this evidence used `--jobs 9`: 136 seconds, Windows 10.0.26300.10251, not elevated. Program and script-host hashes are in `run/results.json`; they are the same as before.

---

## 4. Results

Both versions gave the same values. Raw logs: `run/logs/<case>_<version>.log`. One row for each version is in `run/results-new.md`.

### DR-002

Each case: first 401, one renewal, then a command that starts a child. The fault hits this child, after the renewal.

| Case | Processes started | Command lines scanned | Credential matches | Reviewer exit | Decision |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **G1a** Child is missed | 15 | **14** | 0 | 0 | **Not qualified**: `command_line_scan_incomplete: 14 of 15` |
| **G1b** Command line of the child is unreadable | 15 | **14** | 0 | 0 | **Not qualified**: `command_line_scan_incomplete: 14 of 15` |
| **G1c** Control, no fault | 15 | 15 | 0 | 0 | **Qualified** |

In the whole run, all 22 qualified passes had complete coverage. Only G1a and G1b had an incomplete one.

### DR-004

| Case | Rehearsal clean-up | Record | Reviewer of the pass created | Forwarded | Decision |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **G2a** Clean-up of the rehearsal fails after the hash was captured | **Failed**: folder not removed | Not published; the older valid record at the path is gone. Pass: `no rehearsal record` | **No** | **0** | **Not qualified** |
| **G2b** Record is valid except for an **empty** hash | – | Refused: `rehearsal_record_invalid: declared_tools` | **No** | **0** | **Not qualified** |
| **G2c** Hash is missing | – | Refused, same reason | **No** | **0** | **Not qualified** |
| **G2d** Hash is invalid (`not-a-hash`) | – | Refused, same reason | **No** | **0** | **Not qualified** |
| **G2e** Control: good clean-up, matching hash | Good | Published and valid | Yes | 2 | **Qualified** |
| **G2f** Gate alone, without an expected hash | – | – | No | **0** | Refused: `no expected hash`; the gate did not take the hash of the request |
| **G3** Rehearsal of the small test reviewer | Good | Published | – | 0 | A rehearsal never qualifies |

In G2a the rehearsal itself forwarded nothing either. "–" means that the case has no rehearsal launch of its own: G2b–G2d change a copy of a good record.

---

## 5. Limits

- **Injected faults.** In G1 the test drops one command line that it did read. In G2a the test holds a file open in the folder of the box, so Windows really refuses to remove it.
- **Short processes.** The harness looks at the job every few milliseconds. A process that ends sooner is not read. This can stop a good pass, but it cannot let an incomplete one qualify. It did not happen in this run.
- **Length of the hash.** The fixture uses the first 16 hex digits of a SHA-256. Production must use all 64.
- **Not tested:** the same as before, above all a real login, provider or model, and the hand-over of an API key.
