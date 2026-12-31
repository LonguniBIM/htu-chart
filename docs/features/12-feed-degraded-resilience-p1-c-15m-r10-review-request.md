# Review Request: P1-C revision 10 and Task Packet P1-C (version 7)

To the independent reviewer of cycle `TP-20261230-01`.

This is the narrow delta you asked for in the review of revision 9 (`REVISE`) and packet version 6 (`REQUEST_CHANGES`), SHA-256 `9b236425b75220c502a7322c7b240e27440ad4821911aac8422cf318aa9e1229`. We reproduced all three findings and agree with them.

- **Question 1:** does revision 10 close PC-PKT-001 (corrections 1 and 2)?
- **Question 2:** does it close the rollback gate?
- **Question 3:** does packet version 7 carry both, and your points on E7, correctly?
- **Not in this request:** P1-A1, P1-A2, P1-D and Phase 2. PC-PKT-002 stays pending on the merged P1-A1. The whole v4 stays `ESCALATED` at 3/3.
- **Nothing here authorizes dispatch, implementation, a prototype or merge.** The text of revision 10 still needs the Owner's approval.

## 1. Files

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. The packets are git-ignored, the other files are untracked.

| File | SHA-256 |
|---|---|
| **Revision 10, candidate:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r10.patch` | `e60e4240d0b74f409945d1f0605848bf937b3021a962a94c766d12efbad2795b` |
| Revision 9: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r9.patch` | `fa12e8830995f69c8164af4e8e0716edc0676dba62726e110b2b2b28cfd69d74` |
| Revision 8: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r8.patch` | `3206916aae44501cb86ff3e9b40d5c5f7a5a291e2b93edf75d64239a71fb8a46` |
| Revision 7: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r7.patch` | `9ac2730399e6fde38546ce5ceab588931d66217ef3c73a89744d40712709fa46` |
| Revision 6: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r6.patch` | `d3d0471e51ca822b5ce97a23c7738662d3136eeb2e43d4b4917fde8b1d2cdbc5` |
| Revision 5, approved design: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| **Packet, version 7:** `harness\runs\TP-20261230-01-P1-C\packet.md` | `865380094ff1441f64f957042ac01f38a6130d345a9ac4e5872abd005d31f55a` |
| Packet, version 6, for comparison: `harness\runs\TP-20261230-01-P1-C\packet-v6.md` | `e46b8b7db0b6a2d9c6fce56e080c767c2666e9a60ec4fcf1f3200a89f5dcbe75` |
| Trial record for E7, unchanged: `docs\features\12-feed-degraded-resilience-p1-c-e7-test-trial.md` | `10718d85382c7880e618c5113164004f7d2304fc56c02ede6f435725ccab22b2` |

- Apply revisions 5 to 10, in this order, to a copy of v4.1 with `core.autocrlf=false`. The result is SPEC `8cc8978c621e86c2bb5d78e21bc4cd3a9fb2753f75621bd67f5ef98905be66ad` and PLAN `6f81282cfc079935fa9ef66e9ba1dc6528ca5183fc62207faf3ca71170db6e5a`.
- v4.1 and all earlier files are unchanged. `brief_gate.py` returns `VALID` for version 7. That checks the form only.

## 2. What revision 10 changes

| Your point | Rule |
|---|---|
| **Correction 1:** the restore record is lost while other evidence survives | The restore ID stands in **three places**: record, marker and database. `seal` writes it before anything can be confirmed, with one row for each affected key in the database. If all three have no ID, it is an ordinary startup. In every other case they must agree on the ID and on the list; otherwise every key is refused. This comes before the other classes and holds after `DONE` as well |
| Limit of what can be seen | Stated: a loss before `seal` that leaves no ID anywhere, and a replacement outside the procedure in which everything still agrees |
| Compare ID, key and date, not `DONE` | Rule for the class and for the rollback check |
| **Correction 2:** a marker entry that is there but wrong | `confirm --repair-marker`, named by the Owner. The valid origin of the database stays. The earlier value goes into the record before the marker changes |
| Earlier start from an earlier restore | It is taken over as a limit for the date, not as a permission. The rows in the database keep it as well |
| **Rollback:** durable intent | The check refuses while **any** finite journal entry is left, or if the journal cannot be read. It is read again directly before the commit. `unknown_floor` entries keep their protocol. After a crash the current build has to start once more and settle |
| Acceptance | Two conditions are now written down: waiting never blocks the event loop, and an acceptance never retires a joined entry or a hold of another close. The order of the steps is unchanged |

**One more change, found by our trial.** SPEC 10 let the Owner revert "knowingly with the listed contracts blocked". **That promise was wrong.** The old build removes a `storage_reopen` fence in one recovery pass if coverage is `COMPLETE`, and sets `LIVE`. The option is withdrawn; waiting and the data restore remain.

S2, S3, S5, the parts of the proof, the acceptance order, and the 60 s and 240 s limits are unchanged.

## 3. Evidence

**Revision 10 does not exist as product code. Nothing here is a passed acceptance test.**

| Trial | Kind | Result |
|---|---|---|
| Your findings on revision 9 | r9 trial code on real SQLite files | Record lost: the unconfirmed contract is used. Wrong marker entry: by the r9 text there is no way out. Second restore: the scan starts 20 days too late |
| Restore stopped after each step. Then nothing, or the record, marker or database is lost or replaced by an older one. Then the way out | Trial code on real SQLite files, 1,040 runs | Holds. 24 runs fall under the stated limit, before `seal` wrote an ID. In 16 more, only `begin` had run and the old data were still in place |
| The same without one rule | Same code | Without the three places, the marker repair or the earlier start: violations. **Without the comparison of the date: no violation,** because no case of the trial produces two different dates. SR-1 and T-12 require that case |
| Rollback check on the data of a killed process, before any new start | Real child process and unchanged Base SHA stores, trial check | 0 fences and 1 journal entry: refused with `1`. Damaged journal: `2` |
| Old build with a `storage_reopen` row and `COMPLETE` | Unchanged Base SHA code | The first recovery pass removes the row and allows alerts |

**A correction to our last request.** The r9 trial code repaired a wrong marker entry, but the r9 text did not say so. The trial passed for that reason and hid the fault. For r10 the trial follows the text step by step, with these differences: `--repair-marker` is always given, and dates are not checked against sessions.

**Limits**
- The trial stops between steps inside one process. It does not cut a write in half. SR-1 requires real kills and the real `ChartContextService`.
- In the rollback trial, the passing result `0` after settling comes from the old recovery, not from P1-C settlement. It only shows that the check can pass.
- `drop-state`, the second reading of the journal, joined entries and the waiting of the acceptance were not tried.
- Not measured, as before: how often connections are lost, how long the refusal lasts, growth of the proof table, and a full scan with coverage. Gate 7 requires them, and now also the wait of an acceptance.

## 4. Packet version 7

| Your point | Change |
|---|---|
| Rollback, section 1.6, T-12, gate 8 | `check` and `drop-state` take the data folder, so that database, journal, marker and record belong together. The snapshot after `COMPLETE` is the main case |
| Restore with a lost record | T-1, SR-1 and gate 8, with the real `R04` and a repeat |
| 14 and 9 further tests | One watch list, without duplicates. 6 of the 9 are in the 55 and 3 are in the 14, so 14 names are added and the inventory has 69 |
| Feasibility and validation | Section 6, step 5, separates them. The prototype needs its own authorization by the Owner, and the submitted trial does not count |
| Guidance for each class; another control where a missing bar means nothing | Section 2.2 |
| Store writers | One new entry, `_seal_scan_restore_sync` |

No gate was removed.

## 5. Please look at these points

1. **A lost place refuses every contract,** also those that were confirmed. We chose this over a guess about which ones are affected.
2. **The write lock of SQLite does not stop a running app from writing the journal.** The check relies on the stopped app, and the comparison of the bytes is a second barrier only.
3. **Is the withdrawal of the "knowingly blocked" revert complete?** We found that promise only in SPEC 10.

## 6. Evidence folder

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r10-evidence`. `MANIFEST.sha256` has SHA-256 `b8dd648bc6aab7e5c78e49142e723007192d92aaa2d3b2bad68533579eefb92c` and 16 entries. The folder can be cleared by the system, so please keep a copy.

| File | Content |
|---|---|
| `restore.py`, `restore.txt` | Restore rules of revision 10 |
| `rollback.py`, `kill_real.py`, `kill_real.txt`, `lib\base_helpers.py` | Rollback check and the old build, on real stores. The helper is a copy of an existing test file |
| `check_restore.py`, `check_restore.txt`, `r9_restore.py` | Reproduction of your findings on revision 9 |
| `mk_r10.py`, `rev_c_v7.py` | How the patch and the packet were made |

## 7. What to return

1. For revision 10: `CONFIRM`, or the exact text still needed, separately for PC-PKT-001 and the rollback gate.
2. For packet version 7: `APPROVE_WITH_CHANGES` or `REQUEST_CHANGES`, with the open points. Please separate what must change now from what waits for the merged P1-A1.
3. Any rule or gate that was lost or changed, and the hashes and `HEAD` you saw.

**Reserved for the Owner:** the text of revision 10, E1 to E7, the packet, a prototype, process limits, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
