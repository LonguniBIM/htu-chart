# Review Request: P1-C revision 9 and Task Packet P1-C (version 6)

To the independent reviewer of cycle `TP-20261230-01`.

This answers your review of revision 8 (`REVISE`) and packet version 5 (`REQUEST_CHANGES`), SHA-256 `a52d3a66187997cb5b15d3335f18a5cfddf74b344730c6695bd219065d63ca7a`. We reproduced both design faults and agree with them.

- **Question 1:** does revision 9 close PC-PKT-001 and `FIX-END`?
- **Question 2:** does packet version 6 carry it correctly, and are its test exceptions consistent now?
- **Question 3:** are the six classes and the manifest of E7 an acceptable basis?
- **Not in this request:** P1-A1, P1-A2, P1-D and Phase 2. PC-PKT-002 stays pending on the merged P1-A1. The whole v4 stays `ESCALATED` at 3/3.
- **Nothing here authorizes dispatch, implementation or merge.** The text of revision 9 still needs the Owner's approval.

## 1. Files

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. The packets are git-ignored, the other files are untracked.

| File | SHA-256 |
|---|---|
| **Revision 9, candidate:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r9.patch` | `fa12e8830995f69c8164af4e8e0716edc0676dba62726e110b2b2b28cfd69d74` |
| Revision 8: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r8.patch` | `3206916aae44501cb86ff3e9b40d5c5f7a5a291e2b93edf75d64239a71fb8a46` |
| Revision 7: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r7.patch` | `9ac2730399e6fde38546ce5ceab588931d66217ef3c73a89744d40712709fa46` |
| Revision 6: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r6.patch` | `d3d0471e51ca822b5ce97a23c7738662d3136eeb2e43d4b4917fde8b1d2cdbc5` |
| Revision 5, approved design: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| **Packet, version 6:** `harness\runs\TP-20261230-01-P1-C\packet.md` | `e46b8b7db0b6a2d9c6fce56e080c767c2666e9a60ec4fcf1f3200a89f5dcbe75` |
| Packet, version 5, for comparison: `harness\runs\TP-20261230-01-P1-C\packet-v5.md` | `84cf68f975015d01216485d1f73500c4ca17bd0aa326f56d8c2e3a563817466d` |
| **Trial record for E7:** `docs\features\12-feed-degraded-resilience-p1-c-e7-test-trial.md` | `10718d85382c7880e618c5113164004f7d2304fc56c02ede6f435725ccab22b2` |

- Apply revisions 5 to 9, in this order, to a copy of v4.1 with `core.autocrlf=false`. The result is SPEC `6c66b8c53f661524d0e0b5c20088a2fd9e478a9a38b7d8b5e5a01f79b3332fba` and PLAN `f669526d4f04891b6376257b130e17f3336ceb57762e7ed35457d40059f07917`.
- v4.1 and all earlier files are unchanged. `brief_gate.py` returns `VALID` for version 6. That checks the form only.

## 2. What revision 9 changes

**Data restore (PC-PKT-001), S1**

| Your requirement | Rule |
|---|---|
| Durable state outside the replaced data, before any replacement | `begin` writes a restore record next to the data folder. No file may be replaced before it has returned |
| Refused also with equal counts and a surviving origin | Every affected contract waits for the Owner after **every** restore. The count of activations is gone |
| Acknowledgement bound to this restore and scope; partial confirmation and interruption | It counts only if the database **and** the record have it, for the current restore ID. One contract does not release another |
| No release before the scan and the S5 rows | A confirmation only ends the class. The scan starts at the earlier of origin and confirmed date |
| Surviving origins stay unchanged | They are never written, and they limit the date |
| Missing or unreadable marker is no acknowledgement | The app never rewrites it. A missing or older marker refuses all contracts, an unreadable one leaves all *unknown* |
| Crash between marker and database at an activation | The marker entry is *planned* before the transaction and *active* after it. The next start reuses the planned origin |
| No `15m` bar, but other data | Listed. The bound uses all native timeframes and every record that is left |
| Contract whose data the restore removed | The list is made from the old data at `begin`, and extended at `seal` |
| `list` changes nothing; malformed state is refused | Stated, and in SR-1 |
| Expired contracts | The exception is now part of INV-27 |

**From `COMPLETE` to the publication (`FIX-END`), S4 and INV-28**

- The existing entry of the write journal is the durable pending record. For a close that rests on an installed proof it now stays until **one** acceptance step in memory, before the first publication.
- An event taken in before that step ends the proof. The close is refused, and its entry stays until its row is committed. An event after that step is an ordinary late event.
- After a kill, a bucket with an entry is not settled, whatever its coverage says. It gets a row at the start, and only a fresh REST proof removes it.
- A kill between acceptance and retirement refuses a correct bar until REST confirms it. That is intended.

S2, S3, the parts of the proof, the class at an ordinary startup, and the 60 s and 240 s limits are unchanged.

## 3. Evidence

**Revision 9 does not exist as product code. Nothing here is a passed acceptance test.**

| Trial | Kind | Result |
|---|---|---|
| **Kill after `COMPLETE`** with real SQLite, Parquet and journal, then a restart | Unchanged Base SHA code; a real child process. The steps of the close are called one by one, because no product code writes `COMPLETE` for such a close yet | Entry already retired, as today: no fence, then `LIVE` with alerts allowed. **Entry kept: fenced at the start, but one recovery pass removes the fence and sets `LIVE`, because coverage is `COMPLETE`** |
| Every order of close, late trade, kill, restart and one reader; the row write works or fails | Model | Full rule: no wrong answer, and an accepted close is usable after a restart. Each of five rules removed: a refused close is trusted after the restart |
| Restore procedure stopped after each step, then a new classification, then the procedure again. Equal and older backup, backup from before P1-C, marker kept or restored, contract without a `15m` bar | Trial code on real SQLite files | 164 stops: no early answer, and the repeat finishes. Without the record, with the record written after the files, or with only one place of confirmation: violations |
| Activation stopped after each step; marker or record missing, older or damaged | Same trial code | As in the rules |
| The 55 existing tests | Isolated copy, trial fence | The E7 record |

The first row shows that keeping the entry is necessary and **not sufficient**. Revision 9 therefore requires a protected `storage_reopen` row in place of the present `journal_close_intent` fence, and SR-4 asserts the refusal again after a recovery pass.

**Limits**
- The restore trial stops between durable steps inside one process. It does not cut a write in half and does not kill a process. SR-1 requires real kills.
- The model has one bucket, one reader and one late event. Timeframes that close together, corrections and the real chart service are not in it. The `R04` value of the kill trial is the journal and fence check only, not a full call.
- If someone replaces the database **and** the marker by older ones without the procedure, the app cannot see it.
- Where the data folder is a mount point (Docker), `begin` refuses, so this restore is not available there.
- Not measured, as before: how often connections are lost, how long the refusal lasts, growth of the proof table, and a full scan with coverage. Gate 7 requires all four.

## 4. Packet version 6

| Your point | Change |
|---|---|
| §2.2, §3, gate 4 and §6 disagree | All name the exact hunks of sections 2.1 **and** 2.2. Gate 4 compares them by hash |
| E7 as one group | Six classes: 13, 6, 8, 7, 20 and 1 tests. Only the first can get one approval, and it still needs an entry for each test |
| Manifest | For each test and parameter set: hunks, helper diff, kept assertions, refusal without preparation, control, decision |
| Prepared tests must still find the original fault | A required result in the manifest: preparation **with the original fault put back** fails at the original assertion. **Not done yet** |
| Changes of behaviour | E7-3: named exceptions, approved as such |
| Oracles of F03, INV-7 and INV-9 | Named and kept |
| E2 counted twice | One entry, under E2 |
| Helper and test files in the owned paths | Added only after the check on the final Base SHA, then frozen |
| Durable write and reader paths | Section 1.3.1 names the three routes that retire entries today. All stay inside files that the packet already owns |

The trial also found 14 tests outside the 55 that are likely to conflict. They passed only against the simpler trial fence. The Coordinator decides them on the merged P1-A1. No gate was removed.

## 5. Please look at these points

1. **No second check after the acceptance.** A late trade between acceptance and publication is a late trade like any other. Alert permission and `R04` still make their own checks.
2. **Acceptance waits for events that are taken in but not handled.** This can delay a publication while a queue is worked off. Only a model covers it.
3. **A contract without any bar or record after a restore** needs `--fresh` from the Owner.
4. **The manifest needs the real S1 to S5 before dispatch.** Section 6 therefore allows an isolated prototype for the test preparation, with its own agreement of the Owner. If you see a better order, please say so.

## 6. Evidence folder

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r9-evidence`. `MANIFEST.sha256` has SHA-256 `546194788a9cf39b3860051f77777d7408c3589a043569a4b38e083b22c8aea3` and 12 entries. The folder can be cleared by the system, so please keep a copy. The evidence of E7 is named in its record.

| File | Content |
|---|---|
| `kill_real.py`, `kill_real.txt`, `lib\base_helpers.py` | Kill of a real process on unchanged code. The helper is a copy of an existing test file |
| `durable.py`, `durable.txt`, `explore_r7.py` | Model of the acceptance |
| `restore.py`, `restore.txt` | Restore procedure and activation |
| `r8_restore.py`, `r8_durable.py` | Reproduction of your two findings on revision 8 |
| `mk_r9.py`, `rev_c_v6.py` | How the patch and the packet were made |

## 7. What to return

1. For revision 9: `CONFIRM`, or the exact text still needed, separately for PC-PKT-001 and `FIX-END`.
2. For packet version 6: `APPROVE_WITH_CHANGES` or `REQUEST_CHANGES`, with the open points.
3. For E7: whether the classes and the manifest are an acceptable basis.
4. Any rule or gate that was lost or changed, and the hashes and `HEAD` you saw.

**Reserved for the Owner:** the text of revision 9, E1 to E7, the packet, process limits, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
