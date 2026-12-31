# Review Request: P1-C revision 11 and Task Packet P1-C (version 8)

To the independent reviewer of cycle `TP-20261230-01`.

This is the narrow delta from your review of revision 10 (`REVISE`) and packet version 7 (`REQUEST_CHANGES`), SHA-256 `68fe982791030c704d45c9a8a53ce516491ef19f2e8553f0be06842e9279ffcd`. We reproduced the finding and agree with it. The same fault also exists in three related histories (section 3).

- **Question 1:** does revision 11 close PC-PKT-001?
- **Question 2:** does packet version 8 carry it correctly, including the rollback check?
- **Not in this request:** the rollback gate and `FIX-END`, which you closed at the design level; P1-A1, P1-A2, P1-D and Phase 2. PC-PKT-002 stays pending on the merged P1-A1. The whole v4 stays `ESCALATED` at 3/3.
- **Nothing here authorizes dispatch, implementation, a prototype or merge.** The text of revision 11 still needs the Owner's approval.

## 1. Files

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. The packets are git-ignored, the other files are untracked.

| File | SHA-256 |
|---|---|
| **Revision 11, candidate:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r11.patch` | `35ed5901a7b5795f83ff11050b81a0a4c683245f55c91f8bdc624fa00ce73465` |
| Revision 10: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r10.patch` | `e60e4240d0b74f409945d1f0605848bf937b3021a962a94c766d12efbad2795b` |
| Revision 9: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r9.patch` | `fa12e8830995f69c8164af4e8e0716edc0676dba62726e110b2b2b28cfd69d74` |
| Revision 8: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r8.patch` | `3206916aae44501cb86ff3e9b40d5c5f7a5a291e2b93edf75d64239a71fb8a46` |
| Revision 7: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r7.patch` | `9ac2730399e6fde38546ce5ceab588931d66217ef3c73a89744d40712709fa46` |
| Revision 6: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r6.patch` | `d3d0471e51ca822b5ce97a23c7738662d3136eeb2e43d4b4917fde8b1d2cdbc5` |
| Revision 5, approved design: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| **Packet, version 8:** `harness\runs\TP-20261230-01-P1-C\packet.md` | `91d636a42fe3193701e38c379daefeaf550c0851856e0e5c0e410a14f87056c1` |
| Packet, version 7, for comparison: `harness\runs\TP-20261230-01-P1-C\packet-v7.md` | `865380094ff1441f64f957042ac01f38a6130d345a9ac4e5872abd005d31f55a` |
| Trial record for E7, unchanged: `docs\features\12-feed-degraded-resilience-p1-c-e7-test-trial.md` | `10718d85382c7880e618c5113164004f7d2304fc56c02ede6f435725ccab22b2` |

- Apply revisions 5 to 11, in this order, to a copy of v4.1 with `core.autocrlf=false`. The result is SPEC `7fe8bdd098f2aea125728f86216e32baf794c5f6d4e660cd5fa1876aa9935fd7` and PLAN `7416c53c49ca20b47cae42828dcc798bf09ac9b82c7170311b33ce245d074727`.
- v4.1 and all earlier files are unchanged. `brief_gate.py` returns `VALID` for version 8. That checks the form only.

## 2. What revision 11 changes

**A list that was rebuilt after a loss is never complete by itself.** Your text allows rows of `feed_scan_ack` to prove completeness if their ID is positively the relevant one. We found no safe way to prove that after the record is lost: marker and database can agree on the older ID. So the rule is stricter and simpler.

| Your point | Rule in S1 |
|---|---|
| Older, mismatched or incomplete rows are partial sources | Rows of `feed_scan_ack` only add keys and starts. They never close a list |
| Unite all keys, keep the earliest starts | `begin --found` unites record, marker, origins and all rows, also of older restores |
| Leave the list incomplete | It is always open after `begin --found`, and stays open through a kill, `seal`, confirmations and later restores. `begin` closes a list only from complete sources that agree |
| No absent key becomes new | While the list is open, every key that is not confirmed is refused, also one that no source shows |
| Resolve missing scope with the Owner | `confirm --add-key` names a missing contract. `confirm --no-other-keys` closes the list. `DONE` needs both a closed list and all confirmations |
| Resolve missing starts with the Owner | A start from an open list is uncertain. `confirm` refuses until the Owner states `--no-earlier-start` for this contract |
| A new ID does not imply completeness | Stated |
| Same predicate for the rollback | The check uses the same function as the class map, and an open list is a refusal with `1` |

An ordinary restore with complete sources does not change: its list is closed, and neither statement is needed.

## 3. Evidence

**Revision 11 does not exist as product code. Nothing here is a passed acceptance test.** All trials are model code on real SQLite files.

| Trial | Result |
|---|---|
| Your sequence, with the r10 rule | `LATE` becomes *new* after only `A` and `B` were confirmed |
| Record lost before `seal`, marker and database both say R1, r10 rule | The same fault |
| Record and marker lost, r10 rule | The same fault |
| A new restore on top of an open list, r10 rule | The same fault. The r10 text did not say that an open list stays open |
| Revision 11: stop after each step; loss or replacement of each place, also of record and marker together; three histories, with your backup taken after R1; then an Owner who confirms only what is shown; one more restore; then an Owner who knows the truth. Checked after each step of the way out | 1,944 runs, holds, and always a way out |
| The same without one rule: list open after a loss; open list stays open; statement about the start | Each one gives violations |

- **Outside the rule: 66 runs.** In 50, the record was lost or replaced before `seal`, and the places that were left agreed as if there had been no newer restore. This is the stated limit (1). In 16, only `begin` had run and no file was replaced yet.
- The main trial now contains the history you used: a backup taken after R1.

**Limits**
- The trial stops between steps inside one process. SR-1 requires real kills and the real `ChartContextService`.
- `--add-key` and `--no-other-keys` were stopped between their writes only for a reading of the class, not for a loss at that point. SR-1 has these kills.
- The comparison of different dates, `--fresh`, expired contracts and unreadable sources are not in the trial.
- **The Owner's statements cannot be checked by the app.** A wrong `--no-other-keys` or `--no-earlier-start` lets a gap pass. `list` therefore names the sources that are missing.

## 4. Packet version 8

- Annexes A and C carry the new text. T-1 and SR-1 have your sequence, the related histories, and a control for the ordinary restore.
- Section 1.6, T-12 and gate 8: an open list refuses the rollback.
- The disabled checks name the open list, its inheritance, and the statement about the start.
- `_seal_scan_restore_sync` also writes the row for `--add-key`. There is no new store method.
- Nothing else changed. No gate was removed.

## 5. Please look at these points

1. **Is the stricter rule acceptable?** After any loss the Owner has to make two kinds of statement, also if the rows happen to be complete.
2. **If you confirm revision 11,** please list what is left for P1-C before the merge of P1-A1, if anything.

## 6. Evidence folder

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r11-evidence`. `MANIFEST.sha256` has SHA-256 `627e167e255699e3226de8fb48d3d3aaa011be49c60e6c3661417dd5e81ad3cb` and 7 entries. The folder can be cleared by the system, so please keep a copy.

| File | Content |
|---|---|
| `check.py`, `check.txt`, `r10_restore.py` | Your finding and the three related histories |
| `restore.py`, `restore.txt` | Rules of revision 11, with and without each rule |
| `mk_r11.py`, `rev_c_v8.py` | How the patch and the packet were made |

## 7. What to return

1. For revision 11: `CONFIRM`, or the exact text still needed for PC-PKT-001.
2. For packet version 8: `APPROVE_WITH_CHANGES` or `REQUEST_CHANGES`. Please separate what must change now from what waits for the merged P1-A1.
3. Any rule or gate that was lost or changed, and the hashes and `HEAD` you saw.

**Reserved for the Owner:** the text of revision 11, E1 to E7, the packet, a prototype, process limits, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
