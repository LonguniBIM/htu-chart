# Review Request: P1-C revision 8 and Task Packet P1-C (version 5)

To the independent reviewer of cycle `TP-20261230-01`.

This answers your review of revision 7 (`REVISE`) and packet version 4 (`REQUEST_CHANGES`), SHA-256 `8a29e20afd9c3df024029dfefd2e8fb3f7672de9cfe18a3b28a81ee46d23a0cd`. We checked your points against the code and agree with them. **Our own trial found one new problem that blocks dispatch (section 3).**

- **Question 1:** does revision 8 close PC-PKT-001 and `FIX-END`?
- **Question 2:** does packet version 5 carry it correctly?
- **Question 3:** is the proposal E7 for the existing tests acceptable?
- **Owner decision, 2026-12-31:** after a data restore, contracts stay refused until the Owner confirms the start of the scan. The earlier decision on interruptions stays.
- **Not in this request:** P1-A1, P1-A2, P1-D and Phase 2. PC-PKT-002 stays pending. The whole v4 stays `ESCALATED` at 3/3.
- **Nothing here authorizes dispatch, implementation or merge.** The text of revision 8 still needs the Owner's approval.

## 1. Files

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. The packets are git-ignored, the patches are untracked.

| File | SHA-256 |
|---|---|
| **Revision 8, candidate:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r8.patch` | `3206916aae44501cb86ff3e9b40d5c5f7a5a291e2b93edf75d64239a71fb8a46` |
| Revision 7: `…-erratum-p1-c-15m-r7.patch` in the same folder | `9ac2730399e6fde38546ce5ceab588931d66217ef3c73a89744d40712709fa46` |
| Revision 6: `…-r6.patch` | `d3d0471e51ca822b5ce97a23c7738662d3136eeb2e43d4b4917fde8b1d2cdbc5` |
| Revision 5, approved design: `…-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| **Packet, version 5:** `harness\runs\TP-20261230-01-P1-C\packet.md` | `84cf68f975015d01216485d1f73500c4ca17bd0aa326f56d8c2e3a563817466d` |
| Packet, version 4, for comparison: `harness\runs\TP-20261230-01-P1-C\packet-v4.md` | `20e06b0ec8b8110044df823388d5e1f81e37be5517e54351d5f3d8f8277074b6` |

- Apply revisions 5, 6, 7 and 8, in this order, to a copy of v4.1 with `core.autocrlf=false`. The result is SPEC `796a9822bc5225983581b040570b07290ad3587b0313105529fa0e9def3a47c8` and PLAN `8bb5aee13ac41055a9f13e059d9d59875c7afa48534ed00b63772d5f50347209`.
- v4.1 and all earlier files are unchanged. `brief_gate.py` returns `VALID` for version 5. That checks the form only.

## 2. What revision 8 changes

| Your requirement | Rule |
|---|---|
| Unknown is not "no record", for every reader and before registration | **S1:** every key has a class, and the start value is *unknown*. Only one complete read ends it. `R04` asks the class at admission and publication |
| Lost origin with surviving state | **S1:** class *lost*, refused, also if the feed has not registered the contract |
| Restore that erases every marker | **S1:** the file `feed_scan.created` keeps the number of activations outside the database. A lower number in the database means *restored*: refused until the Owner's offline command writes the start. The command refuses a date later than the last stored bar |
| Older rows that reach over the origin | **S1:** they keep their bounds and still refuse. SR-1 has the control |
| Cut and live part at one point | **S4:** both are set in one step of the live ingestion, after every event already taken in or queued |
| Lifetime of the installed proof | **S4:** it stays in memory until the real close is accepted and published. A late event before the cut, or a changed source, ends it under S5, also after the canonical end |
| Known replay | **S4:** only the number given at the first intake identifies it. Equal price and time do not |
| No double count | **S4:** a late event is added to neither part. The check comes before the aggregator |
| Commit against close | **S4:** if the close comes first or during the commit, it is refused and writes its own row; captured rows do not count as its cover. The check is repeated at `COMPLETE` and before the first publication |

S2, S3, the parts of the proof, and the 60 s and 240 s limits are unchanged.

## 3. New: the startup scan meets 55 existing tests

The approved design keeps a contract refused until the last 14 days are settled. Revision 6 made this visible at every startup, for all timeframes. Many existing tests start the feed with a few stored bars and then expect `LIVE`, an alert, an `R04` result, or an empty fence table.

| Run on an isolated copy of the Base SHA, 66 selected cases | Failing |
|---|---|
| Without a change | 0 |
| Startup scan that writes nothing | 0 |
| **The same scan, writing one row per timeframe** | **65 cases, 55 tests, 11 files** |

- The 66 cases are those that failed in a first run over the test files that start the feed. Two more failed there without any change, in a run under load, and are left out. The table is the repeat.
- The trial row is simpler than the real rules, so the exact list can change.
- Packet versions 1 to 4 named six exceptions and required all other tests unchanged. **That was not achievable,** and we should have tried this rule earlier. E2 is one of the 55.
- **Proposal E7** (packet, section 2.2): one shared test helper prepares 14 settled days through the real activation, scan and settlement. Actions and assertions of the tests stay. A test about a missing history needs its own decision. No setting or shorter window in the product.
- The helper has not been tried. It needs the merged P1-A1.

## 4. Evidence

**Revision 8 does not exist as product code. Nothing here is a passed acceptance test.**

| Trial | Kind | Result |
|---|---|---|
| Late trade against the aggregator | Unchanged Base SHA code | Closed minute: accepted, and no larger bar changes. Within 2 s: added to the open `5m` and `15m` bars |
| Every order of removal, real close, publication and one reader, with a late trade that REST has or lacks, a replay, a correction or an interruption; the row write works or fails | Model | No wrong answer with the full rule |
| The same with one rule removed, eight rules | Model | Six are necessary. Two, "a late trade is not added" and the check of the continuity number at the commit, are a second barrier: removing one alone gave no wrong answer |
| Class of a contract: lost rows and tables, read errors, damaged files, two old backups, a kill between commit and marker | Trial code on real SQLite files | 18 of 18 as expected |
| Existing tests | Trial code in an isolated copy | Section 3 |

**Limits**
- The class trial does not run the real chart service or the feed. SR-1 requires both.
- The model has one bucket and one reader. It does not model queues or several timeframes.
- If the database **and** the marker are replaced by an older state, the app cannot see it. The restore procedure has the marker as a step of its own.
- Not measured: how often connections are lost, how long the refusal lasts, growth of the proof table, and a full scan with coverage. Gate 7 requires all four.

## 5. Please look at these points

1. **Expired contracts** are not refused by their class once the read is complete. P1-C settles nothing there, and the command may not change them, so a refusal would have no exit. Their existing fences still count.
2. **A contract without any stored data after a restore** starts as new once the Owner has confirmed the listed ones. Its bars were not in the backup.
3. **A trade that REST lacks and that arrives after the publication** follows the existing rules for late trades, not the installed proof.

## 6. Packet version 5

| Your point | Change |
|---|---|
| Store writers, section 1.4 | Five new methods are named, with their rule and what they write through |
| Install method | Sets bar, time bounds and incomplete mark together, or refuses. Other state is listed as unchanged |
| Rollback, section 1.6 | A kept origin or marker without `feed_scan_floor` is inconsistent. "Never activated" is a row of its own. A new installation after a rollback is tested |
| Gate 7 | Size of the proof table, full scan, refused and recovered interruptions |
| Disabled checks | Two checks for the same thing are disabled alone and then together |
| Scope | New file `feed_scan_origin.py` for the Owner's command |

No gate was removed.

## 7. Evidence folder

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r8-evidence\`. `MANIFEST.sha256` has SHA-256 `0205ff8993946d42ddc6cf49fe37b012c00b00469ea2eb8f8231ebbaa8d0d78b` and 16 entries. The folder can be cleared by the system, so please keep a copy.

| File | Content |
|---|---|
| `lifetime.py`, `lifetime.txt`, `explore_r7.py` | Lifetime of the installed proof |
| `late_tick.py`, `late_tick.txt` | Late trade against the aggregator |
| `classify.py`, `classify.txt` | Class of a contract |
| `conflicts.txt`, `suite\` | The 55 tests, the three runs, the trial change |
| `suite.sh` | First run over the test files |
| `mk_r8.py`, `rev_c_v5.py` | How the patch and the packet were made |

## 8. What to return

1. For revision 8: `CONFIRM`, or the exact text still needed, separately for PC-PKT-001 and `FIX-END`.
2. For packet version 5: `APPROVE_WITH_CHANGES` or `REQUEST_CHANGES`, with the open points.
3. For E7: whether a group exception with a shared helper is acceptable, or what would replace it.
4. Any rule or gate that was lost or changed, and the hashes and `HEAD` you saw.

**Reserved for the Owner:** the text of revision 8, E1 to E7, the packet, process limits, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
