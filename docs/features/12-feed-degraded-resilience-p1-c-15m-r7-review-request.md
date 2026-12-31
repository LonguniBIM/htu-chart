# Review Request: P1-C revision 7 and Task Packet P1-C (version 4)

To the independent reviewer of cycle `TP-20261230-01`.

This answers your review of revision 6 (`REVISE`) and packet version 3 (`REQUEST_CHANGES`), SHA-256 `1e86533c4a3fd388824a7ee91042e4a2ea53fb26bef452bc2d95323be34f062e`. We checked each point against the code and agree with all of them. Section 3 lists where our text is narrower or wider than yours.

- **Question 1:** does revision 7 close PC-PKT-001 (S1) and `FIX-END` (S2, S4, S5)?
- **Question 2:** does packet version 4 carry it correctly, with your other packet points?
- **Owner decision, 2026-12-31:** after an interruption of an open bucket, alerts **and** `R04` are refused until the bucket is proven again.
- **Not in this request:** P1-A1, P1-A2, P1-D and Phase 2. PC-PKT-002 stays pending. The whole v4 stays `ESCALATED` at 3/3.
- **Nothing here authorizes dispatch, implementation or merge.** The text of revision 7 still needs the Owner's approval.

## 1. Files

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. The packets are git-ignored, the patches are untracked.

| File | SHA-256 |
|---|---|
| **Revision 7, candidate:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r7.patch` | `9ac2730399e6fde38546ce5ceab588931d66217ef3c73a89744d40712709fa46` |
| Revision 6: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r6.patch` | `d3d0471e51ca822b5ce97a23c7738662d3136eeb2e43d4b4917fde8b1d2cdbc5` |
| Revision 5, approved design: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| **Packet, version 4:** `harness\runs\TP-20261230-01-P1-C\packet.md` | `20e06b0ec8b8110044df823388d5e1f81e37be5517e54351d5f3d8f8277074b6` |
| Packet, version 3, for comparison: `harness\runs\TP-20261230-01-P1-C\packet-v3.md` | `4b27660f1b8cd6666de95aed3cbadb98fa11989733b2aa82d684407dff476684` |
| Check of the undecided `BP6` bucket: `harness\runs\TP-20261230-01-P1-C\rest-measure\bp6\reconcile.json` | `9abb7059248ea6734962e77608549f7cb36f6e803eef19b241232b6174ac0149` |

- Apply revisions 5, 6 and 7, in this order, to a copy of v4.1 with `core.autocrlf=false`. The result is SPEC `d1b10383c941096e2ebe7439bcb58473a98ac539352f00c96dfb04f4129cc70a` and PLAN `bd2c3fadcd0a87ac7233b21a60da89a6ba6494ac23206b9733bd95b148c36f4c`.
- v4.1 and all earlier files are unchanged. `brief_gate.py` returns `VALID` for version 4. That checks the form only.

## 2. What revision 7 changes

| Your requirement | Rule |
|---|---|
| **S1:** tell first activation from recovery; a durable lower bound; no silent 14-day window | One unchangeable row per provider, mode and contract in `feed_scan_origin`, written at first activation. Every scan starts there. Floors are no longer used for this range |
| **S1:** no safe origin left | Refused with `scan_origin_lost`. No new origin is written; the Owner decides |
| **S2:** one defined handoff | Reading the clock, comparing with the committed rows, checking the generation and enabling writes are one step. If it fails, writes stay blocked, the rows are extended and the step repeats. The case without an open bucket is defined |
| **S4:** disjoint parts | Whole trusted `15m` buckets inside `T` and before the cut `c`; single `1m` bars; the live trades from `c` on. A `15m` bar never supplies a smaller bucket |
| **S4:** check again at the commit | Six checks inside the transaction. A continuity number covers interruption, late trades, corrected sources, reset and close |
| **S4:** store entry for `15m` | Own entry, `storage_reopen` rows only, by captured IDs. No `PROVEN` row, no floor movement |
| **S5:** boundary | The bucket that was really interrupted. No fence for a restart or reconnect while no bucket is open, for an overlapping subscription, or for another mode or contract |
| **S5:** protection before the first use | A hold in the step that notices the event, then the rows, then the end of the hold. A failed write keeps the hold. Admission and publication of `R04` are both covered |
| **S5:** restart | The open bucket of a starting process always counts as interrupted. Until the startup rows are committed, every contract with a recorded origin is refused |
| **S5:** exact rule for native `15m` | **The exception is gone.** A known interruption of `15m` is held and fenced at once. The 60 s and 240 s limits stay for all other cases |
| `STUCK` | Bound to Phase 2 in SPEC 5.4 |

## 3. Please look at these points

1. **Rows of `native_15m_state` are no longer pruned.** This follows from S1: a scan from the origin would read a pruned row as an unproven bucket. It changes one sentence of the approved revision 5.
2. **Older evidence.** You asked to start at the earlier of the origin and any earlier unresolved evidence. We keep an older fence, journal entry or defective coverage as its own work item with its own range, and do not scan the time between it and the origin. That time is older than the first activation and belongs to P1-B.
3. **Loss of every P1-C record of a contract at once** cannot be told apart from a first activation. The text says so.
4. **Every lost connection during a session counts as an interruption,** also a short one. The feed gives no proof that no trade was missed.
5. **A corrected `15m` source** interrupts a larger open bucket that used it. This rule came from the model in section 4, not from your review.
6. **One more file in the packet's scope:** `backend/app/engine/bar_aggregator.py`, for one new method that sets one open bar. The existing methods cannot do it without side effects. The rest of `engine` stays denied.

## 4. Evidence

**Revision 7 does not exist as product code. Nothing here is a passed acceptance test.**

| Trial | Kind | Result |
|---|---|---|
| Real `ChartContextService`, preview of an indicator with the open `15m` bar; two trades missed while disconnected; a clean restart; the first close | Unchanged Base SHA code | **A result is published at every point,** with 4 of 6 trades in the bar, or without the bar. Alert permission is refused at all of them. This is RED-13 of the packet |
| 40 days blocked, an older hole, floors lost or ahead of the hole; 8 timeframes, both modes, in mid-session, in the break and at a weekend | Real stores and calendar, trial table | Revision 6 starts too late in 96 of 96 cases, by up to 38 days. The origin does so in 0 of 48. The expected start is computed apart from the scan |
| Every order of one to three bucket ends against the reopening, from an open bucket and from a break | Model | Revision 6 loses a close when two or more ends fall into the reopening. The single step of S2 loses none |
| Every order of rebuild, trades, interruption, source correction, newer fence, close and one reader, with a working and a failing row write | Model | No wrong answer with the full rule |
| The same with one part removed | Model | Six parts are necessary: the row, the hold before the write, the hold after a failed write, the change of `version`, the rule for corrected sources, the binding to IDs and reason. Four checks at install and commit are a second barrier: removing one alone gave no wrong answer |
| Parts of the proof against a count of every trade: 8,000 random buckets, 1,403 of them provable | Model | 0 wrong. With a larger `15m` bar 127 wrong, with a `15m` bar past the cut 1,520, with an omitted minute taken as empty 1,295 |
| Time of the scan from the origin, nine timeframes, stored bars of seven contracts | Read-only on real data | 0.4 s, 1.2 s and 2.9 s for 14, 40 and 100 days, once for all contracts, plus at most 0.03 s per contract |
| `BP6`, `5m` bucket 1797549900 | Read-only on real data | Stored siblings 40 + 29 = 69 = closed `15m` bar: empty by volume |

**Limits**
- The models show that the rules fit together. They do not show that code follows them.
- The consumer trial covers `15m` and the indicator preview only. SR-6 requires all timeframes and the other cases.
- The scan times use one calendar for all contracts and do not read coverage.
- For `BP6`, REST was not asked for the two siblings; they come from the store. This is not the settlement of P1-A1.
- **Not measured:** how often connections are lost, and how long alerts and `R04` stay refused after that. We expect one to two minutes for an active contract, and for a quiet one up to the proof of the next `15m` bucket. Gate 7 now requires both numbers.

## 5. Packet version 4

| Your point | Change |
|---|---|
| `1h`, `4h` | All nine timeframes in SR-1 to SR-7. A test compares the tested list with the managed list |
| First close | A full call of the real `ChartContextService`, with a missing bar and a failed row write. The forbidden `COMPLETE` applies only to an unproven or refused close |
| `LIVE` | Alert permission is asserted by its own answer. SR-7 is the positive control before the close |
| T-10 | Names the sampling of N6 and the guard of N9 |
| Rollback, section 1.6 | Only `native_15m_state` and the `15m` rows of `feed_scan_floor` go. The `5m` floors and the origins stay. Healthy, already rolled back, inconsistent and unreadable are defined; the check runs before and inside the transaction |
| `STUCK` | Corrected in Annex A |
| Section 7, item 4 | "Zero buckets were classified as blocked by the script", with the undecided bucket and its check |
| Gates | None removed. Gate 7 has two more numbers |

## 6. Evidence folder

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r7-evidence\`. `MANIFEST.sha256` has SHA-256 `b5831f4c2331aea612d480f8f12803d3d17fb48e4e2fe10b95d0071d84472fe2` and 17 entries. The folder can be cleared by the system, so please keep a copy.

| File | Content |
|---|---|
| `consumer.py`, `consumer_*.txt` | `R04` through the real service |
| `origin.py`, `origin_*.txt` | Start of the range |
| `model.py`, `model.txt` | S2, S4, S5 and the parts of the proof |
| `scan_cost.py`, `scan_cost.txt` | Time of the scan |
| `bp6\` | Copy of the check of the undecided bucket |
| `mk_r7.py`, `rev_c_v4.py` | How the patch and the packet were made |

## 7. What to return

1. For revision 7: `CONFIRM`, or the exact text still needed. Please state PC-PKT-001 and `FIX-END` separately, and answer points 1, 2 and 4 of section 3.
2. For packet version 4: `APPROVE_WITH_CHANGES` or `REQUEST_CHANGES`, with the open points, including the added file.
3. Any rule or gate that was lost or changed.
4. The hashes and `HEAD` you saw.

**Reserved for the Owner:** the text of revision 7, E1 to E6, the packet, process limits, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
