# Review Request: P1-C revision 6 and Task Packet P1-C (version 3)

To the independent reviewer of cycle `TP-20261230-01`.

This answers the P1-C part of your review of the version 2 packets (`APPROVE_WITH_CHANGES`, SHA-256 `5254614105a4ca3291a89bcfa88c7012a08e2d56566751f4ae68c316355c4bb5`). We agree with your points. Our own trials found two more faults in the version 2 text (section 3).

- **Question 1:** does revision 6 close PC-PKT-001 (start of the fence) and `FIX-END` (end of the fence)?
- **Question 2:** does packet version 3 carry it correctly, together with your points on E1 to E6, rollback, T-10 and the approval order?
- **Not in this request:** P1-A1 (own recheck request), P1-A2, P1-D and Phase 2. The whole v4 stays `ESCALATED` at 3/3.
- **Nothing here authorizes dispatch, implementation or merge.** The text of revision 6 also needs the Owner's approval.

## 1. Files

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`. The packets are git-ignored, the patches are untracked.

| File | SHA-256 |
|---|---|
| **Revision 6, candidate:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r6.patch` | `d3d0471e51ca822b5ce97a23c7738662d3136eeb2e43d4b4917fde8b1d2cdbc5` |
| Revision 5, approved design, applied first: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| **Packet, version 3:** `harness\runs\TP-20261230-01-P1-C\packet.md` | `4b27660f1b8cd6666de95aed3cbadb98fa11989733b2aa82d684407dff476684` |
| Packet, version 2, for comparison: `harness\runs\TP-20261230-01-P1-C\packet-v2.md` | `a10854c410fb6ba7dba23ca930305dd5b1f76665d8ca120d0ef7d55d710d5786` |
| **REST measurement:** `docs\features\12-feed-degraded-resilience-p1-c-rest-measurement-proposal.md` | `53bf78db09293c76fa17400d91f0c421c8c9fdbba1dcce0efbfb3005385dd5d2` |

- Revision 6 is a narrow diff **on top of revision 5**. Apply both, in this order, to a copy of v4.1 with `core.autocrlf=false`. We checked that this gives SPEC `2aedca1153a3800a8a70dad67344e03892147d93fe6cd96bdc16f064f4e268d5` and PLAN `e2ddf97841322509641ccc3c6ad3657410f95e4b4a45d8d016474c499f9837fd`.
- v4.1 and all earlier files are unchanged.
- An earlier draft of version 3 had SHA-256 `042d54a201bbbb0092b60388acdce7d3b54339e542dd5f3c18d1a6d67fa9195a`, and an earlier draft of this request `a1bc860f17820b53418a443eeda047aa55d84651a2518203c7b436f9675d689c`. Please ignore both. In the packet, only section 7, item 4, changed: it now has the result of the REST measurement.
- `brief_gate.py` returns `VALID` for version 3. That checks the form only.

## 2. What revision 6 changes

New section SPEC 5.4.2, with short references in 5.4, N7 and 8.3 step 4, and the cases SR-1 to SR-7 in PLAN P1-C.

| Your requirement | Rule |
|---|---|
| A start that is proven per timeframe | **S1:** the earliest of the oldest unsettled bucket of `T` itself, the native origin, and the earliest failed write known in memory. The proof no longer rests on frozen floors |
| Missing or stale floor | **S1:** a floor is used only if it is readable, not in the future and on a boundary. Otherwise the 14-day start or the oldest row |
| Floor commit in progress; crash before the flag | **S1:** the scan runs after the older writers have ended, and again at every startup |
| Earlier evidence stays | **S1:** an existing fence keeps its row, ID, reason and start |
| Upper bound; session break | **S2:** canonical end of the open bucket, or the last canonical end if none is open. Checked again directly before writes reopen |
| Separate proofs, `1d` removal routes, captured IDs | **S3:** `LFS:13418` and `:13565` prove; `:13676` only drops time without an expected bucket. `LFS:8324-8333` gets the captured IDs |
| Safe reseeding of the open bucket | **S4:** five conditions in one attempt |
| Otherwise durable evidence through restart and close | **S4:** the fence stays. **S5:** after a removal, a refused close writes a fence in the same step |
| First decision and later repair | Table at the end of 5.4.2 |

`storage_reopen` stays separate from `native_15m_unproven`. The 60 s and 240 s limits, the alert firing condition and all other decisions of revision 5 are unchanged.

## 3. Evidence

All runs use unchanged Base SHA code in an isolated copy, on both recovery paths. They show why the rules are needed. **S1 to S5 do not exist as code yet, so nothing here is a passed acceptance test.**

| Trial | Result | Rule |
|---|---|---|
| Ticks lost at the start of the open bucket, then a close by ticks: 144 cases over `5m`, `15m`, `405m`, `1d` | With a canonical fence 0 of 72 wrong. Without a fence 8 of 72 wrong | S2, S4 |
| **New: a trade is lost in the minute in which writes reopen.** The fence is removed at once | **8 of 8 closes wrong,** alerts and `R04` allowed | S4, condition 2 |
| The same, removal only after that minute is over | 8 of 8 correct | S4, condition 2 |
| **New: REST omits a minute older than 15 minutes** (`405m`, `1d`) | **4 of 4 closes wrong,** alerts and `R04` allowed | S4, condition 3 |
| Newer fence written after the capture, or directly before the removal | Stays, 16 of 16 | S4 (existing behaviour) |
| Real process kill directly before and after the removal, then a close by ticks before or after recovery | 32 of 32: no bar, no `COMPLETE`, no alert; REST repairs it. **`R04` accepts in 24 of 32,** although the bar is missing | S5 |
| Start rule of version 2, with an older hole in one timeframe behind both native floors | Too late in about 7 of 10 random cases, by up to 11 days | S1 |

**Limits of this evidence**
- The start trial uses the real calendar functions but a model of the rows. S1 passes it by construction, because it looks for the oldest unsettled bucket. The trial shows the fault of the old rule, not the quality of an implementation.
- Condition 3 was not tried as a rule, only the fault without it. The "8 of 8 correct" for condition 2 comes from delaying the pass, not from new code.
- Not tried: a kill during the scan or between the scan and the commit of the rows, a bucket that ends during the scan, `1m` and `1d` removal with captured IDs, `45m` and `135m` in the lifecycle runs.

## 4. What the rules cost

- **Later release after an outage.** Condition 2 adds up to about one minute. If REST omits a quiet minute, `405m` and `1d` wait until its `15m` bucket is proven; `5m` and `15m` wait for their own close. This affects quiet contracts most.
- **`R04` refuses more.** S5 applies to every interrupted close, also after an ordinary restart or reconnect, until REST has the bucket. Alerts are refused there already. We chose this over a special case for storage faults, because after a restart the app cannot tell the two apart.
- **A hole that REST never delivers blocks the contract** until the Owner decides. We measured this with the Owner's approval on 2026-12-31: 19 read-only requests while the app was not running, in two rounds five minutes apart. **No bucket of the last 14 days is blocked.** Both rounds gave the same verdicts.

| Timeframe | Unsettled | REST delivers | Empty | Blocked |
|---|---|---|---|---|
| `1m`, one contract | 2,760 | 2,735 | 25 | 0 |
| `5m` | 911 | 904 | 7 | 0 |
| `1d` | 13 | 13 | 0 | 0 |
| `45m`, `135m`, `405m` | 419, 160, 61 | Not asked: rebuildable from stored `15m` | – | 0 |
| `15m` | 0 | – | – | 0 |

  - **Empty** means that REST omits the bucket and the stored `15m` bar has no trades for it. For one `5m` bucket at the edge of a window, this was checked by hand from the stored bars.
  - The unsettled buckets belong to four of seven contracts. These contracts still stay `DEGRADED` until the first run has settled them, as the approved text says.
  - The result holds for this data only. Gate 7 repeats it for each timeframe before landing.

## 5. Other changes in packet version 3

| Your point | Change |
|---|---|
| Annexes | Cut again from the text with revision 6. Section 1.3.1 now only maps the rules to the code |
| Rollback | Section 1.6 defines "already rolled back": fences table intact, proof and floor table both absent. A repeat returns `0`. A malformed schema still returns `2` |
| E1 | Bound to contract, mode, timeframe, omitted bucket and reason |
| E2 to E5 | Original observations are named and stay |
| E6 | Tried first, with your feasibility conditions |
| T-1 | SR-1 to SR-7 mandatory. The first close is asserted separately from the later repair |
| T-10 | Eligibility is also read at the moment of each decision, under one decision version |
| Section 6 | The packet is frozen first. Then your review of the exact changes on the final Base SHA, then the Owner's approvals tied to that hash, then dispatch |

## 6. Evidence folder

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r6-evidence\`

| File | Content |
|---|---|
| `lifecycle.py`, `life\*.txt` | Kill, newer fence, lost minute, omitted minute |
| `test_tick_only_close.py`, `tick_only\*.txt` | The 144 cases. `signal_*.txt` are repeats of 12 of them |
| `lower_bound.py`, `lower_*.txt` | Start rule, six seeds |
| `real_cost.py`, `real_cost.txt` | First read-only count. It ends at the coverage of each timeframe, so `135m`, `405m` and `1d` differ slightly from section 4 |
| `mk_r6.py`, `rev_c_v3.py` | How the patch and the packet were made |

The REST measurement is in `harness\runs\TP-20261230-01-P1-C\rest-measure\` in the repository (git-ignored), with the script, the request plan, the raw replies and `result\result.json` (SHA-256 `113a08adc6488d03b69cbefbe57886bdffb335d2be9c34653f617486ae6853ec`).

`MANIFEST.sha256` has SHA-256 `e9ee2b977b470acfe1a76e0195a745851d70a0ccc0d73b17994a295a61902c68` and 124 entries. The folder can be cleared by the system, so please keep a copy.

## 7. What to return

1. For revision 6: `CONFIRM`, or the exact text still needed. Please state the status of PC-PKT-001 and `FIX-END` separately.
2. For packet version 3: `APPROVE_WITH_CHANGES` or `REQUEST_CHANGES`, with the points that are still open. PC-PKT-002 stays pending until the preparations are tried on the merged P1-A1.
3. Whether S5 is acceptable for ordinary restarts and reconnects, or should be narrower.
4. Any rule or gate of revision 5 or version 2 that was lost or changed.
5. The hashes and `HEAD` you saw.

**Reserved for the Owner:** the text of revision 6, E1 to E6, the packet, process limits, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
