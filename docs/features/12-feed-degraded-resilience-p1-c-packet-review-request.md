# Review Request: Task Packet P1-C, and Exceptions for Existing Tests

To the independent reviewer of cycle `TP-20261230-01`.

- **Main question:** is the P1-C Task Packet a complete and correct translation of the approved revision 5?
- **Blocking question:** some existing tests assert the opposite of approved rules. Section 3 proposes named exceptions.
- **New fact about P1-A1:** its approved packet contradicts a test that it requires unchanged (section 4).
- The design of revision 5 is not reopened. The whole v4 stays `ESCALATED` at 3/3. **Nothing here authorizes dispatch, implementation or merge.**

## 1. Candidate

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`.

| File | SHA-256 |
|---|---|
| **P1-C packet:** `harness\runs\TP-20261230-01-P1-C\packet.md` (git-ignored) | `ca84adbb43fa317b642ab7eff3e88497fe2906208dc833f98feeff2df4825a7a` |
| Approved patch: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| Base: `docs\features\12-feed-degraded-resilience-spec-v4.1.md` | `c0883fc0f91d5ef7f37f489dbabada59bf60ccf33aaf0e9cf0034e750ad774dc` |
| Base: `docs\features\12-feed-degraded-resilience-plan-v4.1.md` | `e8edb009926e2abe174587bf8a603af94f37181e9d1139bf7be22c70ed22e283` |
| SPEC / PLAN with revision 5 | `84a31c7b06118462f72d1e4c1b428c6e8f6f5871a84502e8e268e7c50594bf4a` / `c8653705b99e2240e724d7fd35e9a5f967ca1fc8e1b3081a406f9aa4a60c1f11` |
| P1-A1 packet, unchanged since your approval: `harness\runs\TP-20261230-01-P1-A1\packet.md` | `bef87fedae782532eada4e4a0c2e6e73ef2076b72f8c2d84d77b589eba2befd0` |

- `brief_gate.py` returns `VALID`. This is a check of the form only.
- Annexes A to C are copied from revision 5 by a script that checks each block against the source. You can compare them directly.
- The Base SHA is provisional. The packet cannot be dispatched before P1-A1 is merged and its section 6 is done.

## 2. What the packet adds to the approved text

**Readings (packet section 1.3).** The approved text leaves these points open. Please accept or correct each one.

| # | Point | Reading |
|---|---|---|
| R1 | Retry times of SPEC 8.1 | 15, 30, 60, 120, 300 s, in memory; a restart starts again at 15 s |
| R2 | `429` and full executor queue | Work is deferred and not counted as an attempt. Phase 1 has no `STUCK` |
| R3 | Abandoned `RECOVERING` | Relaunched after one `_degraded_retry_interval_sec` without an active task |
| R4 | Scope of the scan floor | Native `5m` and `15m`. A `storage_reopen` fence is written for every managed timeframe; `1m` and `1d` ranges are cleared by their existing recovery, which the Peer must prove |
| R5 | "An existing fence that covers a run is reused" (N4) | Only a protected fence is reused. Otherwise a protected one is added, because N7 protects by reason |
| R6 | `confirmed_empty` for `5m` | Stored in the existing column `coverage_intervals.repair_reason`, after a check of all its readers |
| R7 | Rollback | A read-only `check`, and a separate offline command that deletes `native_15m_state` and the `15m` floor only when no protected fence is left |

**Merge gates (packet section 5).** All conditions of your r5 recheck are there: P1-A1 first, V-3b, V-3d, regression on the exact candidate, real stores, real process kills, real clock, coverage-only and failed-write handoff, mode isolation and untracked contracts, one guarded change to `LIVE` on each path, alert parity with P1-A2 on and off, cost report, rollback rehearsal, independent review.

**RED trial.** The 12 RED cases failed at the intended assertion on an isolated copy of the Base SHA, and also on the scratch prototype of P1-A1. They must be repeated on the final Base SHA.

## 3. Six existing tests against the approved rules

The gate "existing tests pass unchanged" and revision 5 cannot both be met. Each test passes on the Base SHA. Each fails when one approved rule is switched on by a small test plugin.

| # | Test | Lines | Conflict |
|---|---|---|---|
| E1 | `test_tm_table_packet2b_scoped_recovery.py::test_g4_closeout_round2_scanner_partial_gap_fence_abort_and_pgap_delete` | 1866-1874 | Expects the omitted `15m` bar deleted, its fence removed and its journal entry removed. N2, N4, N7 and INV-7 forbid this |
| E2 | Same file, `test_dirty_startup_r8_r9_u_direct_union_u_omitted_and_coupled_retirement` (2 cases) | 814-816 | Sets `LIVE` directly and expects alerts at once. N6 refuses while nothing is in memory |
| E3 | Same file, `test_g4_round3_alerts_journal_drain_overflow_and_parquet_fence` | 1389-1411 | As E2 |
| E4 | `test_tm_table_packet2a_ordered_close.py::test_sqlite_corrupt_mark_failure_latches_storage_unhealthy_fail_closed` | 809 | As E2 |
| E5 | `test_markethub_lifecycle_update.py::test_v3_fca_retiring_generation_isolation_and_f03_per_contract_alerts` | 1217-1221 | As E2 |
| E6 | `test_bt7h_wp3_scanner_and_atomicity.py::test_wp3_f02_shared_close_time_persists_405m_before_135m_signal` | 377-393 | Expects a live signal without an earlier recovery pass. Refused by the same rule |

**Proposed exceptions, not approved**

| # | Allowed change | Must stay |
|---|---|---|
| E1 | Only the three assertions at 1866-1874. New: the bar keeps its five values, a protected fence covers the bucket, the journal entry is still there | Every other line, including the coverage assertions at 1854-1865, the truncated reply and the stale-write part |
| E2 to E6 | Only preparation before the first alert question: seed the `15m` and derived bars, then prove them through the real settlement and discovery | Every existing assertion, its order and its expected value |

Conditions for all of them:
- No test hook, setting or default in the product code may skip the start rule.
- The preparation may not write `PROVEN` rows or in-memory values directly.
- For E2 to E6 the original test, without the new preparation, is kept as an additional case that expects a refusal.
- The diff of these files contains nothing else, and the reviewer sees it in the final review.

**Limits of this proposal**
- The new preparation was **not tried**. E6 is the least certain: it feeds only two ticks, so earlier `15m` buckets are missing and the 60 s rule applies too. If E2 to E6 cannot be prepared this way, the packet stops with `REOPEN_REQUEST`.
- For E1, the assertions on the bar and on the fence were seen to fail. The one on the journal entry follows from the text.
- Only two rules were tried: skipped `15m` deletion over the 38 test files that mention `15m` (743 cases), and the start rule over the nine files that mention live alerts. **More conflicts may appear.** They would need their own exception.
- `test_bug4_per_contract_live_alerts_isolated_from_other_degraded_red_repro` failed twice, both times with the deletion rule on and other tests running. Alone it then passed 3 of 3 with the rule and 3 of 3 without; its whole file passed 10 of 10 with and 10 of 10 without, eight runs at a time. It is on the known list of load-sensitive tests. We propose no exception, but no control run has failed, so the cause is not proven.

## 4. P1-A1: a contradiction in the approved packet

`test_tm_table_packet2b_scoped_recovery.py::test_g4_round3_journal_first_htf_pgap_delete_inventory_and_scanner_rest`

| Source | Says |
|---|---|
| P1-A1 packet, lines 137, 146 and 209 (INV-4, matrix, T-8) | If REST omits a `5m` bucket, the stored bar stays and the bucket stays unsettled |
| P1-A1 packet, line 221 | This test must pass unchanged |
| The test, lines 1657-1659 | REST omits the `5m` bucket over a `1m` gap. The journal entry is retired, then the fence, and `bars_5m == []` |

- By its text the packet cannot be met. The scratch prototype fails this test at line 1657, before it reaches line 1659.
- E1 touches P1-A1 too: rule 1.3.6 of that packet already stops the scanner from retiring the entry and the fence without proof.
- When only rule 1.3.6 was switched on, without any settlement stage, two more tests failed: `test_dr002_512_saturation_prearm_unknown_floor_coalescing_and_dual_failure` and `test_overflow_does_not_persist_corrupted_or_journal_for_open_1d_bucket`. Settlement may clear these cases. This is **not** proof of a conflict. Both pass on the prototype.

**Proposed, not approved:** in this test, only the expectation for the omitted `5m` bucket changes: the bar, the entry and the fence stay. The order "journal before fence" is then tested on a bucket that REST confirms. The part where journal retirement fails and the scanner part stay as they are. Your packet approval of P1-A1 and the packet itself are not changed by this request.

## 5. Evidence

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-packet-evidence\`

| File | Content |
|---|---|
| `test_p1c_packet_red.py`, `test_p1c_15m_probe.py`, `test_p1c_history_probe.py`, `test_r2_review_probe.py` | RED cases |
| `red.txt`, `red_2.txt`, `red_3.txt` | Results on the Base SHA. The later files replace the cases for the failed write and the fence log, whose first setup was wrong |
| `red_a1.txt`, `red_a1_2.txt`, `red_a1_3.txt` | The same on the P1-A1 prototype |
| `nodel15.py`, `nodel\` | Skipped `15m` deletion |
| `startrule.py`, `start\` | Start rule, and the control run without it (`control.txt`) |
| `a1rule6.py`, `a1rule6\` | Rule 1.3.6 of P1-A1, and both control runs (`plain_*.txt`). The `rollback_and_contention` failure there only means that the copy has no Git folder |

`SHA256SUMS.txt` has SHA-256 `29b291374794bdcbf5f5e4b3989b190b40516e28aa47482dffb6b3db59241016`.

No product code exists for P1-C. Coverage-only and failed-write handoff, alert parity, real process kills and the real clock have not been run. They are merge gates.

## 6. What to return

1. **P1-C packet:** `APPROVE_PACKET`, or the changes needed, with the packet section.
2. **R1 to R7:** accepted or corrected, one by one.
3. **E1 to E6:** approved, changed or refused, one by one, and whether the conditions are sufficient. If refused, which rule has to be reopened.
4. **P1-A1:** whether section 4 is correct, whether the proposed exception is acceptable, and whether your approval of that packet stands until it is amended.
5. Whether all rules must be tried against the existing tests before dispatch, or whether `REOPEN_REQUEST` during implementation is enough.
6. Any rule, route, acceptance case or merge gate of revision 5 that the packet lost or changed.
7. The hashes and `HEAD` you saw.

**Reserved for the Owner:** the test exceptions, the process limits (packet section 7), approval of the packet, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
