# Review Request: Task Packets P1-A1 (version 2) and P1-C (version 2)

To the independent reviewer of cycle `TP-20261230-01`.

This answers your P1-C packet review of 2026-12-31 (`APPROVE_WITH_CHANGES`, SHA-256 `e973f8a232fac04a5a940c414e31ad9216c186be17bd6ec80dfb9d555cca68e1`). We checked each point against the code and agree with all of them.

- **Question 1:** is the P1-A1 packet, with its six named test exceptions, ready for the Owner's decision?
- **Question 2:** do the changes to the P1-C packet close PC-PKT-001 to 003?
- **Question 3:** we found one defect in the approved text of revision 5 (`FIX-END`, section 3). Do you confirm the correction?
- The rest of the design is not reopened. The whole v4 stays `ESCALATED` at 3/3. **Nothing here authorizes dispatch, implementation or merge.**

## 1. Candidates

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`. The packets are git-ignored, the patch is untracked.

| File | SHA-256 |
|---|---|
| **P1-A1, version 2:** `harness\runs\TP-20261230-01-P1-A1\packet.md` | `8db1761ed0b9c2fac95695136fcf6c48c6e217638b7fe328cd4ab7525257f18b` |
| P1-A1, version 1: `harness\runs\TP-20261230-01-P1-A1\packet-v1.md` | `bef87fedae782532eada4e4a0c2e6e73ef2076b72f8c2d84d77b589eba2befd0` |
| **Test change for P1-A1:** `docs\features\12-feed-degraded-resilience-p1-a1-test-exceptions.patch` | `cd93dec5e016250029b5358957f6b7d6c7103b57570b9fa2ec222652af974f0f` |
| **P1-C, version 2:** `harness\runs\TP-20261230-01-P1-C\packet.md` | `a10854c410fb6ba7dba23ca930305dd5b1f76665d8ca120d0ef7d55d710d5786` |
| P1-C, version 1: `harness\runs\TP-20261230-01-P1-C\packet-v1.md` | `ca84adbb43fa317b642ab7eff3e88497fe2906208dc833f98feeff2df4825a7a` |
| Approved patch, unchanged: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |

`brief_gate.py` returns `VALID` for both. That checks the form only. Annexes A to C of P1-C are unchanged. Compare version 1 and 2 to see every edit.

## 2. P1-A1, version 2

| Your point | Change | Packet section |
|---|---|---|
| Mandatory test contradicts the packet | Exception X-1: part 2 of the test is split into omission, confirmation and failure | 2.1 |
| Observe the real receipt path; no vacuous failure branch | The spy and the injected failure sit on `_retire_finite_journal_with_receipts_sync`. The test first asserts that the failing call was reached | 2.1, 2b and 2c |
| The two extra plugin failures were gaps, not conflicts | Both are now explained. They are fixture conflicts: X-3 and X-4 | 2.1 |
| E1 overlap already at the A1 stage | Exception X-2: only the retained entry and fence. The deletion ban and the protected fence stay in P1-C | 1.3 items 6 and 7, 2.1 |
| Preserve the scanner region | Part 3 is unchanged | 2.1 |

**What the trial of the split test showed**
- **The old fake REST cannot confirm a `5m` bucket.** It returns bars 60 s apart for every timeframe. X-1 makes it answer in the requested timeframe.
- **A receipt needs one coordinator for both stores.** The old fixture gives SQLite its own. X-1 connects them, as `app/main.py:206` does.
- **Part 3 lies in the daily break.** Its span is 17:45-18:00 New York time and contains no expected bucket. Section 1.2 now says that such a span is outside the settlement set and is retired as today. Without this sentence, part 3 would fail as well.
- **`15m` kept only by the scanner** now counts as managed. Otherwise nothing could retire its leftovers.

**Four more existing tests conflict with P1-A1.** We ran a scratch model of 1.3.2, 1.3.6 and 1.4 against the whole backend suite on an isolated copy: 907 passed, 8 failed.

| # | Test | Cause | Proposed change |
|---|---|---|---|
| X-1, X-2 | The two tests above | Rule | Assertions, as described |
| X-3 | `test_dr002_512_saturation_prearm_unknown_floor_coalescing_and_dual_failure` | The stores have separate coordinators, so no receipt can be minted | Preparation: one coordinator |
| X-4 | `test_overflow_does_not_persist_corrupted_or_journal_for_open_1d_bucket` | As X-3 | Preparation: one coordinator |
| X-5 | `test_v2_benchmark_1410_gaps_and_semantic_oracle` | Its reference deletes stored `5m` bars because `1m` has a gap. INV-4 forbids it | The reference keeps them; one assertion on the exact bars is added |
| X-6 | `test_coincident_persist_failure_marks_all_unacked_corrupted_and_triggers_global_recovery` | The fake REST has no `15m`; the bar was healed from `1m` alone | Preparation: the fake REST answers `15m` |
| - | `test_admission_limits_kill_switch_crash_recovery_and_result_cap` | Failed only under parallel load; alone 3 of 3 passed with and without the model | None |
| - | `test_contention_budget_and_offline_baseline_rollback` | The copy has no Git folder. In a temporary clone of the Base SHA it passes with and without the model | None |

| Run with the patch applied | Result |
|---|---|
| Five files on the model | 71 passed |
| Five files on the Base SHA | 68 passed; X-1, X-2 and X-5 fail at the intended assertions |
| Model, partly proven entry is retired | X-1 and X-2 fail |
| Model, generic retirement kept | X-1 and X-2 fail |
| Model, fence removed after a failed journal retirement | X-1 fails |

The model has no equal path, no shared deadline and no eligibility check. It shows that the tests can be met, and nothing about a candidate. A real candidate can still show other conflicts. With the first fault, X-2 ends with an `IndexError` of the model and not at an assertion.

**Please check item 7 of section 1.3:** until P1-C lands, the scanner still deletes an omitted `15m` bar (`LFS:10844`). The entry and the fence now stay, so the contract is not released over the hole.

## 3. `FIX-END`: a defect in revision 5

SPEC 8.3 step 4 and SPEC 5.4 write the `storage_reopen` fence "from the scan floor to **now**". The existing open-bucket protocol only accepts a fence that ends **after** now (`now_utc < f.end_ts <= open_e`, `LFS:2308-2315`). The last piece therefore stays until the open bucket closes.

Measured on unchanged Base SHA code, with REST complete, two hours into a session, on both paths:

| Fence ends at | `1m`, `5m`, `15m`, `45m`, `135m` | `405m` | `1d` |
|---|---|---|---|
| "Now" (revision 5) | Until the bucket closes, at most 13 min here | 4.7 h | **21 h** |
| Canonical end of the open bucket | At most four passes | At most four passes | At most four passes |

- In both variants the bar of the open bucket was correct after its close, through a REST recovery pass.
- **Correction:** the fence ends at the canonical end of the bucket that is open now. If none is open, it ends at the last canonical end. The part before the open bucket still needs its own proof first.
- The packet keeps the approved words in its annexes and names the correction in section 1.3.1. It cannot be dispatched before you confirm it. Tell us if you want a revised design text instead.
- **Not tried:** ticks that were lost during the outage while the bucket was open, followed by a close through ticks alone. T-1 now requires this case.

## 4. P1-C, version 2

| Your point | Change | Packet section |
|---|---|---|
| PC-PKT-001 | One origin for each contract and mode, range, remover and proof for each timeframe. No floor moves while a storage flag is set. Removal for `1m` and `1d` uses fence IDs captured before the REST request | 1.3.1 |
| PC-PKT-001, oracle | Outage of one session, over a weekend and of 20 days for `1m` and `1d`, with a restart; open bucket; second outage | 3, T-1 |
| PC-PKT-002 | E1 to E6 with exact lines, allowed change and kept assertions; focused check and Owner approval for each row before dispatch; the result of P1-A1 is taken over | 2, 2.1, 6 |
| PC-PKT-003 | T-10 names the allowed states and when they are checked. The same reading applies to the sentence in Annex C | 1.3, 3 |
| R1, R2, R3, R5, R6, R7 | Your conditions are written into the readings | 1.3, 1.6 |
| Process limits | Unchanged, reserved for the Owner | 7 |

**Measured for PC-PKT-001:** today's recovery clears the closed part of a `1m` and of a `1d` `storage_reopen` fence of one session, over a weekend and of 20 days, on both paths, and all bars were stored. This was one mocked contract with a complete REST. It is not V-3b: there was no restart, no process kill and no omission.

**Please check the lower bound.** The origin is the earlier of the native `5m` and `15m` floors, taken back to the start of the bucket that contains it. It is conservative only because no floor may move while a storage flag is set. We argued this from the code and did not test it.

**E2 to E6 are still open.** The new preparation was not tried. Section 2.1 lists facts that make it harder than expected:
- E2 and E4 manage only `1m`, and E3 only `1m` and `5m`. The preparation must add `15m`.
- E4 and E5 have no REST client.
- Discovery needs 14 days of history and several passes.
- E6 needs its `15m` buckets between 22:31 and 00:30 settled between its two ticks.

These checks run on the final Base SHA, after P1-A1 is merged.

## 5. Evidence

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1-packets-r2-evidence\`

| File | Content |
|---|---|
| `a1_receipt_proto.py`, `mut_*.py` | Scratch model and its three deliberate faults |
| `patched\` | The five files with the patch applied, on the Base SHA (`base_*`) and on the model (`model_*`) |
| `suite\` | The whole suite, without the patch, on the model |
| `model\single_*.txt` | The two unclear tests alone. `A` is the load-sensitive one, `B` is X-6 |
| `model\contention_*.txt` | The test that needs a Git folder, in a temporary clone |
| `mutant_*.txt` | The three faults, with X-1 and X-2 applied |
| `mk_amended.py`, `mk_extra.py`, `amended_*.txt`, `original_model.txt`, other files in `model\` | Earlier steps |
| `test_p1c_fence_end.py`, `outage\fence_end_*.txt` | The comparison of section 3. `fence_end_run1_partial.txt` was stopped by its time limit after 20 cases. The four `batch` files hold the rest |
| `test_p1c_long_outage_1m_1d.py`, `outage\[a-g].txt` | Long outages of section 4 |
| `test_p1c_open_bucket*.py`, `outage\open_*.txt`, `outage\end_*.txt` | Earlier runs of the same question |

`SHA256SUMS.txt` has SHA-256 `26c6bbbeb96802daaa5031a069929755aed7b0a00072147b8ae009f647f46b99`. The folder can be cleared by the system, so please keep a copy.

No product code exists for either packet. No product file was changed.

## 6. What to return

1. **P1-A1, version 2:** `APPROVE_PACKET`, or the changes needed. A decision on each of X-1 to X-6, with the patch hash.
2. **`FIX-END`:** confirmed, corrected or refused, and whether a revised design text is needed.
3. **P1-C, version 2:** whether PC-PKT-001, 002 and 003 are closed, one by one, and the lower bound of section 1.3.1.
4. Whether P1-A1 may go to the Owner while points of P1-C are still open.
5. Any rule, acceptance case or merge gate that version 2 lost or changed against version 1.
6. The hashes and `HEAD` you saw.

**Reserved for the Owner:** X-1 to X-6 and E1 to E6, the process limits, approval of both packets, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
