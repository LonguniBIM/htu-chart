# Feature 12 PLAN — Feed `DEGRADED` Resilience (Candidate v2)

- **Status:** CANDIDATE, pending final independent review. The Owner approved O-1 to O-5 on 2026-12-30. No packet may be dispatched until the Owner approves implementation.
- **Date:** 2026-12-30
- **Base SHA:** `ebd6a1d5a8fedf930a6e337b6b39e124c1800391`
- **SPEC:** `12-feed-degraded-resilience-spec-candidate-v2.md` (section numbers below refer to it)
- **Validations `V-n` and evidence `X-n`:** `12-feed-degraded-resilience-counter-review.md`

---

## 1. Sequence

```text
Phase 1   P1-A1 -> P1-A2 -> P1-C -> P1-D -> P1-B dry run -> [Owner gate] -> P1-B write
Phase 2   P2-B -> P2-A -> P2-C -> P2-E -> P2-D -> P2-F -> soak -> P2-G
```

- All packets touch `LFS`, so they run one at a time through `G0`–`G5`. Every bugfix needs RED on its base SHA and GREEN on the candidate.
- **Changed from v1:** P1-A is split; P2-B comes first because every later packet needs the settlement table; P2-E moves before P2-D so held alerts can already escalate.
- V-3 is run once for P1-A1 and again for P2-B. V-4 may start at any time.

| Packet | Findings | Needs first | Validation | Owner decision or gate |
|---|---|---|---|---|
| P1-A1 | DR-001, 007, 008 | — | V-2, V-3 | — |
| P1-A2 | DR-007 | P1-A1 | V-1 | O-2 approved |
| P1-C | DR-004 | P1-A1 | — | O-1 approved |
| P1-D | DR-006 | — | V-4 | O-1 approved |
| P1-B | DR-006, 007, 008 | P1-A1, P1-D | V-5 | **Open gate:** dry-run report |
| P2-B | DR-001, 003, 007 | Phase 1 | V-3, V-5 | — |
| P2-A | DR-003, 006 | P2-B | — | — |
| P2-C | DR-003, 005 | P2-A | V-6 | O-4 approved |
| P2-E | DR-004 | P2-C | — | — |
| P2-D | DR-002, 005 | P2-C | — | O-3, O-5 approved |
| P2-F | DR-003, 004 | P2-E, P2-D | — | — |
| P2-G | DR-007, 008 | Soak | — | **Open gate:** approval to remove the switch |

---

## 2. Phase 1 — Stop the Incident and Restore Data

### P1-A1 — Settlement fix, legacy rules kept
**Scope:** `LFS`, `sqlite_store.py`, tests. The release predicate, `R04` and the `1m` status rule are not changed.
- Rebuild a derived intraday bucket with no coverage row from complete `15m`, with existing snapshot and generation guards. `1d` is excluded, although `_HTF_15M_ALIGNED_TFS` lists it.
- Fetch a `5m` bucket that overlaps a `1m` gap as native `5m`, instead of deleting it.
- Follow SPEC 5.3 for these buckets, including compare-before-repair and retirement by captured IDs. The settlement row in step 3 arrives with P2-B; until then coverage alone records the result.
- Reconcile orphan journal entries and fences of non-expired contracts (5.4).
- Add the shared eligibility function (INV-12) and the store check (INV-11).

**Accept**
- RED→GREEN: late trade with a `1m` gap; reconnect on a quiet contract; restart with a leftover entry; **orphan fence without an entry**; `COMPLETE` without a bar.
- Guard tests, GREEN before and after: source replaced during a derived write; expired contract untouched.
- V-3 crash matrix passes.
- Snapshot replays: the **release check** returns `True` for `6B`, `6A` and `MYM`. `LIVE` is **not** claimed here.
- The baseline suite passes, except the V-2 fixtures, each with a written reason.

### P1-A2 — `1m` gaps stop degrading the contract **[O-2]**
**Scope:** the `contract_had_gap` decisions in `_run_contract_recovery_impl` and the equivalent batch path, only for the case in SPEC 5.5.

**Accept**
- V-1: `6B`, `6A` and `MYM` replay to `LIVE` on pass 1, including after restart.
- A `1m` gap whose `5m` or `15m` is missing still degrades the contract.
- Appendix A dispositions are applied assertion by assertion.
- **Only now may the incident be reported as stopped.**

### P1-C — Contract-wide flags and load **[O-1]**
**Scope:** SPEC 8.3, 8.4, executor deferral, and the abandoned `RECOVERING` rule in 8.1.

**Accept**
- One write failure followed by healthy storage returns every contract to its previous state without restart, with the uncertain ranges listed.
- Unreadable then readable journal recovers. Failure of each reopening step keeps `DEGRADED` with that reason.
- Closes dropped while blocked are found again.
- `coverage_fence_log` stays within its cap in a simulated one-hour loop; `startup_pending_fences` is unchanged.

### P1-D — Calendar **[O-1, V-4]**
**Scope:** sourced calendar rows and their version (SPEC 9).

**Accept**
- 12-24 FX and 11-27 metals include the traded minutes. 12-24 metals and all equity sessions are identical to the baseline.
- Tests cover partial last bars, DST, the daily break, rollover, and `1d` padding: extend the two early-close tests in `test_daily_alignment_and_orphan_repair.py` (`:5532`, `:5653`).
- A bar outside the calendar is stored as a mismatch and excluded from derived bars.
- If V-4 finds no CME source, the packet delivers mismatch handling only and the times stay unchanged.

### P1-B — Backfill
One idempotent command, `--dry-run` by default, run with the app stopped.

**Dry-run report** lists exact dataset keys and ranges for:
1. Missing `5m`/`15m`/`1d`, and **stored native bars that differ from REST**.
2. Missing or different `45m`/`135m`/`405m`/`1h`/`4h` against `15m`.
3. False `COMPLETE` ranges reopened by P1-D. Known on 12-24 for each of `6A`, `6B`, `6E`: 6 `5m`, 2 `15m` and 1 `45m` buckets.
4. Buckets that cannot be rebuilt, with the reason.
5. Expired contracts skipped.

**Before writing:** back up SQLite with its WAL, Parquet and journal together; restore the backup to a copy; open and check it. Then the Owner approves the report.

**Accept**
- Every bucket in the frozen inventory (section 4) is stored and matching, or listed with a reason.
- A second run changes nothing. An interrupted run resumes to the same result.
- Expired data and fences are byte-identical or row-identical to before.

---

## 3. Phase 2 — Structural Work

Phase 2 ships behind `FEED_AUTHORITY_MODE`, default `legacy_1m`. `rest_15m` cannot be enabled until P2-B, P2-A, P2-C, P2-E and P2-D have all landed.

| Packet | Scope (SPEC) | Acceptance |
|---|---|---|
| **P2-B State and records** | 5.1–5.5, 4.2, 4.3 | A bucket with no tick and no enqueue still gets a row, including after a restart before +30 s. V-3 and V-5 pass. A broken `45m` leaves the contract `LIVE` while `R04` refuses that range. No moment exists where a barrier is gone and the `R04` replacement is not active |
| **P2-A Authority** | 4.1, 5.2 | INV-2, 4, 5, 9. Injected `1m` corruption changes nothing outside the `1m` chart. `1d` is never derived |
| **P2-C Verifier** | 6 | V-6. The 12-28 late-trade replay launches 0 recoveries. A second check calls REST even when the bar is `COMPLETE`. A trade 150 s late is corrected at the next quarter hour. Absence tests: provider omits then supplies; hub down for part of the bucket |
| **P2-E Escalation** | 8.1, 8.2 | INV-6. Alternating reasons and endless deferral both reach `STUCK`. A restart keeps the incident and creates no second Telegram intent |
| **P2-D Alerts** | 7 | See below |
| **P2-F UI and API** | 13 | CSRF, rate limit, redaction and `409` tests; browser check of both buttons and of a held alert |
| **P2-G Cleanup** | Remove old `1m` recovery and the switch | Soak passed, Owner approval, and a backup kept for the agreed period. Data restore is the only rollback afterwards |

**P2-D acceptance**
- Traced list of every bar read, including message text; no `1m` or `5m` read remains.
- An input changed between read and record causes re-evaluation, never a mixed alert.
- Boundaries at 30, 31, 600 and 601 s.
- Same direction with new payload, opposite direction, and vanished signal: exactly one correction where SPEC 7.4 requires it, none otherwise.
- After a retraction the next real touch alerts; after a suppression it does not (O-3, O-5).
- Restart between recording and sending; repeat after an unrecorded send is documented, not hidden.

---

## 4. Acceptance

### Frozen inventory
Before the soak, generate and store the full list of expected buckets: contract × session × timeframe, with calendar version, partial sessions and exclusions. Every percentage uses this list as its denominator.

### Live acceptance: 5 trading sessions, 7 contracts

| Measure | Target |
|---|---|
| Expected buckets with a settlement row | 100% |
| Expected buckets stored and matching, or listed with a named reason | 100% |
| `DEGRADED` without a cause from SPEC 4.2 | 0 |
| Expected `135m` closes with an outcome row | 100% |
| Alerts from unverified or mixed inputs | 0 |
| p95 delay of **all eligible** alerts, including late and suppressed ones | ≤ 35 s |
| Alerts delayed by provider faults | Reported separately with duration; not removed from the table |
| `STUCK` incidents without a Telegram intent | 0 |
| Fence-log rows per contract-hour | ≤ 150 |
| 429s caused by verification | 0 |

Five sessions may contain few alerts. If fewer than 20 are eligible, the p95 is replaced by the close-to-verified delay of all `135m` bars, and the report says so.

V-7, V-8 and V-9 run during the soak. A missing natural socket drop is reported as not tested.

### Test strategy
- One fault-injection test per row of SPEC section 12.
- Random sequences of late trades, gaps, 429s, disconnects, restarts, write failures and deferrals. After faults stop, each range becomes verified or `STUCK` within the bound, and **no expected bucket lacks a row**.
- Controlled fake REST: slow, partial, repeated, omitted and out-of-order replies.
- Full backend suite, `arch_check.py`, `build_verifier.py`, and the two-pass independent review on the exact commit.

---

## 5. Rollback

| After | Procedure | Consequence |
|---|---|---|
| P1-A1, P1-A2, P1-C | Revert commit, restart | Original defects return; data stays valid (X-14) |
| P1-D | Revert commit, restart | Old boundaries return |
| P1-B write | Data restore (SPEC 10) | Later writes are refetched from REST where available |
| Phase 2, V-5 passed | Set `legacy_1m`, expire unsent corrections, restart | Phase 1 behaviour |
| Phase 2, V-5 failed | Data restore | As for P1-B |
| P2-G | Data restore plus previous build | No switch |

Rollback is tested in both directions on a snapshot before each phase lands.

---

## 6. Governance
- `backend/`, `frontend/` and `research/` changes go through a Peer under the S-L-P process. Each Task Packet passes `brief_gate.py` and includes the Boundary & Failure Matrix.
- Update `docs/features/README.md` and `docs/statecharts.md` with the packets that change states, routes or UI.
- After landing, rebuild the frontend and restart the backend on `127.0.0.1:8001`.

---

## Appendix A — Prototype Failures and Disposition

The prototype popped all `1m` gap state. P1-A2 is narrower, so some of these may not fail; V-1 records the actual list. The unmodified baseline fails only the folder-name case.

| Test | Cases | Disposition |
|---|---|---|
| `test_security_f01.py::test_f01_load_settings_resolves_repo_root_env_and_authenticates` | 1 | Unrelated: needs the folder name `topstep-chart-app` |
| `test_thin_liquidity_1m_interior_gap.py::test_t14_disputed_parquet_and_live_close_paths` | 8 | Keep disputed-bar and close-path storage checks; change only the contract-state assertion (D7) |
| `…::test_t1_t5_interior_gap_qualification_and_boundaries` | 1 | State assertion changes when `5m`/`15m` are verified; add the unverified case |
| `…::test_t2_t3_healing_and_non_destructive_guards` | 1 | Keep all non-destructive checks |
| `…::test_t4_aggregate_420s_persisted_cohort_cap` | 1 | Cap no longer decides state when `5m`/`15m` are verified; keep it otherwise |
| `…::test_t6_t7_t8_adverse_invalidation_watchdog_lineage_and_legacy_rows` | 1 | Keep invalidation and lineage; review the watchdog state assertion |
| `…::test_t9_t10_t11_t12_r64_pruning_open_htf_split_and_15m` | 1 | Keep pruning and open-bucket checks |
| `test_thin_liquidity_1m_commit_barrier_r8.py::test_r8_commit_barrier_orderings_controls_rollback_and_compat` | 1 | Keep barrier order and rollback checks |
| `test_thin_liquidity_1m_rollback_and_contention.py::test_contention_budget_and_offline_baseline_rollback` | 1 | Keep lock timing, preserved bar and preserved fence; change only the `DEGRADED` assertion |
| `test_feed_recovery_deadlock.py::test_corrupted_htf_healed_from_complete_15m_despite_ancient_1m_pgap` | 1 | **Must pass unchanged:** guards a source replaced during a write (INV-9) |
| `test_tm_table_packet2b_scoped_recovery.py::test_active_writer_drain_timeout_global_takeover_and_age_gap_rule` | 1 | Writer drain must pass unchanged; review only the age-gap assertion |
| `test_tm_table_packet2b_scoped_recovery.py::test_g4_round3_journal_first_htf_pgap_delete_inventory_and_scanner_rest` | 1 | **Must pass unchanged:** journal-before-fence order (INV-7) |

These are planning dispositions from test names, v1 analysis and partial reading. The Peer must confirm each assertion and cite the decision that changes it. No test may be deleted to pass a gate.
