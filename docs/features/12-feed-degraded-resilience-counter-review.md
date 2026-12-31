# Feature 12 — Counter-Review of the Independent Design Review

- **Status:** Counter-review complete; Owner decisions O-1 to O-5 recorded.
- **Scope of changes:** Candidate documents only; no product code, live database or configuration was changed.
- **Cycle:** `TP-20261230-01`, planner response to the original-draft review
- **Date:** 2026-12-30
- **Code baseline:** `main` at `ebd6a1d5a8fedf930a6e337b6b39e124c1800391` (`LFS` = `backend/app/services/live_feed_service.py`)
- **Spec reviewed (v1):** `12-feed-degraded-resilience-spec-plan.md`, SHA-256 `85637388e8cead7d106dea414eed68070c52a7e80df6bcf0543589ebe9d91047`
- **Review report:** `TP-20261230-01-feed-degraded-resilience-independent-review.md`, verdict `REJECT for implementation packetization`

HEAD and both input digests still match the review's baseline, so no finding is invalidated by later changes.

---

## A. Executive Assessment

**The review is sound and the original draft should not have gone to implementation as written.** All eight findings describe real problems. None is rejected outright: three are accepted and five adapted. Within them, five specific recommendations or claims are not adopted (section B.2).

**Confirmed weaknesses in v1**
1. Settlement had no crash-point definition (`DR-001`).
2. Alert corrections were specified without checking how alerts are stored. Today a correction is silently dropped (`DR-002`).
3. `NO_TRADE` was terminal on evidence that a provider omission could also produce (`DR-003`).
4. A changing failure reason counted as progress, so a repair could retry forever (`DR-004`).
5. Verification order was stated but not enforced. Submitting `15m` first does not make it finish first (`DR-005`).
6. "Rollback needs only a configuration change" was too strong (`DR-007`).

**v1 decisions that remain justified:** separate feed state and bar state; REST authority for `5m`/`15m`/`1d` and `15m` derivation; the +10 s first check; retention of expired-contract fences; two phases.

**Most valuable results of this round**
- The existing paired-repair protocol already fails closed at both tested crash points. `DR-001` therefore needs a defined order and restart reconciliation, not a new transaction system.
- **A P1-A that keeps every legacy release rule cannot stop the incident.** With all blockers cleared, `6B` still reports `DEGRADED` because of empty `1m` minutes. v1 had the same flaw in its own acceptance criterion.
- Waiting for the +30 s check would not have caught any of the five recorded late trades that touched a `135m` close. All arrived more than 100 s late.

**Remaining uncertainty:** the exact writer in the `MYM` 03:45Z case (F-7), CME holiday hours for 2027, and timing in busy US hours.

**Readiness:** `READY_FOR_FINAL_REVIEW` (section H).

### Decision classes

| Class | Items |
|---|---|
| Mandatory requirements | Read-only market data; `R04` fail-closed; no secrets in the browser; the six working timeframes |
| Approved decisions | D1–D10; spec 10 `DR-004` (keep expired fences) and `DR-001` (1d padding) |
| Engineering defaults | Request order, concurrency, backoff values, table layout |
| Unverified assumptions | FX/metals hours beyond the two observed sessions; busy-hour latency; that REST rarely changes after +10 s |

---

## Evidence gathered in this round

All code runs used scratch clones of the baseline and a copy of the 03:44Z snapshot. "Prototype" means the throwaway pilot from v1 section 3.9.

| ID | Check | Result | Limit |
|---|---|---|---|
| X-1 | Kill a paired repair before or after the Parquet write, reopen the stores | Coverage is `CORRUPTED/repair_in_progress` in all 4 cases; never `COMPLETE`. Replaying the repair succeeds | Simulated by exception and reopen, not a process kill or power loss |
| X-2 | An older repair commits after a newer one | Rejected; the older writer never touched Parquet | Same process |
| X-3 | Begin a repair on a good `COMPLETE` bar | The bar immediately reads as `CORRUPTED` | — |
| X-4 | Commit `COMPLETE` with no write | Accepted; coverage `COMPLETE`, 0 bars | — |
| X-5 | Check every paired `COMPLETE` commit during the full backend suite | 29 commits covered in-session buckets with no stored bar, on `5m`, `15m`, `45m`, `135m`, `4h`, `405m` and `1d` | Test fixtures; some intentionally simulate provider gaps |
| X-6 | Fence present, journal entry already gone (`6B`) | Baseline: stuck for 3 passes. Prototype: `LIVE` on pass 1, fence removed | One contract |
| X-7 | Send an alert, then re-evaluate the same bar with changed payload or opposite direction | No second row in either case; the correction is lost | Store-level test |
| X-8 | Next touch of the same zone after a delivered alert | Not claimed, no alert. A wrong alert therefore uses up the zone | Same |
| X-9 | Outbox key | Same direction with `alert_kind=CORRECTION` is rejected; opposite direction is accepted; a separate `strategy_version` suffix is accepted | Raw outbox call |
| X-10 | Late trades on `15m` bars, 11-29 to 12-30 | 25 bars; 14 had one more than 10 s after close, 9 more than 30 s. Five closed a `135m` bar: 106, 149, 22,189, 22,239 and 22,241 s | Lag is when the app recorded it, so the ~6-hour cases may be delayed replay |
| X-11 | Quarter-hour burst through the real REST client with 5.7 s simulated latency, as in v1 | `15m` first checks finish at +33.2 s, after the `5m` ones; +44.8 s with 8 competing requests | Fake server, compressed time |
| X-12 | Same with a priority queue and one permanently reserved slot | `15m` first checks finish at +27.6 s, unaffected by 8 or 16 competing requests; second checks at +50.7 s | Same |
| X-13 | Expected buckets, 12-20 23:00Z to 12-30, 7 contracts | `15m`: 0 of 3,887 absent. `5m`: 6 of 11,661 had no `1m` trade, all on `6B` | Uses the app's calendar |
| X-14 | Baseline code opened on data written by the prototype | Runs without error and keeps the repaired `5m` coverage | Phase 1 data only, no Phase 2 tables |
| X-15 | Baseline on repaired `6B` data: no journal, fence or corrupted row | Release check returns `True` and writes are live, yet state stays `DEGRADED` for 5 passes over 27 simulated minutes, with only `1m` gaps left | The clock ran past the end of the snapshot in later passes, which adds empty minutes |
| X-16 | CME hours for 2027-01-18 | [CME says hours are usually final about two weeks before a holiday](https://www.cmegroup.com/trading-hours). No FX hours found; [a third party](https://pipback.com/tools/cme-holiday-schedule) lists gold at 13:30 CT | Search excerpts; the CME schedule itself could not be opened |

---

## B. Recommendation Disposition Matrix

| Finding ID | Original Decision | Reviewer Recommendation | Disposition | Technical Rationale | Evidence | Expected Benefit | Risk / Cost | Next Action |
|---|---|---|---|---|---|---|---|---|
| **DR-001** P0 | Commit bar with coverage; retire journal, then fence | Durable receipt or logical commit; crash tests; `R04` independent | **ADAPT** | Problem is real. The paired repair already provides a durable marker, a generation number and stale-writer rejection. Reuse it and define every intermediate state | X-1, X-2, X-3, X-6; `sqlite_store.py:4188`, `LFS:1960` | No reader sees a false `COMPLETE`; orphan fences recover | Low; no new transaction layer | SPEC 5.3, PLAN P1-A1, P2-B |
| **DR-002** P0 | Verified inputs, one correction | Separate publish and recheck; coherent read; correction identity; remove `1m`/`5m` fallback | **ADAPT** | Confirmed, and worse than reported: corrections are dropped and a wrong alert uses up its zone | X-7 to X-10; `alert_service.py:873-1003` | Corrections arrive; no alert from mixed revisions | Medium; zone release approved (O-3) | SPEC 7, PLAN P2-D |
| **DR-003** P1 | `NO_TRADE` is terminal | Durable inventory; positive or reopenable absence | **ADAPT** | Accept the inventory. Simplify absence: no terminal no-trade state, because a quiet `15m` bar was never seen | X-13 | A provider omission can no longer be accepted as final | Low; about 2,900 small rows a day | SPEC 5.1–5.2, PLAN P2-B |
| **DR-004** P1 | Changed reason counts as progress | Verified progress only; deferral deadline; reopen sequence; incident identity | **ACCEPT** | A fault alternating between two reasons defeats the v1 rule. The watchdog does skip `RECOVERING` | `LFS:17178-17215`; v1 F-1, F-2 replays | No endless silent retry | Low | SPEC 8, PLAN P1-C, P2-E |
| **DR-005** P1 | `15m` first, two checks | Due queue, single flight, revision order, capacity budget, fair denominators | **ADAPT** | v1's ordering does not hold in the real client. Adopt a queue, but do not hold a slot idle for reconnects | X-11, X-12 | `15m` checks finish within the 35 s target at the worst observed latency | Medium | SPEC 6, PLAN P2-C |
| **DR-006** P1 | Fix two calendar errors | Versioned boundaries, reclassification, native mismatch check, dry-run keys | **ACCEPT** | `resample_complete_buckets` does include out-of-calendar bars in a bucket. `eve_early` for metals is also right for 12-24 and wrong for 11-27, so a blanket change would break a correct day | `bt7h_signals.py:1185`; v1 section 3.8; X-16 | Correct derived bars around holidays | Medium | SPEC 9, PLAN P1-D, P1-B |
| **DR-007** P1 | Rollback is a config change | Narrow P1-A; mixed-version matrix; data restore | **ADAPT** | Accept the matrix and restore procedure. Reject keeping *all* legacy release rules in Phase 1: the contract would stay `DEGRADED` | X-14, X-15 | Honest rollback; incident actually closed | One extra packet | SPEC 10, PLAN P1-A1/A2, rollback |
| **DR-008** P1 | "0 missing", p95 of sent alerts | Fixed denominators; per-assertion test disposition | **ACCEPT** | A p95 over sent alerts hides dropped ones; "0 missing" needs an expected list | v1 section 3.9 | Acceptance cannot pass by omission | Low | PLAN acceptance and Appendix A |

### B.1 Individual assessment

**DR-001 — settlement durability**
- *For:* v1 said "same commit" across Parquet and SQLite, which cannot be literally true. Journal-first retirement can leave a fence alone, and X-6 shows the baseline never recovers from that.
- *Against:* a new receipt store would duplicate existing behaviour. `begin_paired_repair` durably writes `CORRUPTED/repair_in_progress` *before* Parquet is touched, and commit rejects a superseded generation.
- *Adapted design:* one ordered sequence over existing primitives, a crash-state table, and startup reconciliation that turns every leftover journal entry or fence on a non-expired contract into pending work.
- *Reviewer's crash scenarios:* new bar with stale metadata is **not reachable as a trusted bar** (X-1). A stale receipt clearing a newer fence is prevented only if retirement is bound to captured fence IDs, which the API supports (`allowed_fence_ids`) but the prototype did not use. This is now mandatory.
- *Addition:* fetch and compare **before** opening a repair. Otherwise each check would hide a good bar while waiting for REST (X-3).

**DR-002 — alerts**
- *For:* the fallback list is real, and the outbox key ignores `alert_kind`.
- *Correction to the review:* it states an opposite-direction correction creates a second row. That holds for the raw outbox (X-9). Through the BT7H path the zone claim blocks it, so nothing is sent (X-7). The outcome is a lost correction, not a duplicate.
- *Timing:* the review asks whether +10 s originals are acceptable. In X-10, no late trade touching a `135m` close fell between 10 and 30 s. Waiting to +30 s would cost 20 s on every alert and would have prevented none of the five. **Recommendation: keep +10 s, with a correction.**
- *Adapted design:* capture the revision of each input before reading, re-check it in the SQLite transaction that records the alert, and store corrections under their own key. No schema change is needed for that key.

**DR-003 — absence**
- *For:* two REST responses can omit the same bar for the same reason, and a disconnected hub sees no ticks.
- *Against a richer absence model:* no `15m` bucket in ten days was empty, and only 6 of 11,661 `5m` buckets were. Rules for mixing absent and traded sources would serve a case that has not been observed.
- *Adapted design:* one state, `ABSENT`, always provisional. An absent `15m` withholds its derived bars. An absent `5m` affects only the `5m` chart.

**DR-004 — liveness.** Accepted. Progress is now "a range became verified or a durable barrier was cleared". Telegram delivery is specified as at-least-once with one durable intent per incident, because a crash between sending and recording cannot be made exactly-once.

**DR-005 — scheduling**
- *For:* X-11 shows v1 missing its own ordering rule.
- *Against reserved capacity:* one permanently idle slot leaves three workers, so seven requests need three rounds instead of two. The work-conserving version is calculated, not measured, at 10 + 2 × 5.7 = **+21.4 s**.
- *Adapted design:* a priority queue where reconnect work ranks first when present and no slot is held empty.
- *Addition:* each `15m` request also covers the previous three hours. It costs no extra request and would re-read the bars in the 106 s and 149 s cases at the next quarter hour.

**DR-006 — calendar.** Accepted. Calendar rows become sourced data per product and date. CME finalises hours about two weeks ahead, so 2027 hours cannot be hard-coded now (X-16).

**DR-007 — packets and rollback**
- *For:* v1 had no evidence for its rollback claim. X-14 now supports it for Phase 1 data only.
- *Against a fully legacy P1-A:* X-15. The release predicate passes, but `contract_had_gap` keeps the contract `DEGRADED` and the watchdog relaunches recovery every 15 s.
- *Adapted design:* split P1-A. **P1-A1** is the legacy-safe settlement fix the reviewer wants. **P1-A2** changes one rule: an empty `1m` minute no longer degrades a contract when the `5m` and `15m` bars covering it are verified. D7 already approves this; only its timing moves.

**DR-008 — acceptance.** Accepted. The 18 failing tests are now listed by name with a disposition in PLAN Appendix A.

### B.2 Recommendations and claims not adopted

| Item | Reason | Would change with |
|---|---|---|
| New durable receipt store or cross-store transaction (`DR-001`, one of the reviewer's options) | Existing markers already fail closed at both crash points tested | A crash test showing a trusted bar with wrong data |
| P1-A keeps all legacy release rules (`DR-007`) | The incident would continue (X-15) | Evidence that `6B` reaches `LIVE` without P1-A2 |
| Permanently reserved reconnect capacity (`DR-005`) | Slower for every normal burst; priority gives the same protection | A measured reconnect delayed beyond one request |
| Aggregation rules for mixed verified/no-trade sources (`DR-003`) | No observed case; withholding is safer | An `ABSENT` `15m` bucket in live operation |
| "Different direction can create another row" as a BT7H outcome (`DR-002`) | Blocked by the zone claim (X-7) | — |

---

## C. Alternative Solution Comparison

| Decision | v1 | Reviewer | Selected | Why |
|---|---|---|---|---|
| **Settlement** | Bar and coverage "in the same commit" | Receipt, or logical atomic commit with replay | Existing paired repair, fixed order, startup reconciliation | Same guarantee as the logical commit, least new code, already partly tested |
| **Alert timing** | Send at +10 s, correct later | Same, or wait for +30 s | +10 s, separate correction key, zone released on retraction | +30 s adds delay without evidence of benefit; without a key, corrections are lost |
| **Empty bucket** | Terminal `NO_TRADE` | Positive proof or reopenable absence | Reopenable `ABSENT` only | Correct in both cases, simplest model |
| **REST scheduling** | Concurrent, `15m` listed first | Due queue with reserved capacity | Priority queue without idle slot | Finishes at +21.4 s (calculated) against +27.6 s reserved and +33.2 s v1 (both simulated) |
| **P1-A scope** | Fix everything, reach `LIVE` | Legacy-safe only | A1 legacy-safe, then A2 for the `1m` rule | Reviewable in small steps and still ends the incident |
| **Rollback** | Config switch | Compatibility matrix or restore | Both, chosen by phase | Restoring data also discards later writes, so it is the last resort |

| Selected design | Correctness | Performance | Resources | Complexity | Compatibility | Effort | Risk |
|---|---|---|---|---|---|---|---|
| Settlement | Fail-closed | One extra comparison per check | Small table | Low | Legacy ignores the new table | Medium | Low |
| Alerts | Corrections delivered | Same normal delay | Negligible | Medium | No outbox schema change | Medium | Changes when a zone can alert again (approved, O-3) |
| Scheduling | Out-of-order results rejected | Best of the three | Same or fewer requests | Medium | Internal | Medium | Busy hours unmeasured |

**Dimensions not applicable:** licensing, vendor migration and new platforms. The design adds no dependency, language or service.

---

## D. Validation and Benchmark Plan

### Mandatory before the packet it gates

| ID | Hypothesis | Baseline → candidate | Workload and method | PASS | Decision rule | Gates |
|---|---|---|---|---|---|---|
| V-1 | A `1m` gap covered by verified `5m` and `15m` can stop degrading the contract without weakening other guards | Current rule → P1-A2 rule only | Snapshot replays for `6B`, `6A`, `MYM`, plus the 15 tests in Appendix A | All three `LIVE`; every non-`1m` assertion passes unchanged | FAIL → return the rule to P2-A and state that Phase 1 does not end the incident | P1-A2 |
| V-2 | The store can refuse `COMPLETE` for an in-session bucket with no bar | Current commit → checked commit | Rerun the X-5 checker over the suite | 0 unexplained commits; each fixture change cites a reason | FAIL → fix the caller, not the check | P1-A1 |
| V-3 | Every crash point recovers | Current → settlement order | Real process kill between each step, for bars present and absent, plus a newer writer | No false `COMPLETE`; `R04` refuses until settled; expired fences unchanged | Any FAIL blocks | P1-A1, P2-B |
| V-4 | CME hours for FX and metals | App calendar → sourced rows | Official CME schedule per product and date, archived with its URL and retrieval date | Source obtained for each changed row | No source → row stays "unconfirmed" and is not changed | P1-D |
| V-5 | Old code runs safely on new state | Baseline → Phase 1 data, then Phase 2 tables | Snapshot replay in both directions, and an interrupted backfill | No crash, no bar loss, no false `COMPLETE` | FAIL → that phase requires offline restore | P1-B, P2-B |
| V-6 | The queue holds the target | X-11 → work-conserving queue | Fake server at 1.3, 5.7 and 8 s, with 429s, partial, repeated and out-of-order replies | First `15m` checks by +25 s at 5.7 s latency; no older result applied | FAIL → reduce `5m` checks before raising concurrency | P2-C |

Each replay or simulation in this list ran in under about two minutes during this round. V-4 depends on CME publishing; the first deadline is before 2027-01-18.

### During live acceptance

| ID | Question | Method |
|---|---|---|
| V-7 | F-7: what marked `MYM` 03:45Z `COMPLETE` | Log caller, generation and stored-bar inventory whenever the V-2 check refuses a commit |
| V-8 | Timing in busy US hours | Close-to-fetch, commit and send times for 5 sessions, reported against all expected bars |
| V-9 | A real socket drop inside a `15m` bar | Observe the next natural drop; do not force one on the live account |

### Optional later
- Deriving `15m` checks from `5m` replies (they matched 14 of 14) to halve the burst. Not adopted: it removes the independent `15m` source that D2 relies on. Reconsider if V-8 fails.

---

## Cross-Recommendation Synthesis

- **One table serves four findings.** The settlement record answers `DR-001` (generation), `DR-003` (inventory), `DR-004` (oldest uncertainty) and `DR-008` (denominator).
- **Order dependency:** `DR-006` must land before the backfill, and `DR-003` before the release rule changes.
- **Conflict resolved:** `DR-007` (keep legacy guards) conflicts with ending the incident. P1-A2 is the smallest exception.
- **Shifted bottleneck:** a longer `15m` window increases reply size, not request count. V-6 must use realistic reply sizes.
- **Combined risk:** alerts now depend on REST, the queue and the record. A failure in any of them holds alerts, so held and suppressed alerts must be visible, not only logged.

---

## G. Decision Log and Change Summary

| Finding | Disposition | SPEC v2 | PLAN v2 |
|---|---|---|---|
| DR-001 | ADAPT | 5.3, 5.4, INV-4, INV-7, INV-11, INV-12 | P1-A1, P2-B |
| DR-002 | ADAPT | 7, INV-13, INV-14 | P2-D |
| DR-003 | ADAPT | 5.1, 5.2, INV-1 | P2-B, P2-C |
| DR-004 | ACCEPT | 8, INV-6, INV-8 | P1-C, P2-E |
| DR-005 | ADAPT | 6, INV-3, INV-15 | P2-C |
| DR-006 | ACCEPT | 9, INV-10 | P1-D, P1-B |
| DR-007 | ADAPT | 5.5, 10 | P1-A1, P1-A2, rollback section |
| DR-008 | ACCEPT | 11 | Acceptance, Appendix A |

**Rejected as whole findings:** none. **Deferred:** later-holiday calendar rows, until CME publishes them (V-4). **Pending validation:** V-1 to V-6.

**Newly identified in this round**

| ID | Improvement | Evidence |
|---|---|---|
| N-1 | Compare before opening a repair, so checks do not hide good bars | X-3 |
| N-2 | A retracted alert must release its zone | X-8 |
| N-3 | `15m` requests re-read the previous three hours at no extra request | X-10 |
| N-4 | Enforce "no `COMPLETE` without a bar" in the store, not in each caller | X-4, X-5 |
| N-5 | The `1m` status rule must change in Phase 1 | X-15 |

**Approved decisions changed by the Owner:** D3 for `5m` only (O-4). D7 is unchanged but takes effect earlier (O-2).

**Corrections to v1:** the claims that P1-A alone returns `BP6` to `LIVE`, and that rollback needs only a configuration change, are withdrawn.

### Documents for the reviewer

| Document | Full path |
|---|---|
| Counter-review (this file) | `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\12-feed-degraded-resilience-counter-review.md` |
| SPEC candidate v2 | `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\12-feed-degraded-resilience-spec-candidate-v2.md` |
| PLAN candidate v2 | `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\12-feed-degraded-resilience-plan-candidate-v2.md` |
| Original SPEC/PLAN v1 (unchanged) | `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\12-feed-degraded-resilience-spec-plan.md` |
| Original review request (unchanged) | `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\12-feed-degraded-resilience-spec-review-request.md` |
| Final review request | `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\12-feed-degraded-resilience-final-review-request.md` |
| Independent review | `C:\Users\Admin\Downloads\TP-20261230-01-feed-degraded-resilience-independent-review.md` |
| Prior decisions on expired fences and 1d padding | `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v6.md` |

---

## H. Final Readiness Assessment

**Status: `READY_FOR_FINAL_REVIEW`**

The Owner approved all five open decisions on 2026-12-30, as recommended. This is not implementation approval.

| ID | Decision | Approved |
|---|---|---|
| O-1 | Add P1-C (storage flags and load) and P1-D (calendar) to scope | Yes |
| O-2 | Apply the approved `1m` rule (D7) in Phase 1 instead of Phase 2 | Yes; without it the incident continues |
| O-3 | Keep alerts at +10 s and send a correction if the bar later changes the signal. A retracted alert frees its zone, so the next touch can alert | Yes |
| O-4 | Drop the separate +30 s check for `5m`, which gates no alert; the next `5m` request re-reads it instead | Yes; it halves the +30 s burst |
| O-5 | If an alert is suppressed after 10 min, the zone still counts as touched | Yes; the touch did happen |

The backfill write run keeps its own Owner gate, after the dry-run report.

**Before implementation approval**
1. The independent reviewer re-checks the v2 documents and closes or keeps DR-001 to DR-008.
2. Any remaining blocker is resolved in the documents.
3. The Owner approves implementation, starting with P1-A1.

V-1 must pass before P1-A2 is packetized. Other validations gate their own packets.

This counter-review does not replace the independent review or any `G0`–`G5` gate.
