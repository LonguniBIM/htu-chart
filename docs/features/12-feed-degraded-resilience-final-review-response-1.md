# Feature 12 — Response to Final Review, Round 1

- **Task:** `TP-20261230-01`
- **Answers:** `TP-20261230-01-feed-degraded-resilience-final-review-round-1.md` (`REVISION_REQUIRED`, 11 open)
- **Reviewed package:** SPEC v2 `fb7a14fc…879e`, PLAN v2 `f497edf6…b201`. Both are kept unchanged.
- **New pair:** `12-feed-degraded-resilience-spec-candidate-v3.md`, `12-feed-degraded-resilience-plan-candidate-v3.md`
- **Baseline:** `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`
- **Status:** `READY_FOR_FINAL_REVIEW` (round 2). No product code, database or live setting was changed.

All 11 findings are accepted in substance. One sub-claim is corrected (section 3).

---

## 1. Dispositions

| ID | Disposition | What changed | Evidence | Where |
|---|---|---|---|---|
| DR-001 | ACCEPT | Both settlement paths now end in the existing repair receipt as proof. The equal path re-reads the bar and checks the data stamp and coverage snapshot under the locks. Only proven spans are retired. `R04` also covers cache hits and publication. The store check is limited to this feature's write paths and closed canonical buckets | Y-1, Y-6 | SPEC 4.3, 5.3, 5.4; PLAN P1-A1, V-2, V-3a |
| DR-002 | ACCEPT, one correction | Inputs are checked by data stamp, coverage and settlement revision under the commit lock. New durable alert ledger with event identity, parent link and delivery states. A released zone needs a strictly later bar | Y-2, Y-3 | SPEC 7.2–7.4; PLAN P2-D, V-5c |
| DR-003 | ACCEPT | Durable watermark, so a newer verified bar cannot hide an older hole. Cutover floor. Rules for reopening a known-empty `5m`. An absent `1d` holds only `1d` users. Size and pruning defined | Code reading | SPEC 5.1, 5.2; PLAN P2-B, P2-C |
| DR-004 | ACCEPT | Phase 1 uses existing fences and a calendar scan, not the Phase 2 table. Each situation has a named clock and visible outcome | Code reading | SPEC 5.4, 8.1, 8.3; PLAN P1-C, P2-E |
| DR-005 | ACCEPT | One priority admission **inside** the REST client, shared with chart requests, with a short boundary window. Rules for look-back, the second check, `1d` priority and merging | Y-4, Y-9 | SPEC 6; PLAN V-6a, V-6b |
| DR-006 | ACCEPT; V-4 still open | The effect on `1d` padding is now bounded and tested at the edges. Rows without a CME source are not activated | Y-5 | SPEC 9; PLAN P1-D, P1-B |
| DR-007 | ACCEPT | V-1 is split into a pre-packet spike, now done, and a landing check. The rule filters by cause where the gap is found, in both recovery paths. V-5 covers alert and claim state | Y-7, Y-8 | SPEC 5.5, 10; PLAN P1-A2, V-1b, V-5a–c |
| DR-008 | ACCEPT | A listed reason no longer passes a target. Undelivered alerts count as infinite delay. Fewer than 20 alerts means "not established" | — | PLAN section 4, Appendix A |
| DR-NEW-001 | ACCEPT | Release needs a confirmed subscription and a finished reconnect window | Code reading | SPEC 4.2, 4.4, 5.5, INV-16 |
| DR-NEW-002 | ACCEPT | Calendar rows ship inactive. Only the offline P1-B command activates a version that affects stored data, as its last step | — | SPEC 9, INV-18; PLAN P1-D, P1-B |
| DR-NEW-003 | ACCEPT | The mid-bar rule from v1 is restored, with explicit overlap handling | — | SPEC 4.4; PLAN P2-B, P2-C |

---

## 2. New Evidence

All runs used scratch copies of the baseline and of the 2026-12-30 03:44Z snapshot.

| ID | Test | Result | Limit |
|---|---|---|---|
| Y-1 | Compare a bar, let a newer writer replace it, then retire by captured fence ID and `COMPLETE` | The fence was removed although the stored close had changed from 2 to 8. With the existing coverage-snapshot check, removal was refused | Store level, one process |
| Y-2 | Parquet-only write inside an evaluated range | Coverage generation unchanged; data stamp changed | Same |
| Y-3 | Delete a delivered alert's claim, evaluate the same bar again, then a later touch | The same bar takes the claim without a new outbox row; the later touch gets no alert. With the opposite direction, the same bar creates a second original | Store level; claim deleted by SQL |
| Y-4 | v2 queue above the real client's semaphore, with 0 / 4 / 8 / 16 chart requests already waiting, 5.7 s latency | `15m` first checks done at +21.6 / +27.4 / +33.1 / +44.7 s | Fake server, compressed time |
| Y-5 | `1d` padding with the two corrected closes, all spans on a 15-minute grid | 957 (`6E`) and 1,910 (`MGC`) spans change. All start or end between the old and new close; 0 others | Two sessions |
| Y-6 | X-5 repeated with exact spans, canonical bucket ends and respect for an explicit empty span list | 31 commits in 17 tests, all in fixtures. X-5's 29 was not inflated by the fallback you named | Checked after commit; ignores `1m` |
| Y-7 | Spike of the `1m` status rule (SPEC 5.5) | Below | Built on the P1-A1 prototype |
| Y-8 | One `5m` bucket with no trade, all other bars present | `DEGRADED` for 10 passes (`MYM`) and 12 passes (`6B`) at one-minute steps, then `LIVE` | Minutes after 03:45Z are synthetic |
| Y-9 | Selected admission inside the real client; chart traffic of 0, 12 or 20 requests a minute plus a burst of 8 | `15m` first checks at +12.8 s, +21.6 s and +26.1 s for 1.3, 5.7 and 8 s latency, the same at each chart load. Longest chart wait 13.6, 32.6 and 48.6 s | Fake server; no 429, paging or `1d` |

### Y-7 in detail

| Variant | Healthy replay | Missing `5m` or `15m` | Suite |
|---|---|---|---|
| v2 text: every covering bar verified | `DEGRADED`: the covering `15m` bar is still open | Reported | Not used |
| Forgive every `1m` gap covered by closed bars | `LIVE` | Reported | **Unsafe:** failed requests and rejected bars also became `LIVE` |
| Tagged by cause, no grace | `LIVE`, except one pass just after a `15m` close | Reported | 17 known failures |
| **Tagged by cause, 30 s grace (selected)** | `LIVE` on every pass | Reported, within 30 s of close + one pass | 17 known + 1 new |
| Selected, plus judging an empty `5m` by its `15m` bar | No improvement on Y-8 | Reported | 1 more regression; **rejected** |

**So v2's rule would not have worked.** This is the main change to P1-A2. The replays cover `6B`, `6A` and `MYM` through the single-contract path. The spike also edits the batch path, which only the suite exercised. The unchanged alert gate in SPEC 5.5 is **specified but not in the spike**; V-1b tests it.

---

## 3. Correction to the Report

**DR-002, "two zones can share the raw tuple":** not for BT7H. Its `strategy_version` already contains the zone ID, and two zones on one bar and direction produced two outbox rows (Y-3 script). The ledger key includes the zone anyway, so the requested test stays.

---

## 4. Planner Choices Not Taken From the Report

These follow from D1–D10 and O-1–O-5 but are new wording. The Owner is told about each.

| # | Choice | Reason |
|---|---|---|
| C-1 | In Phase 1 a contract can be `LIVE` while its alerts stay held by a `1m` gap, as today | Opening alerts before D8's REST check exists would add unverified alerts |
| C-2 | Chart and background requests share one of four slots for up to 23 s after each `15m` close | Needed for the timing target; charts can wait longer, about 33 s in the worst simulated case at 5.7 s latency |
| C-3 | A failed Telegram delivery keeps its zone claim, as today | O-3 frees the zone only for a retracted alert |
| C-4 | A case or price change with the same direction sends no correction | O-3 speaks of a changed signal |
| C-5 | A provider outage during the soak makes the result inconclusive, not failed | It is neither a pass nor a defect of the app |

---

## 5. Still Open

| Item | Gate |
|---|---|
| Official CME hours for the two past sessions | V-4, before P1-B writes. Without them the rows stay inactive |
| Real process kill and power loss | V-3a for kill. Power loss is not tested |
| What marked `MYM` 03:45Z `COMPLETE` (F-7) | V-7, observation |
| Busy-hour latency, real 429 and paging | V-6b, V-8 |
| Rollback of Phase 2 and alert state | V-5b, V-5c, on real fixtures |
