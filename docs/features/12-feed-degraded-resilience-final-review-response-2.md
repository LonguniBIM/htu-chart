# Feature 12 — Response to Final Review, Round 2

- **Task:** `TP-20261230-01`
- **Answers:** `TP-20261230-01-feed-degraded-resilience-final-review-round-2.md` (`REVISION_REQUIRED`)
- **Reviewed package:** SPEC v3 `18bb8be9…d80d`, PLAN v3 `5bd6bf15…c40d`. Both are kept unchanged.
- **New pair:** `12-feed-degraded-resilience-spec-candidate-v4.md`, `12-feed-degraded-resilience-plan-candidate-v4.md`
- **Baseline:** `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`
- **Status:** submitted for final review round 3. No product code, database or live setting was changed. **Implementation is not authorized.**

**Three points to read first**
1. **P1-A2 has a new design.** v3 made the contract really `LIVE`. Tested against the old alert behaviour, that changed which closes may alert. v4 changes only the published state (Z-2 to Z-5).
2. **The two unexplained failures are test timing.** The baseline fails in the same way under the same delay (Z-1).
3. **The P1-A1 prototype still breaks five baseline tests** in its batch path. They must pass unchanged on the candidate and are now acceptance items.

How to read the evidence column: **Run** = executed in a scratch copy. **Code** = checked by reading the baseline only. **Candidate** = can only be checked on the implementation; it is not a result.

---

## 1. Dispositions

| ID | Disposition | What changed in v4 | Where | Evidence now | Still to be shown |
|---|---|---|---|---|---|
| DR-001 | ACCEPT the notes (closed in round 2) | The equal path is one synchronous block, includes the journal lock, and never awaits `read_bars`. Both recovery paths are named, with timeout and validation | SPEC 5.3; PLAN P1-A1 | Code; Y-1 | Candidate: V-2, V-3a, five F03 tests |
| DR-002 | ACCEPT; your BT7H correction is noted | Solved together with DR-NEW-006 | SPEC 7.3, 7.4 | Run (model): Z-11 | Candidate: V-5c on the real dispatcher |
| DR-003 | ACCEPT | Known-empty rows are never pruned and keep their evidence. No bar and no row means "record missing" and is refused. Reopening writes row, revision and watermark in one transaction | SPEC 4.3, 5.1, INV-22; PLAN P2-B | Code; row count from the snapshot | Candidate: P2-B, V-3c |
| DR-004 | ACCEPT | No 14-day limit: a durable scan floor, one fence from the floor to now, bounded resumable work. Trusted means `COMPLETE` **and** a stored bar | SPEC 5.4, 8.3; PLAN P1-C | Run (count on the snapshot): Z-13 | Candidate: V-3b, including a 40-day outage |
| DR-005 | ACCEPT | Solved together with DR-NEW-005 | SPEC 6 | Run (simulation): Z-7 to Z-9 | Candidate: V-6b |
| DR-006 | Closed by validation; DEFER to V-4 | No change. A row without a CME source stays inactive | SPEC 9 | None: CME hours are **not** established | V-4 for each changed row |
| DR-007 | ACCEPT | Rollback refuses while a `storage_reopen` fence exists. Merge order and precedence for ledger, claims, released zones and outbox; no `PENDING` row is brought back | SPEC 10; PLAN 5 | Code | Candidate: V-5a, V-5b, V-5c |
| DR-008 | ACCEPT | Separate loss limits beside the p95. An outage cannot turn another failure into *inconclusive*. Appendix A is redone | PLAN 4, Appendix A | Run (suite): Z-4 | Soak |
| DR-NEW-001 | ACCEPT the note (closed in round 2) | "Valid reply" now covers pages, truncation, range start and range end | SPEC 4.4; PLAN P2-B | Code | Candidate: P2-B fixtures |
| DR-NEW-002 | ACCEPT | Solved together with DR-NEW-007 | SPEC 9 | Run: Z-12 | Candidate: V-10 |
| DR-NEW-003 | ACCEPT | Ticks are routed by trade time, the close comes from the latest trade time, volume has a stated range, REST replaces everything | SPEC 4.4; PLAN P2-B | Run (model): Z-10 | Candidate: P2-B handover tests |
| DR-NEW-004 | ACCEPT the finding, ADAPT the remedy | Default-deny classification, obligations that keep their cause, published state separate from operational state | SPEC 5.5, INV-19; PLAN P1-A2 | Run (prototype): Z-1 to Z-6 | Candidate: V-1b |
| DR-NEW-005 | ACCEPT | One permit authority for REST and login; permit per attempt; cancellation, 429, minimum service and wait limit defined | SPEC 6, INV-21; PLAN P2-C | Run (simulation): Z-7 to Z-9 | Candidate: V-6b |
| DR-NEW-006 | ACCEPT | An obsolete `UNCERTAIN` original is retired in the same transaction that queues its correction. The dispatcher asks the ledger. An occupied target group changes nothing | SPEC 7.3, 7.4, INV-20; PLAN P2-D | Run (model): Z-11 | Candidate: V-5c |
| DR-NEW-007 | ACCEPT the finding, ADAPT the remedy | A marker is written before the first change. Instead of gating each reader, the app refuses to start, and the work happens on a copy that is swapped in | SPEC 9; PLAN P1-B | Run (real stores, real process kill): Z-12 | Candidate: V-10; V-4; V-5a |

No finding is disputed.

### The two adaptations

**DR-NEW-004.** You asked to keep the old alert decision beside a new `LIVE` state and to apply it at every tag, callback and delivery point. That means patching each place that reads the state, and missing one changes alerts. v4 turns it around: the state those places read does not change, and only the status output gets a new value. There is nothing to restore after a restart. The price is that recovery passes on quiet contracts continue in Phase 1, as today.

**DR-NEW-007.** You proposed a barrier for affected readers until data, coverage and version are published together. Files and SQLite cannot be published in one transaction, and per-bucket commits become visible one by one. A swapped folder makes everything visible at once.

---

## 2. New Evidence

Scratch copies of the baseline and of the 2026-12-30 03:44Z snapshot. "A1" and "A1+A2" are prototypes, not candidates.

| ID | Test | Result | Limit |
|---|---|---|---|
| Z-1 | The two failures from `sz_1.txt`, same test file on baseline, A1 and A1+A2 | Same failures on all three under the same delay; detail below | One machine |
| Z-2 | v4 rule on A1+A2: classification, obligations, published state | Built and used for Z-3 to Z-6 | Prototype |
| Z-3 | **Alert parity:** 23 replays, A1 against A1+A2 | All 23 identical in close events, tags, allow or block decision, permission timeline and REST calls | Simulated ticks and REST; detail below |
| Z-4 | Full backend suite, A1 and A1+A2 | The same 8 tests fail on both; PLAN Appendix A | Prototype code; scratch folders |
| Z-5 | v3's rule in the same replays | Different: `6B` 34 closes allowed instead of 48; `6B`+`6A` 98 instead of 117. **Rejected** | As Z-3 |
| Z-6 | Verdict against each invalidation: state write, both generations, hub, subscription, storage, overflow, corrupt commit, writer, restart | Published state falls back to the operational state in all 11 cases | Unit level |
| Z-7 | Shared permits with the real REST client and real login service: 12 requests, four 401s together | All succeed with one new login, never more than 4 HTTP calls. With a permit held for the whole job: deadlock. No permit lost in 300 random cancellation orders. Continuous high-priority load: 8 of 8 chart requests served, 0 of 8 without the minimum-service rule | Fake server |
| Z-8 | Timing with login, chart bursts and token rejection, 24 cases | `15m` first checks at 5.7 s latency: +21.5 s, or +28.5 s when all tokens are rejected. Second checks up to +98.5 s. Chart requests refused after 45 s: 1 at 5.7 s, up to 18 at 8 s | Fake server, compressed time; no `1d`, no merging |
| Z-9 | Today's total timeout with one slot | Requests time out while still waiting for a permit | Scaled times |
| Z-10 | Reconnect inside a bar, 20,000 random sequences in each of 4 settings | Wrong close: v3 about 11%, v4 0%, or 0.12% if the REST partial lags by up to 5 s. True volume outside v4's stated range: 0%, or about 2.2% with that lag | Model, not the real bar builder |
| Z-11 | Every order of up to seven steps of send, result, crash and signal change, on SQLite tables | v3 rules: 540 of 1,064 orders send an obsolete original. v4: 0 of 1,056. The first v4 draft failed 164 orders; the startup rule in SPEC 7.4 fixes them | Model of the tables, not the real dispatcher |
| Z-12 | Calendar command with the real SQLite and Parquet stores, process killed at every step | v3 order: a reader accepts mixed data after 3 of 5 kills. v4: never; resume worked at 10 of 10 interrupted steps, abort at 7 of 7 | 3 buckets, one contract; no power loss. Running the prototype again after it had finished fails; SPEC 9 step 0 covers this and is not tested |
| Z-13 | 21 days, 6 contracts: expected buckets without `COMPLETE` and a stored bar | `COMPLETE` without a bar: 12 `15m` (all `MYM`), 7 `5m`. `5m` marked `PROVIDER_GAP` without a bar: 1,873. No coverage at all: 773 `5m` on `6A` | Read-only snapshot |

### Z-1: the two failures

- **Test file:** `backend/tests/test_signalr_recovery_f03.py`, SHA-256 `a2bba0bc8bb773a5344e806861728faab0222f12e1995db469eef91ac9065258` on all three trees.
- **Cause:** both tests wait a fixed 50 ms (`asyncio.sleep(0.05)`) and then read a counter that background work is still filling.

| Test | Condition | Baseline | A1 | A1+A2 |
|---|---|---|---|---|
| Both | No load, 5 runs | 5 pass | 5 pass | 5 pass |
| `…bounded_recovery_queue_overflow_increments…` | +12 ms per tick, 3 runs | `1 == 7` ×3 | `1 == 7` ×3 | `1 == 7` ×3 |
| Same | +6 ms per tick, 3 runs | `5 == 7` ×3 | `5 == 7` ×3 | `5 == 7` ×2, `4 == 7` ×1 |
| Same | +12 ms, test waits 1.5 s, 3 runs | 3 pass | 3 pass | 3 pass |
| `…watchdog_retry_login_keeps…` | +60 ms per executor call | `0 >= 1` | `0 >= 1` | `0 >= 1` |
| Same | +30 ms, test waits 0.5 s | 1 pass | 1 pass | 1 pass |

`1 == 7` and `0 >= 1` are the exact messages in `sz_1.txt`. Commands, run from the scratch folder with `<tree>` = `base`, `a1` or `a2p`:

```text
SLOW_TICK=12 bash pair1.sh <tree> 0  ""  bounded_recovery_queue_overflow_increments
SLOW_TICK=12 bash pair1.sh <tree> 0  1.5 bounded_recovery_queue_overflow_increments
             bash pair1.sh <tree> 60 ""  watchdog_retry_login_keeps
             bash pair1.sh <tree> 30 0.5 watchdog_retry_login_keeps
```

This shows that delay alone produces both failures without the A2 rule. The original round 2 run cannot be replayed, so its load is inferred.

### Z-3: alert parity

Each replay runs 40 or 60 minutes from real snapshot bars at 10-second steps, with the watchdog, `15m` closes through +30 s and a restart at 80%.

| Set | Replays |
|---|---|
| No fault: `6B` (2 windows), `6B`+`6A` (2 windows), `MES` as control | 5 |
| Batch recovery forced | 2 |
| Failed request, truncated, `provider_gap`, invalid bar, missing `5m`, late trade, rejected tick; each for `6B` and for `6B`+`6A` | 14 |
| Missing `5m` for `6B` in two more windows | 2 |

- **Published state:** in the first `6B` window `DEGRADED` steps fall from 26 to 5 of 360, in the forced batch run from 28 to 3. With a missing `5m` that matters it stays `DEGRADED` (213 to 210, and 215 to 212 with two contracts). In two of the four missing-`5m` replays the removed bar had no effect on either tree, so they add no evidence for that fault.
- It was never `LIVE` while a fault obligation was open.
- **P1-A1 by itself raises the number of closes allowed to alert** in that `6B` hour from 4 (baseline) to 48, because the contract really recovers. The alert condition is unchanged.
- **Not covered:** the real alert service, outbox and Telegram were not run. The decision was read from `is_contract_live_alerts_enabled` and the event tag. Recovery took no simulated time.

---

## 3. Your other notes

| Note | Answer |
|---|---|
| P1-C: list or settle fences before reverting | Settle. Listing is not enough (SPEC 10) |
| P1-B may leave data outside its inventory before the P2-B floor | The inventory starts no later than that floor (PLAN P1-B) |
| Ranges still blocked at conversion | They stay refused (PLAN P2-B) |
| V-3b cases: marker identity, generic retirement, chart and scanner writes, double startup, rollback | Added (PLAN P1-C, V-3b) |
| Report first checks, second checks and chart waits separately | Done (SPEC 6, V-6b) |

## 4. Planner's choices for review

| # | Choice | Reason |
|---|---|---|
| C-6 | Quiet contracts keep their recovery passes in Phase 1 | Needed to keep alerts identical (O-6) |
| C-7 | An excused minute without a later bar is allowed only until 30 s after its `5m` close | Requiring a later bar at once would leave `6B` unproven 11.9% of the time and `6A` 4.1% |
| C-8 | After the first P1-C start, contracts stay `DEGRADED` until the 14-day scan ends | Honest and one-time; its length is measured before landing |
| C-9 | A chart request that waits 45 s gets a visible error | The alternative is an unlimited queue |
| C-10 | The app does not start after an interrupted calendar run until it is resumed or aborted | No reader can see mixed data |

## 5. Not established

- CME hours (V-4), power loss, timing in busy US hours, the writer in F-7.
- Whether `provider_gap` can be set for a reply that is in fact complete. v4 treats it as a fault, so the result is a false `DEGRADED`, not a hidden error.
- Everything marked *Candidate* above.
