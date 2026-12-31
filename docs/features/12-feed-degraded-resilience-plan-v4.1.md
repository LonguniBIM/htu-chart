# Feature 12 PLAN — Feed `DEGRADED` Resilience (v4.1, consolidated)

- **Status:** consolidation of approved changes, not a new design. The document as a whole is not approved (v4 is `ESCALATED`, 3 of 3 review rounds used). The Owner decisions O-1 to O-7 are approved. **Implementation is not authorized:** no packet may be dispatched.
- **Date:** 2026-12-30
- **Base SHA:** `ebd6a1d5a8fedf930a6e337b6b39e124c1800391`
- **SPEC:** `12-feed-degraded-resilience-spec-v4.1.md` (section numbers below refer to it)
- **Content:** `12-feed-degraded-resilience-plan-candidate-v4.md` with the five approved patches applied: `erratum-p1-a1.patch`, `erratum-p1-a2.patch`, `erratum-p1-a2-r2.patch`, `erratum-p1-a2-r3.patch`, `erratum-p1-a2-r4.patch`. The approved combined text has SHA-256 `2503b1ee715930aec14f86e9d9dfae3c1e5c9ec8191a09a2e8778e7ca623c2a3`. Only this header is new. Everything from the first `---` line to the end is byte-identical to that text (SHA-256 of that part: `5d839dc3aef8df0cce75c6f9b7425348bb48b916c498874c4cc4f87da32229af`)
- **Kept unchanged:** the v4 documents, the patches and all earlier versions
- **Evidence:** `X-n` in `12-feed-degraded-resilience-counter-review.md`; `Y-n` in `12-feed-degraded-resilience-final-review-response-1.md`; `Z-n` in `12-feed-degraded-resilience-final-review-response-2.md`; P1-A2 revisions in the `12-feed-degraded-resilience-p1-a2-r*-review-request.md` files
- **Validations `V-n`:** Appendix B, which replaces the counter-review's list

**Packet status on 2026-12-30.** Sources: the two design approvals, and the readiness table of final review round 3 for the other packets.

| Packet | Design | Task Packet can be written | Open before that |
|---|---|---|---|
| **P1-A1** | **Approved** | Yes | — |
| **P1-A2** | **Approved** | Yes | — (P1-A1 merges first) |
| P1-C | Not approved separately | Yes, per reviewer | — |
| P1-D | Not approved separately | Yes, inactive version and mismatch reports only | — |
| P1-B | Not approved | Dry run only, after its manifest scope is fixed | DR-NEW-002, DR-NEW-007 |
| P2-B | Not approved | No | DR-NEW-003 |
| P2-A | Not approved | No | P2-B contract |
| P2-C | Not approved | No | DR-005, DR-NEW-005, reconnect contract |
| P2-E | Not approved | No | P2-C and P1-C contracts |
| P2-D | Not approved | No | DR-002, DR-007, DR-NEW-006 |
| P2-F | Not approved | No | State and diagnostics contracts |
| P2-G | Not approved | No, deferred | Passed soak, Owner decision |

**The text of the packets with open findings is still the v4 text.** The findings are described in the round 3 review, not corrected here.

---

## 1. Sequence

```text
Phase 1   P1-A1 -> P1-A2 -> P1-C -> P1-D -> P1-B dry run -> [Owner gate] -> P1-B write
Phase 2   P2-B -> P2-A -> P2-C -> P2-E -> P2-D -> P2-F -> soak -> P2-G
```

- All packets touch `LFS`, so they run one at a time through `G0`–`G5`. Every bugfix needs RED on its base SHA and GREEN on the candidate.
- A validation is either a **pre-packet** check, done on a scratch copy before the Task Packet is written, or a **landing** check, run on the candidate commit. A pre-packet result never replaces the landing check.
- A finding in a later packet does not block P1-A1.

**Three separate questions**

| Question | Who decides | Meaning |
|---|---|---|
| Can the Task Packet be written? | Reviewer | The design has no open choice left for the Peer |
| Can the code be merged or activated? | Landing checks, then review of the exact commit | Every *Landing* check in the table has passed on that commit |
| Can work start? | Owner | **Not given for any packet** |


| Packet | Findings | Needs first | Pre-packet | Landing | Owner decision or gate |
|---|---|---|---|---|---|
| P1-A1 | DR-001, 007, 008 | — | — | V-2, V-3a, five F03 tests unchanged | — |
| P1-A2 | DR-007, NEW-004 | P1-A1 | V-1a: done, new design (Z-2 to Z-4) | V-1b | O-2, O-6, O-7 approved |
| P1-C | DR-004, 007 | P1-A1 | — | V-3b | O-1 approved |
| P1-D | DR-006, NEW-002 | — | — | Staging tests | O-1 approved |
| P1-B | DR-006, 007, 008, NEW-002, NEW-007 | P1-A1, P1-D | V-4 for each changed row; V-5a | V-10; rehearsal on a copy | **Open gate:** dry-run report |
| P2-B | DR-001, 003, 007, NEW-001, NEW-003 | Phase 1 | — | V-3c, V-5b | — |
| P2-A | DR-003, 006 | P2-B | — | Packet tests | — |
| P2-C | DR-003, 005, NEW-003, NEW-005 | P2-A | V-6a: done (Y-9, Z-7, Z-8) | V-6b | O-4 approved |
| P2-E | DR-004 | P2-C | — | Packet tests | — |
| P2-D | DR-002, 005, NEW-006 | P2-C, P2-E | — | V-5c | O-3, O-5 approved |
| P2-F | DR-003, 004 | P2-E, P2-D | — | Packet tests | — |
| P2-G | DR-007, 008 | Soak | — | — | **Open gate:** approval to remove the switch |

---

## 2. Phase 1 — Stop the Incident and Restore Data

### P1-A1 — Settlement fix, legacy rules kept
**Scope:** `LFS`, `sqlite_store.py`, tests. The release predicate, `R04` and the `1m` status rule are not changed. No new table.
- Rebuild a derived intraday bucket with no coverage row from complete `15m`, with existing snapshot and generation guards. `1d` is excluded, although `_HTF_15M_ALIGNED_TFS` lists it.
- Fetch a `5m` bucket that overlaps a `1m` gap as native `5m`, instead of deleting it.
- Follow SPEC 5.3 for these buckets: both the equal path and the repair path end in the same settlement proof. Coverage alone records the result.
- **Both recovery paths** get the fix: `_run_contract_recovery_impl` and the batch path. The settlement request runs inside the existing recovery timeout, goes through the same reply validation as other timeframes, and its errors are contained.
- The equal path is one synchronous block on a worker thread. Lock order: dataset quality → SQLite → scoped stamp → journal, as in `LFS:1986-1988` and `:2018-2027`. The bar is read again under the quality lock, before SQLite is locked. It does not await `read_bars`, and no code holds the journal lock while it asks for an earlier lock.
- Rebuild pending work from the Phase 1 markers in SPEC 5.4, except the calendar scan, which belongs to P1-C.
- Add the shared eligibility function (INV-12) and the scoped store check (INV-11). The packet lists each write path the check covers.

**Accept**
- RED→GREEN: late trade with a `1m` gap; reconnect on a quiet contract; restart with a leftover entry; **orphan fence without an entry**; `COMPLETE` without a bar in a covered write path.
- **Equal path:** a newer writer that commits between compare and retire keeps the fence and entry; a Parquet-only change does too; an unchanged bar retires them without opening a repair.
- **Concurrent equal path and retirement** on the same dataset (V-3a): each finishes, or one refuses safely. No thread stays blocked, and a newer entry, fence, bar or proof survives.
- **Partial proof:** an entry over three buckets with two proven keeps the third; a newer journal sequence or fence ID survives; an `unknown_floor` fence is unchanged.
- **Store check boundaries:** open bucket, half-covered bucket, early-close last bucket, off-session fragment and empty span list behave as today.
- Guard tests, GREEN before and after: source replaced during a derived write; expired contract untouched.
- V-2 and V-3a pass.
- **These five tests pass unchanged.** The scratch prototype breaks them, because its batch path has no timeout and skips validation. They define what the candidate must add:
  `test_f03_recovery_timeout_or_error_transitions_to_degraded_and_keeps_alerts_disabled`, `test_f03_htf_volume_overflow_from_1m_bars_quarantined_and_degrades`, `test_f03_unaligned_rest_bar_timestamp_quarantined_and_degrades`, `test_f03_cold_start_covered_htf_bucket_missing_1m_bar_stays_degraded`, `test_f03_cold_start_fully_empty_elapsed_htf_buckets_stay_degraded` (all in `test_signalr_recovery_f03.py`).
- The report states how often alerts are allowed before and after, because recovered contracts alert again (SPEC 5.5).
- Snapshot replays: the **release check** returns `True` for `6B`, `6A` and `MYM`. `LIVE` is **not** claimed here.
- The baseline suite passes, except the V-2 fixtures, each with a written reason.

### P1-A2 — The published state ignores quiet `1m` minutes **[O-2, O-6, O-7]**
**Scope:** SPEC 5.5 only.
- Record a cause and range at each place that reports a `1m` problem, in the single-contract and the batch path.
- Keep unresolved obligations across passes. Compute the verdict at the end of a pass.
- Store the fault number with each contradicting item. Keep open items in `feed_fault_ledger.json`, written when the fault is recorded, loaded at start, with the number floor and the rule for an untrusted file (SPEC 5.5). Release a minute only by verification after the fault (SPEC 5.5), at the commit of the repair that proves it.
- Add `published_state`, `published_feed_state` and `alerts_held_reason` to the status, on REST and WebSocket. **`contracts[].state` and `feed_state` keep their operational value.** Only the feed label and its tooltip read the new fields.
- Bind the 60 s display exception to its retry and generation, and send `feed_display`, never `feed_status`, when only the label changes.
- **Not touched:** `_can_release_contract_to_live`, `is_contract_live_alerts_enabled`, close tagging, the watchdog flush, retries, write ownership, the outbox and the dispatcher. Also not touched in the browser: indicator refresh, the health store, contract retry and the scanner badge. Static tests on both sides assert that the new fields are written only by the status code and read only by the label (INV-19).

**Accept (V-1b)**
- `6B`, `6A` and `MYM` replay to published `LIVE` on pass 1 and stay so across the next `15m` close, apart from the listed remaining causes: up to about 20 s after a `15m` close, up to about 80 s while a derived bar waits, and an open obligation.
- **Alert parity.** The same replay on P1-A1 and on P1-A1 + P1-A2 gives an identical list of close events with their tags, an identical allow or block decision for each one, an identical permission timeline and the same number of REST calls. With the new fields removed, the status is identical at every step, apart from its sequence number and measured durations. Cases: a `15m` close through +30 s with and without a watchdog pass, restart, single contract, batch path with at least two contracts, and each fault below.
- Each of these keeps the published state `DEGRADED`, alone and together with a quiet minute: invalid or misaligned `1m` bar, truncated reply, `provider_gap`, failed request or sub-range, rejected or discarded tick, uncommitted or replaced repair, `1m` range `CORRUPTED`, gap in another timeframe, overflow, writer drain, unknown cause.
- **Memory of faults:** a fault, then a valid reply that omits the same minute. A rejected tick still blocks; a failed request is cleared only over the range the valid reply covers.
- The verdict disappears on a new generation, any state write, hub loss, unhealthy storage and restart. **Open obligations of contradicting evidence do not.**
- **Display exception:** it ends after 60 s, on a fault during the retry, on a state write, on another retry and on a new generation. Each end reaches the browser without an operational change.
- **A label-only message starts nothing.** Real `App` and WebSocket client, one contract unresolved, one retry in flight:

| Message | Label | Running retry | New contract or status request | Indicator refresh |
|---|---|---|---|---|
| `feed_display` at the end of the 60 s | Changes | Continues and completes | None | None |
| `feed_display` after a new fault | Changes | Continues | None | None |
| `feed_display` with an old sequence or another boot ID | Unchanged | Continues | None | None |
| REST status with the same sequence as the last `feed_display` | Unchanged | Continues | None | None; its operational values **are** accepted |
| **Control:** `feed_status` with an operational change | Changes | Restarted, as today | As today | As today |

- On the server, P1-A1 and P1-A1 + P1-A2 send the same `feed_status` messages in the same order, apart from the new fields, sequence number and measured durations.
- **Only verification after the fault releases a minute:**

| Step | Expected |
|---|---|
| A bar is stored and `COMPLETE`, then a fault is recorded for its minute and for a second one | Both blocked |
| A valid reply omits both, and the pass records `COMPLETE` again from the cache | Both still blocked |
| A valid reply contains the first minute, but the generation changes, a newer repair overlaps or the commit fails | Both still blocked |
| A fault is recorded after the request was sent; the reply contains the minute | Still blocked after this pass |
| A later repair receives and commits the first minute only | First released, second still blocked |

  This runs for each contradicting cause, in the single-contract and the batch path.
- **A restart releases nothing.** Each start is a new process on the same data folder. The label is checked, not only the list of obligations: another quiet minute keeps the contract operationally `DEGRADED`, so a lost obligation would show as `LIVE`.

| Step | 14:50 | 14:52 | Label |
|---|---|---|---|
| Both bars are stored and `COMPLETE`. Then a fault is recorded for both, **without** a `CORRUPTED` mark and with an orderly stop | Blocked | Blocked | — |
| **Restart.** The first full pass gets a valid reply without both minutes and records `COMPLETE` again from the cache | Blocked | Blocked | `DEGRADED` |
| A second restart, same reply | Blocked | Blocked | `DEGRADED` |
| The reply contains 14:50, but the generation changes, a newer repair overlaps or the commit fails | Blocked | Blocked | Not `LIVE` |
| The reply contains 14:50, but 14:50 is rejected again after the request | Blocked | Blocked | Not `LIVE` |
| A later repair receives and commits 14:50 only | **Released** | Blocked | `DEGRADED` |
| Restart, reply without 14:52 | Released | Blocked | `DEGRADED` |
| A later repair receives and commits 14:52 | Released | **Released** | `LIVE` when no other condition blocks |

  Further cases:
  - The process is killed right after the fault, before any other task runs; and between the commit of the bar and the removal of the entry. The minute is still blocked.
  - Repair numbers were issued but never committed before the kill. The first repair after the restart has a greater number than the fault.
  - The ledger is missing, damaged, or could not be written before the kill. The past is unproven; quiet minutes in it stay blocked. This includes a minute that is older than the range of the first request. While a write fails there is no verdict, and the write is tried again on each watchdog tick.
  - After a revert and a later installation, and after a data restore, the past is unproven as well.
  - First start without either file, and a restart without any fault: the same label as without the ledger.
  - **Control:** the same main sequence with obligations held in memory only shows `LIVE` after the first restart. The test must fail there.
  - The alert comparison below includes a restart with an open obligation.
- **Double failure [O-7].** Start with a valid old ledger. Record a fault on a minute that is `COMPLETE`, while the disk refuses both the write and the removal of the ledger:

| Then | Expected |
|---|---|
| The app keeps running | Fault open in memory, no verdict, both errors logged |
| The disk works again before the stop; next watchdog tick; kill; restart; reply without the minute | Ledger holds the fault. Minute blocked, label not `LIVE` |
| **Kill before a retry succeeds;** restart; reply without the minute, `COMPLETE` again from the cache | **Accepted:** the label may show `LIVE`. The operational state is `DEGRADED` as on P1-A1 |
| Same case, compared with P1-A1 on the same input, with the real alert service and a fake Telegram | Equal: operational state, permission, close tags, alert decisions, outbox rows, messages per contract and REST calls |
| A new fault after that restart, with a working disk | Recorded and blocked as usual |

  The test records the label in the third row as the accepted result. It fails if the label is wrong in any other row, or if anything operational differs.
- **Alerts with the real service:** the real alert service, scanner, outbox and dispatcher with a fake Telegram, on P1-A1 and on P1-A1 + P1-A2 with the same input. Equal: allow or block, close tag, outbox rows, the number, text and send cycle of messages, and their order per contract. The order between two contracts in one send cycle is not fixed on P1-A1 either and is not compared. At least one input is sent, and at least one **live** close, not only a recovered one, is blocked while the label shows `LIVE`.
- **Browser, with operational `DEGRADED` and displayed `LIVE`,** using the real components:

| Status arrives by | Check |
|---|---|
| REST at start, before the WebSocket | Label shows the operational `DEGRADED`; no indicator refresh on forming ticks |
| Complete WebSocket status, and a newer REST status after it | Label shows `LIVE (alerts held)`; stores hold `DEGRADED`. Forming ticks on the pane and off the pane start no indicator refresh; closed bars still do |
| Partial status, with only some fields | No old published value stays on screen; the operational state is unchanged |
| Older or repeated sequence, new boot ID | Same result as today |
| Operational `LIVE` afterwards | Refresh on forming ticks resumes |

- A missing `5m` or `15m` degrades the contract no later than one pass after close +30 s.
- A whole empty `5m` bucket degrades the contract and clears by itself; the measured time is reported.
- The full suite passes unchanged, apart from Appendix A.
- **Only now may the false `DEGRADED` label be reported as fixed.** The report also says that alerts follow the operational state and that recovery passes on quiet contracts continue.

### P1-C — Contract-wide flags and load **[O-1]**
**Scope:** SPEC 8.3 with the Phase 1 markers, the calendar scan in 5.4, 8.4, executor deferral, and the abandoned `RECOVERING` rule in 8.1. No dependency on `bar_settlement`.

**Accept**
- One write failure followed by healthy storage returns every contract to its previous state without restart, with the uncertain ranges listed.
- Unreadable then readable journal recovers. Failure of each reopening step keeps `DEGRADED` with that reason.
- **Closes dropped while blocked are found by the scan** when the app keeps running, and when it is killed while blocked and restarted.
- `R04` refuses each such range from reopening until it is settled.
- **Long outage:** 5, 15 and 40 days blocked, with a restart in the middle of the backfill. Every expected bucket is settled or fenced at every moment, and work resumes where it stopped.
- **False `COMPLETE`:** a bucket marked `COMPLETE` without a bar is found by the scan. On the snapshot there are 12 for `15m` and 7 for `5m`.
- **First run:** the scan covers 14 days in which many `5m` buckets are not trusted yet (Z-13). Contracts stay `DEGRADED` until it is done. The time is measured on a snapshot copy and given to the Owner before landing.
- **Rollback:** the check refuses while a `storage_reopen` fence exists, before and after a crash, and never deletes one.
- V-3b: kill between each step of 8.3; no range is lost and none is recorded twice.
- `coverage_fence_log` stays within its cap in a simulated one-hour loop; other `startup_pending_fences` rows are unchanged. V-3b also covers generic fence retirement, chart and scanner writes, and two startups in a row.

### P1-D — Calendar rows, staged **[O-1]**
**Scope:** calendar data with a version, the stored active version, and mismatch records (SPEC 9). It lands with the two corrected sessions **inactive**.

**Accept**
- With the old version active, every boundary, padding and derived bar is identical to the baseline.
- With the new version active in a test: 12-24 FX and 11-27 metals include the traded minutes; 12-24 metals and all equity sessions are identical to the baseline.
- Tests cover partial last bars, DST, the daily break, rollover, and `1d` padding with span ends just before, at and just after the old and new close: extend the two early-close tests in `test_daily_alignment_and_orphan_repair.py` (`:5532`, `:5653`).
- The app refuses to activate a version that affects stored sessions. It activates rows for unopened sessions at startup.
- A bar outside the calendar is stored as a mismatch and excluded from derived bars.
- **Landing P1-D days before P1-B changes nothing visible except mismatch reports.**
- If V-4 finds no CME source, only mismatch handling is delivered and the times stay unchanged.

### P1-B — Backfill
One idempotent command, `--dry-run` by default, run with the app stopped. It is the **only** owner of calendar activation for stored sessions.

**Dry-run report** lists exact dataset keys and ranges for:
1. Missing `5m`/`15m`/`1d`, and **stored native bars that differ from REST**.
2. Missing or different `45m`/`135m`/`405m`/`1h`/`4h` against `15m`.
3. The calendar manifest: buckets whose `COMPLETE` would become false under the new version. Known on 12-24 for each of `6A`, `6B`, `6E`: 6 `5m`, 2 `15m` and 1 `45m` buckets.
4. Buckets that cannot be rebuilt, split into *provider has no data* and *other*, with the evidence. Each one blocks calendar activation unless the Owner puts it on the exclusion list, which keeps it refused.
5. Expired contracts skipped.
6. The start of the inventory. It is never later than the cutover floor of P2-B, so P2-B never starts from unchecked data.

The dry run reads REST and local files. It changes neither data nor the active version.

The write works on a copy of the data folder and swaps it in at the end (SPEC 9). It needs free space for two copies (the folder is about 590 MB today).

**Before writing:** back up SQLite with its WAL, Parquet and journal together; restore the backup to a copy; open and check it. Then the Owner approves the report.

**Accept**
- Every bucket in the frozen inventory (section 4) is stored and matching, except buckets where REST has no data, which are listed separately with two valid replies as evidence. Any bucket in the *other* group fails the packet.
- A second run changes nothing. **V-10:** a run killed at each step of SPEC 9, including after the first bucket. The app is then started: it refuses. Then resume, and separately abort and restore. After each, a real reader gets only one calendar version.
- Restoring the backup returns data, coverage and active version together.
- Expired data and fences are byte-identical or row-identical to before.

---

## 3. Phase 2 — Structural Work

Phase 2 ships behind `FEED_AUTHORITY_MODE`, default `legacy_1m`. `rest_15m` cannot be enabled until P2-B, P2-A, P2-C, P2-E and P2-D have all landed.

| Packet | Scope (SPEC) | Acceptance |
|---|---|---|
| **P2-B State and records** | 5.1–5.5, 4.2–4.4 | A bucket with no tick and no enqueue still gets a row, including after a restart before +30 s. **10:00 missing and 10:15 verified: a restart repairs 10:00.** Markers convert once. V-3c and V-5b pass. A broken `45m` leaves the contract `LIVE` while `R04` refuses that range at admission, cache hit and publication. A settlement change between admission and publication refuses. No moment exists where a barrier is gone and the `R04` replacement is not active. **Reconnect:** fresh subscription, partial window, 429 during the window, no active task, and a per-bar repair beside it give the states in 4.4. **Window:** a missing page, or a range that starts too late, does not count as complete. **Missing record:** remove a known-empty row; `R04` refuses and the bucket is rechecked. **Handover:** delayed old ticks, repeated ticks, and ticks for the next and previous bucket; the close never moves back, volume lies in the stated range, and no alert uses the bar. **Conversion:** a range that Phase 1 left fenced or excluded stays refused |
| **P2-A Authority** | 4.1, 5.2 | INV-2, 4, 5, 9. Injected `1m` corruption changes nothing outside the `1m` chart. `1d` is never derived; an absent `1d` holds no derived bar and no alert |
| **P2-C Verifier** | 6 | V-6b. One permit authority for REST and login. The 12-28 late-trade replay launches 0 recoveries. A second check calls REST even when the bar is `COMPLETE`. A trade 150 s late is corrected at the next quarter hour. Ten equal look-backs write nothing; an omitted or truncated old bucket keeps its verified bar. A provisional handed-over bar gets its final correction. Absence tests: provider omits then supplies; hub down for part of the bucket; late tick reopens a known-empty `5m` |
| **P2-E Escalation** | 8.1, 8.2 | INV-6 with a fake clock for each row of the clock table: alternating reasons, 45-minute 429, 45-minute hub outage, user pause, market close, and restart in the middle of each. One incident and one Telegram intent per cause; a hub outage does not create one per contract or range |
| **P2-D Alerts** | 7 | See below |
| **P2-F UI and API** | 13 | CSRF, rate limit, redaction and `409` tests; browser check of both buttons and of a held alert |
| **P2-G Cleanup** | Remove old `1m` recovery and the switch | Soak passed, Owner approval, and a backup kept for the agreed period. Data restore is the only rollback afterwards |

**P2-D acceptance**
- Traced list of every bar read, including message text and zone history; no `1m` or `5m` read remains.
- An input changed between read and record causes re-evaluation, never a mixed alert. Tested separately for a Parquet-only change, a coverage-only change, a settlement-only change and a write in flight.
- Boundaries at 30, 31, 600 and 601 s.
- Vanished signal and opposite direction: exactly one correction. Same direction with a new price, volume, case or claim group: none after delivery.
- **Lifecycle:** retraction, then the same bar again: nothing is sent and the zone stays free; the next later touch alerts. After a suppression it does not (O-3, O-5).
- Two zones on one bar give two originals. Each of `REVERSE`, `BREAK` and `UNIFIED` releases only its own claim.
- Retraction and direction change while `QUEUED`, while `SENDING`, after `DELIVERED`, and in `UNCERTAIN` before, during and after a resend, with a crash at each step on the real tables and dispatcher. Checked: order of messages, number of originals and corrections, and the next real touch.
- A claim-group move to a free group and to an occupied one, each followed by a restart and a later touch.
- An outbox row of a retired event is never sent, even if it is still `PENDING`.
- History, API, export, statistics and cleanup show the business version and count a corrected alert as one original and two messages.
- V-5c passes.

Until P2-D is enabled, alerts use the current code.

---

## 4. Acceptance

### Frozen inventory
Before the soak, generate and store the full list of expected buckets: contract × session × timeframe, with calendar version, partial sessions and exclusions. Every percentage uses this list as its denominator. A listed reason explains a bucket; it does not make it pass.

### Live acceptance: 5 trading sessions, 7 contracts

**Data**

| Measure | Target |
|---|---|
| Expected buckets with a settlement row | 100% |
| Expected `15m` and `1d` buckets, and derived buckets, `VERIFIED` and matching at the end of the soak | 100% |
| Expected `5m` buckets `VERIFIED` or known-empty at the end | 100%; known-empty count reported |
| Unresolved for a proven provider outage | Listed with duration. Any of these makes the result **inconclusive**, not a pass; the Owner decides whether to extend |
| Unresolved for any other reason | 0 |
| `15m` buckets verified within 60 s of close, outside provider outages | ≥ 99% |
| `DEGRADED` without a cause from SPEC 4.2 | 0 |
| Fence-log rows per contract-hour | ≤ 150 |
| 429s caused by verification | 0 |
| HTTP attempts and pages per contract-hour | Reported against 20 |

**Alerts.** Counted from the ledger, one event per zone and bar. Every expected `135m` close falls in exactly one of the first two rows.

| Population | Counted as |
|---|---|
| Close evaluated: `no_signal` or `signals(n)` | Evaluated |
| Close `blocked` and never evaluated | Failure; target 0 outside provider outages |
| Event `DELIVERED`, `CORRECTED` or `RETRACTED` | Delay = delivery − close |
| Event `SUPPRESSED`, `FAILED`, or still `HELD`, `QUEUED`, `SENDING` or `UNCERTAIN` at the end | Undelivered: delay counts as infinite in the p95, **and** counted in the loss table |
| Event `WITHDRAWN` before sending | Excluded from the p95; count reported |

| Measure | Target |
|---|---|
| Alerts from unverified or mixed inputs | 0 |
| p95 delay over all eligible events, undelivered ones included | ≤ 35 s |
| The same, with provider outages shown separately | Reported; never replaces the row above |
| Duplicate originals per zone and bar | 0, except repeats from `UNCERTAIN`, which are listed |
| `STUCK` incidents without a Telegram intent | 0 |

**Loss.** The p95 alone could hide a few lost alerts, so losses have their own limits. The report gives the number of events in every final state.

| Loss | Limit |
|---|---|
| Eligible event with no final state, or missing from the ledger | 0 |
| `FAILED`, or not sent although Telegram and the provider were available | 0 |
| `SUPPRESSED` after 10 min (O-5), provider or Telegram outage | Listed one by one with the outage |
| `SUPPRESSED` for any other reason | 0 |
| `UNCERTAIN` at the end | Listed one by one; the Owner checks Telegram |

**An outage never excuses another failure.** *Inconclusive* is possible only if every target that the outage does not affect has passed. A mixed input, an obsolete alert sent, a lost bucket or a missing cause is a failure in any case.

With fewer than 20 eligible events the alert p95 is **not established**. The report says so and shows the close-to-verified delay of all `135m` bars as a separate data measure. The Owner then decides to extend the soak or accept the gap in evidence.

V-7, V-8 and V-9 run during the soak. A missing natural socket drop is reported as not tested live; the fake-clock reconnect tests of P2-B are still required.

### Test strategy
- One fault-injection test per row of SPEC section 12.
- Random sequences of late trades, gaps, 429s, disconnects, restarts, write failures and deferrals. After faults stop, each range becomes verified or `STUCK` within the bound, and **no expected bucket lacks a row**.
- Controlled fake REST: slow, partial, repeated, omitted and out-of-order replies.
- Full backend suite, `arch_check.py`, `build_verifier.py`, and the two-pass independent review on the exact commit.

---

## 5. Rollback

| After | Procedure | Consequence |
|---|---|---|
| P1-A1, P1-A2 | Revert commit, restart | Original defects return; data stays valid (X-14) |
| P1-C | Settle all `storage_reopen` fences; the check refuses the revert until none is left (SPEC 10). Then revert and restart | Flags need a restart again |
| P1-D, before P1-B | Revert commit, restart | None: the new version was never active |
| P1-B write, or P1-D after it | Data restore, which includes the active version (SPEC 9, 10) | Later writes are refetched from REST where available |
| Phase 2, V-5b and V-5c passed | The switching order in SPEC 10, then `legacy_1m` | Phase 1 behaviour |
| Phase 2, V-5b or V-5c failed | Data restore, with alert state merged in the order of SPEC 10 | As for P1-B |
| P2-G | Data restore plus previous build | No switch |

Rollback is tested in both directions on a snapshot before each phase lands, with a crash and restart at each of its own steps. A delivered Telegram message cannot be undone.

---

## 6. Governance
- `backend/`, `frontend/` and `research/` changes go through a Peer under the S-L-P process. Each Task Packet passes `brief_gate.py` and includes the Boundary & Failure Matrix.
- Update `docs/features/README.md` and `docs/statecharts.md` with the packets that change states, routes or UI.
- After landing, rebuild the frontend and restart the backend on `127.0.0.1:8001`.

---

## Appendix A — Prototype Failures and Disposition

v3 listed 18 failing tests, because its rule changed the real contract state. In v4 that state does not change, so **all `1m` tests of that list pass unchanged**: the thin-liquidity tests, the age-gap test and `test_f03_custom_45m_135m_405m…`.

The full suite was run on the P1-A1 prototype and on P1-A1 + P1-A2 (Z-4). The same eight tests fail on both, so none comes from P1-A2:

| Test | Count | Disposition |
|---|---|---|
| Five F03 tests listed under P1-A1 | 5 | **Must pass unchanged** in P1-A1. Weakness of the prototype |
| `test_feed_recovery_deadlock.py::test_corrupted_htf_healed_from_complete_15m_despite_ancient_1m_pgap` | 1 | **Must pass unchanged:** source replaced during a write (INV-9) |
| `test_tm_table_packet2b_scoped_recovery.py::test_g4_round3_journal_first_htf_pgap_delete_inventory_and_scanner_rest` | 1 | **Must pass unchanged:** journal before fence (INV-7) |
| `test_security_f01.py::test_f01_load_settings_resolves_repo_root_env_and_authenticates` | 1 | Unrelated: needs the folder name `topstep-chart-app` |

**The two extra failures of round 2** (`1 == 7` and `0 >= 1` in `sz_1.txt`) are caused by a fixed 50 ms wait in the tests. Under the same added delay the baseline fails in the same way (Z-1). They pass on all three trees without load. No rule change is needed.

Four other tests failed once under parallel load and pass alone: `test_bug4_per_contract_live_alerts_isolated…` (4 of 4 on each tree), and the BT7H CSRF export, backtest cancel and MarketHub timeout tests (3 of 3 on both prototype trees).

**No test may be changed or deleted for P1-A1 or P1-A2.** If one has to change, the packet stops and the case goes back to review.

---

## Appendix B — Validations

| ID | Question | Method | Pass | If it fails |
|---|---|---|---|---|
| V-1a | Is the `1m` rule feasible without changing alerts? | Scratch spike of the v4 design, 23 replays | **Passed on prototype code** (Z-2 to Z-4) | — |
| V-1b | Does the P1-A2 candidate keep every guard and every alert decision? | Replays, alert parity and full suite on the candidate, faults across a restart with real processes, the double failure of O-7, including the real alert service with a fake Telegram; status by REST at start, complete and partial WebSocket status; indicator refresh on and off the pane with operational `DEGRADED` and displayed `LIVE`; end of the 60 s display exception; label-only message with an unresolved contract and a retry in flight, with an operational control; old `COMPLETE`, fault, omitted reply, then verification after the fault | P1-A2 acceptance | Packet does not land |
| V-2 | Can the scoped store check refuse `COMPLETE` without a bar? | Check exact committed spans under the commit guard, over the suite and the listed write paths | 0 unexplained refusals; boundary cases behave as today | Fix the caller, not the check |
| V-3a | Does settlement survive every crash point? | Real process kill between steps 0–5, on both paths, with old bar, new bar and no bar; concurrent replacement in 0a; partial retirement. **Lock progress:** equal path and existing journal and fence retirement on the same dataset at the same time, with a forced pause between the quality and journal locks, then random interleavings with a writer of newer entries, fences and bars; every wait has a time limit | Both finish or one refuses safely; no blocked thread; newer entry, fence, bar and proof kept. No false `COMPLETE`; nothing retired without proof; `R04` refuses until settled; expired fences unchanged | Blocks P1-A1 |
| V-3b | Does storage reopening lose nothing? | Kill between each step of SPEC 8.3; long outage; false `COMPLETE`; unchanged identity of other fences; revert check | P1-C acceptance | Blocks P1-C |
| V-3c | The same with settlement rows, marker conversion and publication races | As V-3a, plus cache hit and publication | As V-3a | Blocks P2-B |
| V-4 | What are the official CME hours for each changed row? | CME schedule per product and date, archived with URL and retrieval date | Source for each changed row | The row stays inactive |
| V-5a | Is Phase 1 state safe for the baseline? | Snapshot in both directions; interrupted backfill; `storage_reopen` fences | No crash, bar loss or false `COMPLETE` | Data restore is the only rollback |
| V-5b | Is Phase 2 state safe in `legacy_1m`? | The same with real settlement, watermark and reconnect rows; switch fails before and after each step of SPEC 10 | As V-5a | As V-5a |
| V-5c | Is alert state safe across the switch? | Fixtures for every ledger state, released and kept claims, group conflicts, pending corrections and a send in progress; both directions; a data restore with merge, killed at each step and run twice | No obsolete original sent; no duplicate original except a still valid `UNCERTAIN`; no lost claim; no `PENDING` row brought back; exports unchanged | As V-5a |
| V-6a | Can one shared admission hold the target? | Real REST client and login service, fake server | **Passed** in simulation (Y-9, Z-7, Z-8); missed by 3.5 s when all tokens are rejected at the boundary | — |
| V-6b | Does the implemented queue hold it? | At 1.3, 5.7 and 8 s: chart traffic, realistic payloads and pages, `1d` at session close, four 401s together, 429 and release, cancellation before and after the grant, shutdown, requests already running at the boundary, continuous high-priority load, merge, restart, out-of-order replies. First checks, second checks and chart waits are reported separately | `15m` first checks by +25 s at 5.7 s; no older result applied; no work starved; never more than 4 HTTP calls; all permits returned | Reduce `5m` checks first; activation blocked |
| V-7 | F-7: what marked `MYM` 03:45Z `COMPLETE`? | Log caller, generation and stored bars whenever the store check refuses | Observation | — |
| V-8 | Timing in busy US hours | Close-to-fetch, commit and send times, chart waits; 5 sessions | Section 4 targets | Soak not accepted |
| V-9 | A real socket drop inside a `15m` bar | Observe the next natural drop; never force one | Observation | Reported as not tested live |
| V-10 | Can a killed calendar run ever serve mixed data? | Real process kill at each step of SPEC 9, then start the app, resume, abort, restore | One version for every reader, or refusal | No activation |
