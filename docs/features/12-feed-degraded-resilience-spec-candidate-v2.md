# Feature 12 SPEC — Feed `DEGRADED` Resilience (Candidate v2)

- **Status:** CANDIDATE, pending final independent review. The Owner approved O-1 to O-5 on 2026-12-30; implementation is not approved yet.
- **Date:** 2026-12-30
- **Code baseline:** `ebd6a1d5a8fedf930a6e337b6b39e124c1800391` (`LFS` = `backend/app/services/live_feed_service.py`)
- **Replaces, if approved:** the design sections of `12-feed-degraded-resilience-spec-plan.md` (v1), which stays unchanged for comparison
- **Rationale and evidence IDs (`X-n`):** `12-feed-degraded-resilience-counter-review.md`
- **Implementation order:** `12-feed-degraded-resilience-plan-candidate-v2.md`

**[O-n]** marks a rule that rests on an approved Owner decision (section 2). **[V-n]** marks a rule that stays conditional on a validation.

---

## 1. Goal and Non-goals

> **Every non-healthy state has a named reason, an automatic exit or a visible `STUCK` escalation, and never loops silently. A defect in one bar never takes down a contract whose live ticks are healthy.**

Real faults must still be reported, so "never `DEGRADED`" is not the goal.

**Non-goals**
- No order, position or user-hub functionality. Only read-only `/api/History/retrieveBars` and MarketHub are used.
- No change to BT7H signal rules or chart drawing. The only alert-lifecycle change is the zone rule in 7.4 **[O-3]**.
- No deletion or repair of data, journal entries or `startup_pending_fences` of expired contracts (spec 10, `DR-004`). `R04` keeps refusing them.
- No LLM agent at runtime.

---

## 2. Owner Decisions

Locked on 2026-12-30:

| # | Decision |
|---|---|
| D1 | Separate feed health from bar repair. A contract stays `LIVE` while ticks are healthy; only the affected timeframe is `REPAIRING` and has its alerts held. |
| D2 | `5m`, `15m`, `1d` from REST; `45m`, `135m`, `405m` derived from `15m`. |
| D3 | A late trade does not launch full recovery. The bar closes at +2 s, then REST verifies it at about +10 s and +30 s (`5m`: amended by O-4). |
| D4 | `1h` and `4h` are repaired in the background and never affect contract state or alerts. |
| D5 | Backoff from 15 s to 5 min. Five attempts without progress become `STUCK`, with one Telegram per incident. |
| D6 | Two stages: stop the incident and backfill, then structural work. |
| D7 | `1m` is display-only. Existing `1m` data is kept. |
| D8 | Alerts wait for REST verification. |
| D9 | `Repair` and `Copy diagnostics` buttons. |
| D10 | An alert verified between 30 s and 10 min is sent with its delay. After 10 min it is only logged. |

Approved later on 2026-12-30, after the counter-review:

| # | Decision |
|---|---|
| O-1 | P1-C (storage flags and load) and P1-D (calendar) are in scope. |
| O-2 | D7's contract-status rule applies in Phase 1. V-1 must still pass. |
| O-3 | Alerts are sent after the +10 s check, with one correction if the bar later changes the signal. A retracted alert frees its zone. |
| O-4 | The next `5m` request replaces the separate +30 s check for `5m`. **This amends D3 for `5m` only.** |
| O-5 | An alert suppressed after 10 min still counts as the zone's touch. |

Still reserved for the Owner: implementation approval, the P1-B dry-run report before any write, and removal of the switch in P2-G.

---

## 3. Evidence Summary

Full evidence is in v1 section 3 and the counter-review.

| Fact | Source |
|---|---|
| A bucket with no coverage row is skipped silently, so release never succeeds (`MYM`) | v1 3.1, `LFS:9315-9322`, `:3576-3600` |
| A close-intent entry or its fence can outlive its bucket and block release (`6B`). An orphan fence alone also blocks it | v1 3.6, X-6 |
| With all blockers cleared, empty `1m` minutes still keep `6B` `DEGRADED` | X-15 |
| The paired repair marks a range `CORRUPTED` before Parquet is written, and rejects older writers | X-1, X-2 |
| `COMPLETE` can be committed with no stored bar | X-4, X-5; possible cause of F-7, whose actual writer is unproven |
| Alert corrections are dropped today, and a wrong alert uses up its zone | X-7, X-8 |
| No expected `15m` bucket was empty in ten days; 6 of 11,661 `5m` buckets had no `1m` trade | X-13 |
| Two past early closes are wrong: `6A`/`6B`/`6E` on 12-24 and `MGC` on 11-27 | v1 3.8 |

---

## 4. Authority and State

### 4.1 Authority

| Timeframe | Closed-bar authority | Gates alerts | Can affect contract state |
|---|---|---|---|
| `5m` | REST native | no | no |
| `15m`, `1d` | REST native | yes, where BT7H uses it | no |
| `45m`, `135m`, `405m` | Derived from verified `15m` | yes | no |
| `1h`, `4h` | Derived from verified `15m` | no | no |
| `1m` | Live ticks; REST on chart request | no | no |

- Live ticks still build every forming bar.
- `1d` is never derived from `15m`. Its close comes from the corrected calendar, and its request padding keeps spec 10 `DR-001` semantics relative to that close.
- v1 listed `5m` as gating alerts, but no BT7H input needs it once the fallback is removed (7.1).

### 4.2 Contract feed state

| State | Only when |
|---|---|
| `DISCONNECTED` | Hub is down or the subscription is pending |
| `RECOVERING` | Reconnected; the missed window is being fetched |
| `DEGRADED` | Storage unhealthy, journal unreadable, unresolved queue overflow, or the reconnect window cannot be fetched |
| `LIVE` | Everything else, including while bars are being repaired |

`LIVE` means live ticks are healthy. It does **not** mean bars are verified. The UI and API show both.

### 4.3 `R04` admission is separate
- `R04` keeps its current checks: no journal entry, no startup fence, stable journal epoch.
- In Phase 2 it also refuses a request whose bars include a `REPAIRING`, `ABSENT` or `STUCK` record in a timeframe the request uses. Exception: a `5m` bucket that is still `ABSENT` after its post-session check no longer refuses; the response lists it as a known empty bucket. Otherwise six quiet `6B` buckets would block `5m` indicators permanently.
- A normally closed bar in `SETTLING` does not refuse, because it is stored exactly as today; the response marks it provisional.
- Shutdown admission is unchanged. Contract state is never an input to either.

---

## 5. Settlement

### 5.1 Settlement record

New table `bar_settlement` in `metadata.db`, one row per `(provider, live_mode, contract_id, timeframe, bucket_start)`:

`bucket_end`, `state`, `reason`, `generation`, `first_uncertain_at`, `last_progress_at`, `attempts`, `deferrals`, `next_attempt_at`, `verified_at`, `calendar_version`, `incident_id`

- **Rows come from the calendar, not from ticks.** Every expected closed bucket gets a row at close, so a bucket with no trade or a dead hub is still tracked.
- At startup, expected buckets since the last verified one are compared with the table, and missing rows are added.
- `1d` rows are scheduled from the actual session close.
- About 2,900 rows a day for 7 contracts. `VERIFIED` rows older than 14 days are pruned; unsettled rows never are.

### 5.2 States

```text
SETTLING  --REST has the bar-------------> VERIFIED
SETTLING  --missing at second check------> REPAIRING
SETTLING  --invalid REST bar-------------> REPAIRING
REPAIRING --verified--------------------> VERIFIED
REPAIRING --two valid replies omit it, later bar exists, no tick seen--> ABSENT
REPAIRING --no progress limit-----------> STUCK
STUCK     --slow retry or Repair--------> VERIFIED
ABSENT    --any later bar or trade------> REPAIRING
VERIFIED  --later reply differs---------> corrected, still VERIFIED
```

**`ABSENT` is always provisional.** There is no terminal no-trade state.
- It never deletes or hides a stored bar. If a bar is stored, the state cannot be `ABSENT`.
- "No tick seen" is valid only if the hub was connected for the whole bucket. Otherwise the bucket stays `REPAIRING`.
- `15m` or `1d` absent: overlapping derived bars are withheld, alerts are held, and retries continue to `STUCK`.
- `5m` absent: affects only the `5m` chart, does not escalate, and is checked once more after the session closes.

**Derived bars** are written only when every in-session `15m` source is `VERIFIED`. Otherwise the derived row is `REPAIRING` with reason `source_unsettled` and names the source. A problem in one `15m` bar affects only derived buckets that contain it.

### 5.3 Settlement order

For one dataset and range:

| Step | Action | If the process dies here |
|---|---|---|
| 0 | Capture journal entry IDs with sequence numbers, and fence IDs. Fetch REST **without** opening a repair. Compare | Nothing changed |
| 0a | Same as the stored `COMPLETE` bar: write `VERIFIED` and go to step 4 | Row stays unsettled; checked again |
| 1 | `begin_paired_repair`: durable `CORRUPTED/repair_in_progress` with a generation | Range reads as untrusted; replayed |
| 2 | Guarded Parquet upsert | New bar present but untrusted; replayed |
| 3 | One SQLite transaction: coverage `COMPLETE` **and** settlement row `VERIFIED` | Bar trusted; journal and fence remain and are reconciled |
| 4 | Retire the captured journal entries, only if their sequence numbers are unchanged | Fence remains and `R04` still refuses; reconciled |
| 5 | Remove the captured fence IDs, only if the target is `COMPLETE` and no overlapping journal entry exists | Done |

- Steps 1 to 3 are the existing paired repair. No new cross-store transaction is introduced.
- An older generation can neither write nor retire anything. A newer fence is never removed, because removal is by captured ID.
- Derived commits also require an unchanged `15m` source (`require_source_snapshot`).
- Provisional chart bars at +2 s keep today's ordered close/open delivery and durable close acknowledgement. Settlement publishes corrections as separate events.

### 5.4 Reconciliation
At startup and after storage is reopened, every journal entry, fence, `repair_in_progress` range and unsettled row of a **non-expired** contract becomes pending work and goes through 5.3. A leftover is never removed just because coverage says `COMPLETE`; it is checked against REST first.

One shared function decides eligibility for every retirement, repair and backfill route. It rejects any contract for which `is_contract_definitely_expired` is true, and any untracked contract.

### 5.5 Release rule
- **Phase 1:** `_can_release_contract_to_live` is unchanged. One status rule changes **[O-2, V-1]**: an empty `1m` minute does not mark the contract as having a gap when the `5m` and `15m` bars covering it are `COMPLETE` and stored.
- **Phase 2:** release checks only storage health, journal readability, prior writers and overflow. Per-bar conditions move to the settlement table. This is enabled only when 5.1–5.4 and the `R04` addition in 4.3 are active.
- A repair never sets `write_owner_mode = "RECOVERY_OWNED"` for the contract.

---

## 6. Verification Schedule

1. **First check at +10 s.** `15m`, `5m`, and `1d` at session close.
2. **Second check for `15m` and `1d`** at +30 s, but at least 20 s after the first reply.
3. **`5m` second check** is the next `5m` request, which re-reads recent buckets **[O-4]**.
4. **Look-back:** each `15m` request covers the previous 3 hours and each `5m` request the previous 30 minutes, in the same call. Later differences are corrected.
5. A reply received before close +10 s never records a gap, including chart requests.

**Queue**
- One due queue for all verifier, reconnect, repair and `1d` work, on the existing REST client and its concurrency limit of 4.
- Priority: reconnect window, `15m`/`1d` first check, `15m` second check, `5m`, Repair button, background `1h`/`4h` sources.
- No slot is held empty. Chart requests share the client limit; their effect is measured in V-8.
- One request in flight per contract and timeframe. Overlapping ranges are merged.
- Each request has a sequence number. A reply is ignored for a bucket that already has a result from a later request.
- Checks call the REST client directly, because the chart path skips REST for ranges already `COMPLETE`.
- All work shares the 429 cooldown. After it ends, overdue checks are merged per contract.

**Request budget per contract-hour:** 12 `5m` + 8 `15m` = 20, or 140 for 7 contracts, plus 7 `1d` pairs a day. The v1 schedule needed 32, or 224.

**Timing target:** first `15m` checks finish by +25 s at 5.7 s latency **[V-6]**. The calculated value is +21.4 s.

---

## 7. Alerts

### 7.1 Inputs
- Evaluation starts when the final `15m` bar passes its first check and the `135m` bar has been rebuilt.
- Required and `VERIFIED`: the trigger `135m` bar, the previous `135m` bar, the `45m` and `15m` bars shown in the message, and the `405m` bars from the zone's formation to the trigger. Older `405m` defects keep today's quality flags.
- The `1m` and `5m` fallbacks and vetoes are removed together, at all four load sites and in the message and dataset flags (`alert_service.py:873-1003`, `bt7h_dataset_service.py:1799-1829`). A missing input holds the alert; it is never replaced by a finer timeframe.

### 7.2 Consistent read
1. Capture the coverage generation of every input range.
2. Read the bars and evaluate.
3. In the SQLite transaction that records the event and outbox row, compare the generations again. If any changed, discard and re-evaluate, up to 3 times, then hold with a reason.

### 7.3 Outcomes
Each expected `135m` close has one durable outcome row: `no_signal`, `sent`, `sent_delayed`, `held`, `suppressed`, `corrected` or `retracted`.

| Verified after close | Action |
|---|---|
| Up to 30 s | Send |
| Over 30 s, up to and including 600 s | Send with the delay in the text |
| Over 600 s | Do not send; record `suppressed`, show it in the UI. The zone still counts as touched **[O-5]** |

### 7.4 Corrections **[O-3]**
- If a later check changes an input, re-evaluate. Volume counts when the signal uses it.
- Original still unsent: update or expire it, as the code does today.
- Original already sent and the signal vanished or changed direction: send **one** correction naming the original.
- The correction uses `alert_kind = CORRECTION` and its own `strategy_version` suffix, so it cannot collide with the original. No outbox schema change.
- Any later change is recorded but not sent.
- **Retraction releases the zone claim**, in the same transaction, so the next real touch can alert. A direction change keeps the claim.

**Delivery guarantee:** one durable original and at most one durable correction per zone and bar. Telegram delivery is at least once: a crash after sending and before recording can repeat a message.

---

## 8. Retry, Escalation and Storage Recovery

### 8.1 Retry
- Delays: 15, 30, 60, 120, then 300 s.
- **Progress** is only: a range became `VERIFIED`, or a journal entry, fence or storage barrier was durably cleared. A changed reason is not progress.
- Five attempts without progress become `STUCK`.
- 429, disconnect and executor overload are deferrals, not attempts.
- **Deadline:** a range uncertain for more than 30 minutes while the hub is connected becomes `STUCK` with reason `deferred`, whatever the counters say.
- The watchdog also relaunches a contract that has been `RECOVERING` with no active task for one retry interval.

### 8.2 Incidents
- Identity: contract, timeframe and earliest uncertain bucket, stored in the settlement row, so a restart does not create a new one. A storage fault is one app-wide incident.
- One durable Telegram intent per incident, with the at-least-once limit in 7.4.
- The incident closes when its range is verified.

### 8.3 Reopening storage
Health flags are re-probed with the same backoff. Writes reopen only after all of these, in order:

1. SQLite, Parquet and the journal each pass a write-and-read-back probe.
2. Writers from the previous generation have finished or been rejected.
3. The journal is reloaded from disk and its epoch advanced.
4. Closes dropped while blocked, and overflow ranges, are recorded as unsettled rows.
5. Reconciliation (5.4) is queued.

If a step fails, the app stays `DEGRADED` with that step as the reason.

### 8.4 Maintenance
`coverage_fence_log` is pruned to its cap and the WAL checkpointed while running. `startup_pending_fences` is never pruned by age.

---

## 9. Calendar

- Early closes become data: product group, date, close time, source, retrieval date, and `confirmed` or `unconfirmed`. The set has a version number.
- Phase 1 changes only the two observed sessions, each with a source **[V-4]**: FX on 12-24 and metals on 11-27. Metals on 12-24 and all equity-index rows stay as they are.
- CME usually finalises hours about two weeks ahead, so later rows are added when published. Until then the current rule applies and is marked `unconfirmed`.
- **A bar outside the calendar is kept.** It is stored as a mismatch record, shown in diagnostics and on the native chart, and excluded from derived bars and alerts until the calendar is corrected.
- **When a row changes,** one deterministic pass lists the affected native and derived buckets, reopens false `COMPLETE` ranges, recomputes derived bars and refetches `1d` with the new close.

---

## 10. Rollback and Compatibility

| Stored state | Read by the baseline | Rollback |
|---|---|---|
| Phase 1 repaired bars and coverage | Works in replay; keeps them (X-14) | Revert code and restart. The old `1m` status rule and the original defects return |
| Corrected calendar | Old code computes old boundaries | Revert code; stored bars remain, derived bars near those sessions may differ |
| `bar_settlement` and outcome tables | Ignored **[V-5]** | Switch to `legacy_1m` and restart |
| Correction outbox rows | Sent as normal rows by the existing dispatcher **[V-5]** | Expire unsent corrections before switching |
| Withheld derived bars | Appear as missing | Old recovery handles or marks them |

- The switch `FEED_AUTHORITY_MODE` (`legacy_1m` or `rest_15m`) selects **code paths**. It does not undo data.
- **Data restore** is a separate offline procedure: stop the app, back up the current state, restore SQLite with its WAL, Parquet and journal from the same backup, then start and let reconciliation refetch what was written since. It is rehearsed on a copy before any backfill write.
- Unless V-5 passes for a phase, that phase must use the data restore.

---

## 11. Invariants

| ID | Invariant |
|---|---|
| INV-1 | Every **expected** closed bucket has a settlement row. Nothing is skipped silently. |
| INV-2 | A `15m` problem blocks only derived buckets that contain it. |
| INV-3 | No reply received before close +10 s records a gap. |
| INV-4 | A stored bar is replaced, never deleted first. |
| INV-5 | No `1m` condition changes contract state, alert eligibility or a derived bar. |
| INV-6 | Every uncertain range becomes verified or visibly `STUCK` within a bounded time, including when it is only deferred. The one exception is a `5m` bucket confirmed `ABSENT` after the session, which is shown as empty. |
| INV-7 | Journal entries and fences are retired only by captured identity, journal first, after settlement. |
| INV-8 | Every contract-wide unhealthy flag can clear without a restart, only through 8.3. |
| INV-9 | A derived bar commits only if its `15m` source is unchanged. |
| INV-10 | A bar outside the calendar is kept and reported, and is not used in derived bars. |
| INV-11 | The store refuses `COMPLETE` for an in-session bucket without a stored closed bar. |
| INV-12 | No route in this feature changes data, journal entries or fences of an expired contract. |
| INV-13 | An alert is recorded only if all its inputs are unchanged since they were read. |
| INV-14 | At most one original and one correction per zone and bar. |
| INV-15 | An older reply never overwrites a newer result. |

INV-5 is complete only after Phase 2. Phase 1 covers contract state, not alerts.

---

## 12. Failure Coverage

| Class | Cause | Required outcome | Exit |
|---|---|---|---|
| Transport | Socket drop | `DISCONNECTED` → `RECOVERING` → `LIVE` | Window fetch |
| Transport | `RECOVERING` with no active task | Relaunched | Watchdog |
| Transport | 429 | Stay `LIVE`; checks paused; `DEGRADED` only with an outstanding reconnect window | Cooldown, or `STUCK` after 30 min |
| Auth | Session or key rejected | `DISCONNECTED` with reason | Owner signs in |
| Tick | Late trade | No state change | Second check or look-back |
| Tick | Malformed tick | Quarantined; bucket checked | Verification |
| Source | Quiet `1m` minutes | No effect | — |
| Source | REST empty just after close | `SETTLING` | Second check |
| Source | REST omits an existing bar | `REPAIRING`, or `ABSENT` if the hub was up throughout | Later bar reopens it |
| Source | Replies out of order | Older reply ignored | — |
| Source | Invalid REST bar | Stored bar kept; `REPAIRING` | Retry, Repair |
| Derived | No coverage row (`MYM`) | Rebuilt from `15m` | Automatic |
| Derived | Differs from `15m` | Rebuilt and corrected | Automatic |
| Storage | Write failure, unreadable journal | `DEGRADED`, writes stop | 8.3 |
| Storage | Leftover entry or fence (`6B`) | Bar rechecked, then retired | 5.4 |
| Storage | `COMPLETE` without a bar | Refused | Row becomes `REPAIRING` |
| Storage | Log or WAL growth | No state change | 8.4 |
| Load | Persist queue overflow | `DEGRADED` until the window is verified | Window fetch |
| Load | Executor queue full | Deferred | Queue drains, or `STUCK` |
| Load | Alternating failure reasons | Not progress | `STUCK` |
| Restart | Crash at any step of 5.3 | Range untrusted or reconciled | 5.4 |
| Restart | Crash around a Telegram send | Message may repeat | — |
| Alert | Input changes after sending | One correction | 7.4 |
| Alert | Input changes while evaluating | Re-evaluated | 7.2 |
| Calendar | Wrong for a product | Bar kept, mismatch reported | Sourced correction |
| Logic | Unknown exception in one repair | Only that range fails | Retry → `STUCK` |

---

## 13. Repair and Diagnostics

- `POST /api/feed/contracts/{contract_id}/repair` requires the existing session and CSRF check and returns `202`.
  - Refetches `5m`, `15m` and `1d` for unsettled ranges plus the last two sessions, rebuilds derived bars and resets backoff.
  - Merged per contract, at most once per 60 s, and refused during a 429 cooldown with the remaining time.
  - Returns `409` when disconnected, not signed in, storage is unhealthy, or the contract is expired or untracked.
- `GET /api/feed/contracts/{contract_id}/diagnostics` returns states, unsettled rows, oldest uncertainty, attempts, deferrals, held and suppressed alerts, calendar mismatches, recent redacted errors, app commit and feed settings. It never returns credentials, tokens or account data.
- **UI:** feed state and data state are shown separately. Every non-verified timeframe shows its range and reason. `Repair` shows a result per timeframe.

---

## 14. Risks

| Risk | Mitigation |
|---|---|
| Alerts depend on REST, the queue and the settlement table | Held and suppressed alerts are visible; delay and drop counts are measured |
| P1-A2 hides a real defect behind a quiet minute | Applies only when both `5m` and `15m` are complete and stored; V-1 checks the other guards |
| INV-11 rejects a commit that is legitimate today | X-5 lists the known cases; each needs a reason |
| Existing tests encode old behaviour | Each changed assertion cites a decision; see PLAN Appendix A |
| One 17,000-line file | Sequential packets, one writer at a time |
| Busy-hour latency is unmeasured | V-8 before the soak is accepted |
