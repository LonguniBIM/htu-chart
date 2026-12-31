# Feature 12 SPEC — Feed `DEGRADED` Resilience (v4.1, consolidated)

- **Status:** consolidation of approved changes, not a new design. **The design is approved for P1-A1 and P1-A2 only.** Status of every packet: `12-feed-degraded-resilience-plan-v4.1.md`. The document as a whole is not approved (v4 is `ESCALATED`, 3 of 3 review rounds used). The Owner decisions O-1 to O-7 are approved. **Implementation is not authorized.**
- **Date:** 2026-12-30
- **Code baseline:** `ebd6a1d5a8fedf930a6e337b6b39e124c1800391` (`LFS` = `backend/app/services/live_feed_service.py`)
- **Content:** `12-feed-degraded-resilience-spec-candidate-v4.md` with the five approved patches applied: `erratum-p1-a1.patch`, `erratum-p1-a2.patch`, `erratum-p1-a2-r2.patch`, `erratum-p1-a2-r3.patch`, `erratum-p1-a2-r4.patch`. The approved combined text has SHA-256 `f63273633b9a4da3abd9fdb744f046f7ea797d8e611d72449dd75e7ae763fd0a`. Only this header is new. Everything from the first `---` line to the end is byte-identical to that text (SHA-256 of that part: `ac58155a73f0637a42487a4bf6b23d1dc07040ff7b5568f99bf2d36fd72f949c`)
- **Kept unchanged:** the v4 documents, the patches and all earlier versions
- **Evidence:** `X-n` in `12-feed-degraded-resilience-counter-review.md`; `Y-n` in `12-feed-degraded-resilience-final-review-response-1.md`; `Z-n` and the round 2 dispositions in `12-feed-degraded-resilience-final-review-response-2.md`; P1-A2 revisions in the `12-feed-degraded-resilience-p1-a2-r*-review-request.md` files
- **Implementation order and validations `V-n`:** `12-feed-degraded-resilience-plan-v4.1.md`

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
| O-6 | Phase 1 keeps today's alert condition, even when P1-A2 lets a contract show `LIVE`. A close that today is blocked, or tagged `SUPPRESSED` or `RECOVERED_HISTORICAL`, is still treated that way, and sending works as before. The comparison is P1-A1 against P1-A1 + P1-A2 on the same data. P1-A1 does not wait for P1-A2 or Phase 2. |
| O-7 | **Accepted exception for P1-A2, label only.** If the disk refuses both the write of a fault to the ledger and the removal of the old ledger, and the app stops before a retry succeeds, that fault may be lost. After the restart the label may then show `LIVE` although the minute was never verified. A forced stop alone does not make the ledger untrusted. Alerts and operation are not affected (SPEC 5.5). |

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
| A fence can be retired after the compared bar was replaced, unless the coverage snapshot is also checked | Y-1 |
| A Parquet-only write changes the data stamp but not the coverage generation | Y-2 |
| A released zone is claimed again by the same bar, silently, and the next real touch is lost | Y-3 |
| Priority above the REST client's semaphore cannot protect `15m` checks from chart requests | Y-4 |
| Making the contract really `LIVE`, as v3 did, changes which closes may alert: 34 instead of 48 in the same hour | Z-5 |
| Changing only the published status leaves every close event, tag, alert permission and REST call identical in 23 replays | Z-3 |
| A permit held for a whole job deadlocks when four requests get a 401 together | Z-7 |
| Today's 25 s request timeout includes the wait for a permit | Z-9 |
| v3's calendar procedure leaves new data trusted under the old calendar if it is killed | Z-12 |
| In 21 days, 12 `15m` and 7 `5m` buckets are `COMPLETE` without a bar, and `PROVIDER_GAP` is not proof of an empty bucket | Z-13 |
| No expected `15m` bucket was empty in ten days; 6 of 11,661 `5m` buckets had no `1m` trade | X-13 |
| Two past early closes are wrong: `6A`/`6B`/`6E` on 12-24 and `MGC` on 11-27 | v1 3.8 |

---

## 4. Authority and State

### 4.1 Authority

| Timeframe | Closed-bar authority | Gates alerts | Can affect contract state |
|---|---|---|---|
| `5m` | REST native | no | no |
| `15m` | REST native | yes | no |
| `1d` | REST native | no; no BT7H module reads it | no |
| `45m`, `135m`, `405m` | Derived from verified `15m` | yes | no |
| `1h`, `4h` | Derived from verified `15m` | no | no |
| `1m` | Live ticks; REST on chart request | no | no |

- Live ticks still build every forming bar.
- `1d` is never derived from `15m`. Its close comes from the corrected calendar, and its request padding keeps spec 10 `DR-001` semantics relative to that close.
- v1 listed `5m` as gating alerts, but no BT7H input needs it once the fallback is removed (7.1).

### 4.2 Contract feed state

| State | Only when |
|---|---|
| `DISCONNECTED` | Hub is down or the subscription is not confirmed |
| `RECOVERING` | Subscribed again; the reconnect window (4.4) is `OPEN` |
| `DEGRADED` | Storage unhealthy, journal unreadable, unresolved queue overflow, or the reconnect window is `BLOCKED` |
| `LIVE` | Everything else, including while bars are being repaired |

`LIVE` means live ticks are healthy. It does **not** mean bars are verified. The UI and API show both.

### 4.3 `R04` admission is separate
- `R04` keeps all current checks: no journal entry, no startup fence, stable journal epoch, and the existing coverage and corruption checks.
- In Phase 2 it also refuses a request whose bars include a `REPAIRING`, `ABSENT` or `STUCK` record in a timeframe the request uses.
- **The same checks run at three points:** admission, cache hit, and final publication (`context_service.py:1240-1279`, `:1282-1313`). Admission captures the settlement revision of the ranges used. Publication refuses if that revision changed.
- A normally closed bar in `SETTLING` does not refuse, because it is stored exactly as today. The response marks it provisional.
- **Known-empty `5m` buckets** (5.2) do not add a refusal, and never clear one that comes from another check. The response lists them and is labelled as calculated without them. Otherwise six quiet `6B` buckets would block `5m` indicators permanently.
- **A missing record is not an empty bucket.** For each expected bucket with no stored bar, the check needs a known-empty row (5.1). If there is none, the request is refused, a `REPAIRING` row with reason `record_missing` is created, and the watermark moves back to it.
- Shutdown admission is unchanged. Contract state is never an input to either.

### 4.4 Reconnect window
Each new subscription opens one window per contract, from the last tick before the drop to the confirmed subscription.

| Outcome | Meaning | Contract state |
|---|---|---|
| `OPEN` | Closed `5m` and `15m` bars of the window are being fetched | `RECOVERING` |
| `DONE` | A valid, untruncated reply covered the whole window for both timeframes, and forming bars were handed over | `LIVE` |
| `BLOCKED` | 30 minutes of connected time passed without `DONE` | `DEGRADED`, reason `reconnect_window_blocked`, one incident; retries continue |

- **Valid reply:** every page was fetched, none was truncated or invalid, and there was no provider gap flag. The requested range starts at or before the oldest expected bucket of the window and ends at or after its newest closed bucket.
- A bucket that such a reply omits does not keep the window open. It becomes a normal settlement row.
- The window is stored durably, so a restart does not lose it. A new drop extends the open window.

**Handing over the forming bar**
1. Buffer ticks from the moment the subscription is confirmed, each with its trade time and arrival order.
2. Fetch the REST partial bar for `5m` and `15m`. Record the request time `F0` and the reply time `F1`. Longer forming bars use closed `15m` bars plus the `15m` partial.
3. **Route by trade time.** A tick is used only for the bucket that contains its trade time. A tick for the next bucket starts that bucket. A tick for an earlier bucket goes to that bucket's check and never touches the forming bar.
4. **Remove duplicates** by provider trade ID when one is present. The current tick event has none (`signalr_hub.py:121-130`), so without an ID a tick is applied once per arrival and repeats cannot be detected.
5. **Merge in trade-time order:**
   - High and low: all ticks of the bucket.
   - Close: the tick with the latest trade time, only if that is after `F0`. Otherwise the close of the partial. A late old tick can never move the close back.
   - Volume: partial volume plus ticks after `F0`.
6. **State what is uncertain.** REST gives no last trade ID, so ticks between `F0` and `F1` may already be in the partial. The bar is stored as provisional with the lowest and highest possible volume. If the provider's partial lags behind `F0`, close and volume can also be wrong.
7. If the partial fails, build the bar from ticks and mark it incomplete.
8. The bar is final only after its REST check, which replaces all of its values. **Alerts read only the final, verified bar.**

In 20,000 random sequences per case, v3's merge gave a wrong close in about 11%; this one in 0%, or 0.12% when the partial lags by up to 5 s (Z-10).

---

## 5. Settlement

### 5.1 Settlement record

New table `bar_settlement` in `metadata.db`, one row per `(provider, live_mode, contract_id, timeframe, bucket_start)`:

`bucket_end`, `state`, `reason`, `generation`, `revision`, `first_uncertain_at`, `active_s`, `deferred_s`, `last_progress_at`, `attempts`, `deferrals`, `next_attempt_at`, `verified_at`, `calendar_version`, `incident_id`

- **Rows come from the calendar, not from ticks.** Every expected closed bucket gets a row at close, so a bucket with no trade or a dead hub is still tracked.
- `1d` rows are scheduled from the actual session close.

**Finding holes.** Each contract and timeframe has a durable watermark `settled_through`: every expected bucket from the cutover floor up to it is `VERIFIED` or known-empty.
- At startup, after reopening storage and at every session close, all expected buckets after the watermark are compared with the table and missing rows are added. A newer verified bar therefore cannot hide an older hole.
- **Reopening a bucket is one SQLite transaction:** the row becomes `REPAIRING` with a new revision, and the watermark moves back to the start of that bucket if it was above it. No reader can see one change without the other.
- **Cutover floor:** the start of the earliest session in the verified P1-B inventory, stored when `rest_15m` is first enabled. Older history is marked `legacy` and is not reconstructed. A contract added later uses its first fetched session.
- A bucket closing during cutover belongs to the new mode if its close is at or after the recorded cutover time; otherwise the startup scan adds it.

**Size:** about 2,900 rows a day for 7 contracts. `VERIFIED` rows that are older than 14 days **and** below the watermark are pruned, so about 41,000 rows remain. Before a row is pruned, its bucket must be `COMPLETE` with a stored bar. Unsettled rows are never pruned. One index on `(state, next_attempt_at)` serves the queue; the key serves range reads.

**Known-empty rows are never pruned.** They keep the evidence: request range, the times of the two valid replies, whether the hub was connected throughout, and the revision. For an old bucket there are therefore only three cases: a stored `COMPLETE` bar, a known-empty row, or a missing record, which is refused (4.3). With about 6 empty `5m` buckets in ten days, this adds a few hundred rows a year.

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
ABSENT 5m --confirmed after session-----> known-empty
known-empty --any later bar or trade----> REPAIRING
VERIFIED  --later reply differs---------> corrected, still VERIFIED
```

**No absence is terminal.**
- `ABSENT` never deletes or hides a stored bar. If a bar is stored, the state cannot be `ABSENT`.
- "No tick seen" is valid only if the hub was connected for the whole bucket. Otherwise the bucket stays `REPAIRING`.
- `15m` absent: derived bars that contain it are withheld, alerts are held, and retries continue to `STUCK`.
- `1d` absent: affects only the `1d` chart and requests that read `1d`. It has no derived bars. Retries continue to `STUCK`.
- `5m` absent: affects only `5m` users and does not escalate. A valid `5m` request for the whole session after its close either finds the bar or marks the bucket **known-empty**. If that request fails, it is retried under 8.1.
- Evidence that reopens a known-empty bucket: a tick with a trade time inside it, or any REST reply that contains it (look-back, chart, Repair or backfill).

**Derived bars** are written only when every in-session `15m` source is `VERIFIED`. Otherwise the derived row is `REPAIRING` with reason `source_unsettled` and names the source. A problem in one `15m` bar affects only derived buckets that contain it.

### 5.3 Settlement order

**Proof.** Retirement always needs a *settlement proof*: the existing `TargetRepairReceipt` (`LFS:151-162`). It binds the exact committed spans, the scoped data stamp, the coverage snapshot, the journal entry IDs with sequence numbers, and the fence IDs. There is no new receipt store. A proof lives in memory; after a restart the work starts again at step 0.

| Step | Action | If the process dies here |
|---|---|---|
| 0 | Capture journal IDs with sequence numbers, fence IDs, coverage snapshot and data stamp. Fetch REST **without** opening a repair | Nothing changed |
| 0a | **Equal path**, below | Row stays unsettled; checked again |
| 1 | `begin_paired_repair`: durable `CORRUPTED/repair_in_progress` with a generation | Range reads as untrusted; replayed |
| 2 | Guarded Parquet upsert | New bar present but untrusted; replayed |
| 3 | One SQLite transaction: coverage `COMPLETE` **and** settlement row `VERIFIED`. Mint the proof | Bar trusted; journal and fence remain and are reconciled |
| 4 | Retire the captured journal entries under the proof | Fence remains and `R04` still refuses; reconciled |
| 5 | Remove the captured fence IDs under the proof, only if no overlapping journal entry exists | Done |

**Equal path (0a).** One synchronous block with no `await`. It runs on a storage worker thread, like the existing retirement code, never on the event loop. It takes the locks in the **existing** order (`LFS:1986-1988`, `:2018-2027`) and releases them in reverse:

| Level | Lock | Must hold at this level |
|---|---|---|
| L1 | Dataset quality lock | The stored closed bar, read again now, equals the REST bar after the same normalisation the writer uses |
| L2 | SQLite | Coverage is `COMPLETE` for the exact canonical span. The coverage snapshot and the fence IDs equal those of step 0 |
| L3 | Scoped stamp | The data stamp equals that of step 0, and no conflicting write is in flight |
| L4 | Journal (`_journal_io_lock`) | The journal is readable, entry IDs and sequence numbers equal those of step 0, and no other entry overlaps the span. Generation and contract expiry are checked last, here |

- **Never the other way round.** Code that holds the journal lock must not ask for L1, L2 or L3. Existing retirement holds the quality lock while it waits for the journal, so the reverse order blocks both for good. Step 0 takes the journal lock only for its snapshot and releases it before anything else.
- **The re-read happens under L1 and before L2,** through a synchronous store read. The Parquet writer takes the quality lock, then the file lock, and may then use SQLite (`parquet_store.py:326-335`); reading the file while holding SQLite would reverse that. The ordinary `read_bars` waits for the dataset lane and must not be awaited here (`parquet_store.py:849-880`).
- **Existing checks are reused:** `get_quality_thread_lock`, `hold_scoped_stamp_lock`, the coverage snapshot check and the refusal of overlapping entries (`LFS:2018-2055`). No new lock and no new receipt type.
- The proof is used only through the existing retirement functions, which check it again under the same locks. If anything newer was written in between, they refuse and the newer entry, fence or bar stays.

Then write `VERIFIED` and mint a proof for that span while the locks are held. If any check fails, release all locks, discard the reply and restart at step 0. After two restarts, use steps 1 to 5. **Y-1 shows why:** without the L2 and L3 checks the fence was removed after the compared bar had been replaced; with the existing snapshot check the removal was refused.

**Partial proof.** Only the proven spans are subtracted. A journal entry or fence covering more keeps its unproven remainder, and an entry is retired only when its whole span is proven. `unknown_floor` fences keep their separate protocol unchanged.

- Steps 1 to 3 are the existing paired repair. No new cross-store transaction is introduced.
- Both recovery paths, single-contract and batch, use this order. The settlement reply passes the same validation as every other REST reply. A failed or slow settlement request is contained: it never ends the pass, never extends it beyond the existing recovery timeout, and leaves the bucket unsettled.
- An older generation can neither write nor retire anything. A newer fence is never removed, because removal is by captured ID.
- Derived commits also require an unchanged `15m` source (`require_source_snapshot`).
- Provisional chart bars at +2 s keep today's ordered close/open delivery and durable close acknowledgement. Settlement publishes corrections as separate events.

**Store check (INV-11).** In the write paths this feature adds or changes, a commit may mark a bucket `COMPLETE` only if a closed bar for it is stored. The check runs under the same guard as the commit and covers a bucket only when both its canonical start and end lie inside a committed span and before the closed horizon. Open buckets, partial spans and off-session fragments are not checked. An explicitly empty span list means "no span", never the enclosing range. Applying it to all other callers is a separate packet with its own caller inventory.

### 5.4 Reconciliation
At startup and after storage is reopened, all pending work of **non-expired** contracts is rebuilt from durable state and goes through 5.3. A leftover is never removed just because coverage says `COMPLETE`; it is checked against REST first.

| Durable marker | Phase 1 work item | On P2-B activation |
|---|---|---|
| Journal entry | Its finite interval | Row `REPAIRING`; the entry stays until retired |
| Finite `startup_pending_fences` row | Its interval | Row `REPAIRING`; the fence stays until retired |
| `unknown_floor` fence | Existing protocol | Unchanged |
| Coverage `CORRUPTED`, including `repair_in_progress` | Its range | Row `REPAIRING` |
| Expected native bucket after the scan floor that is not trusted (below) | That bucket | Added by the watermark scan (5.1) |

- **Phase 1 has no settlement table and needs none.** The last row covers closes that were never recorded, because it comes from the calendar and not from the lost event.
- **Trusted** means `COMPLETE` coverage **and** a stored closed bar, both checked. `COMPLETE` without a bar is not trusted, and neither is `PROVIDER_GAP`. The only other settled case is a `5m` bucket whose `PROVIDER_GAP` row carries the reason `confirmed_empty`, written after a valid reply that also contains a later bar.
- **Scan floor.** Each contract and timeframe has a durable floor. It starts at the earliest session of the last 14 days when P1-C first runs; older history is reported by P1-B. After that it only moves forward, over trusted buckets. The first run also covers these 14 days, so contracts stay `DEGRADED` until it ends; the time is measured first (PLAN P1-C). **There is no time limit on the scan:** after an outage of any length it starts at the floor.
- **Bounded work.** Before writes reopen, one finite fence with reason `storage_reopen` covers everything from the floor to now. Each pass settles at most two sessions per contract and timeframe, oldest first, then shortens the fence and moves the floor in one transaction. Until the fence is gone the contract stays `DEGRADED` with reason `backfill_after_outage` and the remaining range.
- If the provider no longer has the data, the range stays fenced and becomes `STUCK`. Only the Owner can accept it as an exclusion.
- The conversion is repeatable: running it twice gives the same rows.

One shared function decides eligibility for every retirement, repair and backfill route. It rejects any contract for which `is_contract_definitely_expired` is true, and any untracked contract.

### 5.5 Release rule

**Phase 1: two separate values [O-2, O-6, V-1].** `_can_release_contract_to_live` and the state that the feed uses internally are unchanged. P1-A2 adds a second value, computed from the first:

| Value | Used by | Changed by P1-A2 |
|---|---|---|
| **Operational state** (`c_state.state`, `_feed_state`) | Alert permission, close tags, watchdog flush, retry, write ownership, scanner readiness | **No** |
| **Published state** (`published_state`, `published_feed_state`) | The feed label and its tooltip, nothing else | Yes, new |

**Status fields.** `GET /api/status` and the `feed_status` message on the WebSocket carry the same fields. The new ones are **added**; no existing field changes its meaning.

| Field | Meaning | Status |
|---|---|---|
| `feed_state`, `contracts[].state`, `scanner.contracts[].state` | Operational state | **Unchanged** |
| `live_alerts_enabled`, `contracts[].scanner_ready`, `scanner.contracts[].ready` | Alert permission and readiness, from the operational state | **Unchanged** |
| `contracts[].published_state` | State to display for this contract | New |
| `contracts[].alerts_held_reason` | `alerts_held_1m_gap` while the two states differ, otherwise `null` | New |
| `published_feed_state` | State to display for the whole feed: `feed_state`, or, if that is `DEGRADED` or `RECOVERING` without a global recovery, the worst `published_state` | New |

**Who reads what in the browser**

| Reader | Field |
|---|---|
| Feed label and tooltip (`TopToolbar.tsx:38-79`, `:279-283`) | `published_*`, shown with "alerts held" when a reason is set |
| Indicator refresh on forming ticks, on the pane and off the pane (`ChartPane.tsx:2351-2377`, `:5953-5972`) | Operational state |
| Health store and WebSocket client (`agentStore.ts`, `wsClient.ts:134-166`) | Operational state; they do not store the new fields |
| Contract retry after a disconnect (`App.tsx:606-655`) and the scanner badge | Operational state |

- **The new fields are valid only together with the message that brought them,** or until a newer label-only message (below) replaces them. When a newer status without them is accepted, the label drops the old values and shows `feed_state`. `App.tsx:610-640` merges field by field, so this needs an explicit rule; otherwise an old `LIVE` stays on screen. The same applies where an earlier status is kept after a resume (`App.tsx:965-1002`).
- While the browser's WebSocket is not connected, the label shows the operational value, also for a REST status at start.

The published state is `LIVE` while the operational state is `DEGRADED` only if a **verdict** says that quiet `1m` minutes are the only reason.

**Classification.** Every pass sorts each `1m` problem. Anything not listed as excusable blocks.

| Class | Cause | Effect |
|---|---|---|
| Omitted | The minute is missing from a valid reply: all pages fetched, no invalid bar, no truncation, no `provider_gap`, no failed sub-range, and the requested range contains the minute | May be excused |
| Reply not usable | Failed or timed-out request, failed sub-range, truncation, `provider_gap`, invalid reply | Blocks its whole range |
| Contradicting evidence | Invalid bar, rejected or discarded tick, a write that did not commit or was replaced by a newer writer | Blocks each minute concerned |
| Anything else, or a mix | Includes an unknown cause | Blocks |

**Unresolved faults keep their cause.** Blocking items are kept as obligations with cause and range. A later fetch does not erase them:
- *Reply not usable* ends only for the part of its range that a later **valid** reply covers.
- *Contradicting evidence* ends only by **verification after the fault**, minute by minute, as defined below. A bar that was already `COMPLETE` and a valid reply that omits the minute both leave it open.
- One reply can both open an obligation and omit a minute. The obligation wins.

**Verification after the fault.** Each obligation of the class *contradicting evidence* stores a **fault number**: the newest repair number that the store has issued when the fault is recorded. Repair numbers are the existing `fence_seq`. They only increase while the app runs (`publication.py:164-174`). After a restart, the start number is restored as defined under "The record survives a restart". An affected minute is released only if **one** repair meets all of these:

| # | Condition | Evidence |
|---|---|---|
| 1 | It started after the fault | Its `fence_seq` is **greater** than the fault number. `begin_paired_repair` issues it before the REST request is sent (`LFS:7389`, `:7404`), so the reply is newer than the fault too |
| 2 | The provider confirmed this minute | A validated, closed bar for exactly this minute is in **this repair's own reply**, not only in the cache |
| 3 | The bar was recorded | This repair wrote that bar and committed its minute as `COMPLETE`. The commit refuses when a newer repair overlaps (`sqlite_store.py:5228`, `:5250`) |
| 4 | It still belongs to the current feed | The existing write guard and generation check pass, for the write and again when the obligation is released (`LFS:7782`) |

- **`COMPLETE` alone is never enough, not even a newer one.** A repair also records `COMPLETE` for minutes that it took from the cache and the reply omitted (`LFS:7733-7740`, `:7838-7851`). Conditions 1 and 2 are therefore checked against the repair itself, not read back from the coverage table.
- Only proven minutes are released; the rest of the range stays open. A fault recorded while a repair is running stays open after it, because its number is not smaller than that repair's.
- Obligations survive a new generation, further retries and **a restart**. Age never releases them. If the time of a fault is unknown, the whole requested range is blocked.
- The equal path of 5.3 opens no repair and has no number, so it does not release an obligation.
- **No extra request is made.** If no later recovery pass brings the minute, the label shows the operational state, as today, until one does. **Neither a restart nor a finished full pass releases it.** If the provider never returns the minute, that contract's label keeps following the operational state for the rest of Phase 1. Alerts are not affected.

**The record survives a restart.** Each open obligation of the class *contradicting evidence* is kept in a small file, `feed_fault_ledger.json`, next to `close_intent_journal.json`. An entry holds provider, mode, contract, cause, minute or range, and fault number.

- **Written at once.** The entry is written to disk (temporary file, `fsync`, replace, as for the close journal, `LFS:1644-1706`) in the same step that records the fault, before any other task runs. This covers faults seen by the live path as well as by a repair. A minute that is already listed is written again only if its fault number rises.
- **Released last.** An entry is removed only after the four conditions above are met and the bar is committed. If the app stops between the commit and the removal, the entry stays, and a later repair proves the minute again.
- **Loaded before use.** Entries are loaded before the first repair and the first verdict, and again when a contract is added back. The verdict itself is still not stored.
- **Order across the restart.** The coverage tables hold only the numbers of repairs that wrote something (`sqlite_store.py:1644-1658`), so the counter could restart below a stored fault number. At start it is raised to at least the highest fault number in the file. Every repair after the restart therefore has a greater number than every fault before it, and no repair from before the restart can still finish.
- **If the file cannot be trusted, the past is unproven.** A second file, `feed_fault_ledger.created`, records that the ledger has been set up. If it exists and the ledger is missing or unreadable, **every** in-session minute from the contract's oldest stored `1m` coverage up to this start becomes an obligation with cause *unknown*, also outside the range of the first request. The new ledger lists them before any verdict, and each one is released only by the four conditions. In practice the label then follows the operational state for the rest of Phase 1.
- **If a write fails,** no verdict is given until a write succeeds; it is tried again on every watchdog tick. The outdated ledger is removed at once, so that a restart in this state falls under the rule above.
- **Accepted exception [O-7].** All three must happen: the write fails, the removal fails too, and the app stops before a retry succeeds. The old ledger then looks valid at the next start, and the fault is unknown. No other loss of a recorded fault is accepted. While the app is still running, the fault stays in memory and there is no verdict. The failed write and the failed removal are both logged as errors.
- *Reply not usable* is not stored. It says nothing about a minute, and after a restart the first full pass needs its own valid reply for every range it requests.
- Nothing operational reads either file: no alert, close tag, write, retry, request range or fence.

**The verdict is true only if all of these hold:**
1. Every minute that the existing rule reports as blocking is *omitted*, and no obligation is open.
2. For each such minute, the covering `5m` and `15m` bars are each `COMPLETE` with a stored closed bar, or still forming, or closed no more than 30 s ago.
3. No `1m` range of the last 15 minutes is `CORRUPTED` or `TRUNCATED`.
4. No other timeframe has a gap, no other step of the pass reported one, and every other release condition holds.

A minute without a later bar in the reply is excused only while condition 2 allows it. After the `5m` bar has closed for 30 s, its stored native bar is the proof that the provider had passed that minute.

**Lifetime.** The verdict is bound to the global and contract generation. **Any** later write to the operational state clears it, even `DEGRADED` over `DEGRADED`. It is ignored when the hub is down, a subscription is pending, storage is unhealthy, or there is an overflow, a pending corrupt commit, a global recovery or an unreleased writer. It is held in memory only: after a restart there is none, so the published state equals the operational one until a full pass has finished.

**Display during a retry (at most 60 s).** When the watchdog retries a contract whose verdict is valid, `published_state` stays `LIVE` while the operational state is `RECOVERING`. This exception is for display only and belongs to that one retry:
- It is bound to the global generation and to the contract generation that this retry has just received.
- It is set before the retry sends its first status, so the label does not flicker (`LFS:13957-13969`; the batch path likewise).
- It ends at the first of these: 60 s; any new blocking item in the classification above; any further write to the operational state; a new generation or another retry; any condition that also invalidates the verdict. When the retry ends, only a new verdict can show `LIVE`.
- With `per_contract_recovery_enabled` off there is no verdict and no exception: published equals operational.

**A change of the label alone travels separately.** Expiry after 60 s or a new blocking item changes only the published state. It is sent as its own WebSocket message, `feed_display`, never as `feed_status`. A `feed_status` with an active `feed_state` starts a contract retry and aborts the running one when contracts are unresolved (`App.tsx:642-655`, `:398-405`), even if nothing operational has changed.

| | `feed_display` |
|---|---|
| Content | `boot_id`, `status_seq`, `published_feed_state` and, per contract, `published_state` and `alerts_held_reason`. **No operational field** |
| Sent when | The watchdog tick finds that these values differ from the last ones sent. It advances `status_seq` first |
| Not sent when | An operational change is sent anyway. That `feed_status` already carries the new fields. **P1-A2 adds no `feed_status` message** |
| Accepted when | A complete WebSocket status has been received on this connection, `boot_id` is the active one, `status_seq` is not below the last accepted status and is above the last accepted `feed_display` |
| Effect | Updates the feed label and its tooltip, nothing else |

- It has its own listener in the browser. It does not reach the `feed_status` listeners, `retryUnresolvedContracts`, the health store or indicator refresh. It aborts nothing and fetches nothing. Its values are kept apart from `statusData`.
- **It does not advance the operational sequence** of the WebSocket client or the health store. The server can advance `status_seq` for an operational change without sending it (`LFS:1276-1277`). If `feed_display` moved that mark, a REST status with this change would be refused as old.
- The label uses the newer of the last accepted status and the last `feed_display`, by `status_seq`. A new boot ID or a reconnect discards the kept `feed_display`.
- **Operational changes are handled as today,** including the contract retry.

**Alerts are unchanged by construction [O-6].** None of these points reads the published state:

| Point | Reads |
|---|---|
| Watchdog flush of closed bars (`LFS:17048-17071`) | Operational state and write ownership |
| Tag on a live close (`LFS:16879-16885`) | `is_contract_live_alerts_enabled` (`LFS:1189-1242`): operational state |
| Tag `RECOVERED_HISTORICAL` (`LFS:8425`, `:9999`) | The recovery pass that produced it, which still runs |
| Alert evaluation callback (`main.py:282`, `alert_service.py:260`, `:331-345`) | The same check, and the tag |
| Delivery | The outbox, which holds only events that passed the two points above. It reads no feed state |

- After a restart the alert condition starts as today: closed until the operational state is `LIVE`. No new flag has to be restored.
- Its generation check is today's: a stale pass aborts before it can write the state.
- The label reads, for example, `Feed: LIVE (alerts held)`, and the tooltip names the contracts, so `LIVE` is not mistaken for "alerts on". The scanner badge keeps showing the operational state.
- **Consequence:** recovery passes on quiet contracts continue about every 15 s, as today. The published state ends the false `DEGRADED`; Phase 2 ends the work behind it.
- **P1-A1 does change how often alerts are allowed**, because contracts really recover. In one replayed `6B` hour the number of closes allowed to alert rose from 4 to 48. The condition itself is the same.
- **Known limit:** when a whole `5m` bucket has no trade, the contract shows `DEGRADED` for about 10 to 12 minutes and then recovers by itself (Y-8). This happened 6 times in ten days, all on `6B`. Phase 2 removes it.

**Phase 2.** A contract is released to `LIVE` only when all of these hold:

| Condition | Source |
|---|---|
| Hub connected and this contract's subscription confirmed | 4.2 |
| Reconnect window `DONE` | 4.4 |
| Storage healthy and journal readable | 8.3 |
| No writer from an earlier generation, no unresolved overflow | existing checks |

Conditions on individual closed bars move to the settlement table. This is enabled only when 5.1–5.4 and the `R04` addition in 4.3 are active.

A repair never sets `write_owner_mode = "RECOVERY_OWNED"` for the contract.

---

## 6. Verification Schedule

1. **First check at +10 s.** `15m`, `5m`, and `1d` at session close.
2. **Second check for `15m` and `1d`** at the **later** of close +30 s and first reply +20 s.
3. **`5m` second check** is the next `5m` request, which re-reads recent buckets **[O-4]**.
4. A reply received before close +10 s never records a gap, including chart requests.

**Look-back.** Each `15m` request covers the previous 3 hours (12 buckets) and each `5m` request the previous 30 minutes, in the same call. For an already `VERIFIED` bucket:

| Reply | Result |
|---|---|
| Same after normalisation | Nothing is written and no event is sent |
| Different | One correction through 5.3; dependants and alerts re-evaluated once for that new revision |
| Bucket omitted, or reply truncated or invalid | The stored bar and its state are kept. The omission is counted in diagnostics |

**One shared admission.** Today one semaphore serves the REST client **and** the login service (`main.py:191-202`, `auth.py:616`). It is replaced by one priority admission with the same limit of 4 for both. Chart requests pass through it too, so a check can overtake a chart request that is already waiting.

**A permit covers one HTTP attempt or one page, never a job.**
- It is returned before a token refresh, a retry delay, a 429 pause or the next page. Each of these asks again. Holding it across a token refresh deadlocks when four requests get a 401 together (Z-7).
- Login has priority 0. One login runs for all waiting requests, as today.
- **Cancellation.** Before the grant: the request leaves the queue. After the grant, even if the task has not resumed: the permit is returned exactly once. A cancelled entry still in the queue is skipped. At shutdown the queue is closed and every waiting request ends with an error.
- **429:** no new permit is granted until the cooldown ends. Attempts already sent finish normally.
- **Timeouts.** Today's 25 s limit includes the wait for a permit, so a waiting request fails without having been sent (Z-9). In v4 the 25 s start with the grant. The wait has its own limit for priorities 5 to 8: 45 s, then a visible "busy" error, never a silent drop. Checks have no wait limit, because their schedule decides.

| Priority | Work |
|---|---|
| 0 | Login and token refresh, then the reconnect window |
| 1 | `15m` first check |
| 2 | `15m` second check |
| 3 | `5m` check |
| 4 | `1d` first, then `1d` second check |
| 5 | Repair button |
| 8 | Chart requests; background `1h`/`4h` sources |

- **Boundary window:** from each `15m` close +3 s until the `15m` first checks finish, at most until +26 s, chart and background work may hold one slot together. Outside it they may use all four. The cost: up to three slots can stay empty for the few seconds before +10 s. There is no permanent reservation.
- The boundary window applies only in `rest_15m` mode.
- **No starvation:** work that has waited 20 s moves to priority 2. Outside the boundary window, every eighth permit goes to the longest-waiting work of priority 3 or lower that has waited 20 s, even if priorities 0 to 2 never run dry. Without that rule, chart requests got nothing during two minutes of continuous checks; with it all eight were served, the slowest after 48 s (Z-7).
- **Requests already running** when the window starts are not cancelled. The simulation includes them.
- The scheduled token refresh avoids the period from 30 s before to 60 s after each `15m` close.
- Work due at the same moment is queued in priority order before any of it is admitted.
- One request in flight per contract and timeframe. A due check whose range is inside a waiting request is merged into it; an already started request is not extended.
- Each request has a sequence number. A reply is ignored for a bucket that already has a result from a later request.
- Checks call the REST client directly, because the chart path skips REST for ranges already `COMPLETE`.
- All work shares the 429 cooldown. After it, overdue checks are merged to one request per contract and timeframe and admitted in priority order, contracts in rotation.

**Request budget per contract-hour:** 12 `5m` + 8 `15m` = 20, or 140 for 7 contracts, plus 7 `1d` pairs a day. This is a calculation of jobs. The soak reports actual HTTP attempts and pages.

**Timing targets [V-6]**

Simulated with the real REST client and the real login service, with chart traffic from 0 to 40 requests a minute plus bursts of 8 at the close and at +9.9 s (Z-8):

| Latency per call | `15m` first checks | The same, all tokens rejected at +10 s | `15m` second checks | Longest chart wait |
|---|---|---|---|---|
| 1.3 s | +12.9 s | +15.5 s | +37.0 s | 14.0 s |
| **5.7 s** | **+21.5 s** | +28.5 s | +98.5 s | 44.4 s; 1 request refused |
| 8.0 s | +26.2 s | +35.6 s | +109.4 s | 45 s limit reached; up to 18 of about 76 refused |

- **Target:** all `15m` first checks by +25 s at 5.7 s latency when no token is rejected. A rejected token at the boundary misses it by about 3.5 s; this is reported, not hidden.
- Second checks have no deadline target. They only correct, and their delay is reported.

The check deadline and the alert delay are measured separately (PLAN section 4).

---

## 7. Alerts

### 7.1 Inputs
- Evaluation starts when the final `15m` bar passes its first check and the `135m` bar has been rebuilt.
- Required and `VERIFIED`: the trigger `135m` bar, the previous `135m` bar, the `45m` and `15m` bars shown in the message, and the `405m` bars from the zone's formation to the trigger. Older `405m` defects keep today's quality flags.
- The `1m` and `5m` fallbacks and vetoes are removed together, at all four load sites and in the message and dataset flags (`alert_service.py:873-1003`, `bt7h_dataset_service.py:1799-1829`). A missing input holds the alert; it is never replaced by a finer timeframe.

### 7.2 Consistent read
1. For **every** input range, including the zone's `405m` history and the bars used only in the message, capture the scoped data stamp, the coverage snapshot and the settlement revision. If a conflicting write is in flight, no stamp exists: wait and capture again.
2. Read the bars and evaluate.
3. Under the existing lock order, hold the scoped stamp lock, compare all three again, and commit the ledger row, claim and outbox row in one SQLite transaction before releasing it.
4. If anything changed, discard and re-evaluate, up to 3 times, then hold with a reason.

A coverage generation alone is not enough: a Parquet-only write does not change it (Y-2).

### 7.3 Alert ledger
New table `alert_zone_event`. It is the durable identity of an alert. The outbox stays a delivery queue.

| Field | Purpose |
|---|---|
| `event_id`, `parent_event_id`, `kind` | `ORIGINAL`, or `CORRECTION` linked to its original |
| Contract, mode, business calculation version, zone, claim group, `135m` bar time, direction, case | What was detected |
| `input_revision` | Inputs it was based on |
| `state`, `reason`, `outbox_id`, time of each transition | Lifecycle and metrics |

Unique: one `ORIGINAL` per contract, mode, version, **zone and bar**, whatever its claim group; one `CORRECTION` per original. Replaying the same work therefore changes nothing.

```text
HELD --> QUEUED --> SENDING --> DELIVERED --> CORRECTED | RETRACTED
HELD --> SUPPRESSED (over 600 s)     QUEUED --> WITHDRAWN
SENDING --> FAILED                   SENDING --> UNCERTAIN (result unknown: restart or timeout)
UNCERTAIN --> SENDING (still valid)  UNCERTAIN --> CORRECTED | RETRACTED (obsolete, never sent again)
```

- `SENDING` is written **before** Telegram is called, so a restart can tell "never sent" from "maybe sent".
- **`UNCERTAIN` is sent again only while it is still valid.** After a restart it waits until its inputs have been read again. If the signal is unchanged and at most 600 s old, the same message is sent again. Past 600 s it is not sent; it stays `UNCERTAIN` and is reported.
- **The dispatcher asks the ledger.** In one transaction it checks that the event is `QUEUED` or a still-valid `UNCERTAIN`, then writes `SENDING`. A payload whose event has moved on can never be sent, whatever the outbox row says.
- Each expected `135m` close also has one evaluation row: `no_signal`, `blocked` or `signals(n)`. Two zones on one bar give two ledger rows. A `blocked` close has no known signal yet; it is evaluated when its inputs are verified, and the delay is always counted from the bar close. An `ORIGINAL` takes the zone claim when it is recorded.

| Verified after close | Action |
|---|---|
| Up to 30 s | Send |
| Over 30 s, up to and including 600 s | Send with the delay in the text |
| Over 600 s | Do not send; `SUPPRESSED`, shown in the UI. The zone still counts as touched **[O-5]** |

### 7.4 Corrections **[O-3]**
**A signal change** means that the signal disappeared or its direction changed. A different price, volume, case or claim group with the same direction updates an unsent message and is recorded, but sends nothing after delivery. Volume matters only through its effect on the signal.

| Original is | Signal disappeared | Direction changed |
|---|---|---|
| `HELD` or `QUEUED` | `WITHDRAWN`; claim released | Updated in place |
| `SENDING` | Store the wanted outcome on the event; applied with the result (below) | Same |
| `DELIVERED` | One correction, `RETRACTED`; claim released | One correction, `CORRECTED`; claim kept |
| `UNCERTAIN` | Retire the original, then as `DELIVERED` | Retire the original, then as `DELIVERED` |
| `SUPPRESSED` | Recorded; claim kept (O-5) | Recorded |
| `FAILED` | Recorded; claim kept, as today | Recorded |

- **Obsolete `UNCERTAIN` original: one transaction** does all of this or nothing: the outbox row of the original becomes `EXPIRED`; one correction linked by `parent_event_id` is queued; the claim is released or kept as in the table; the ledger state changes. The text of the correction makes sense to someone who never received the original.
- **A send already in progress** cannot be stopped. The transaction that records its result also reads the wanted outcome. Delivered or unknown: apply the `DELIVERED` row. Definitely not sent: `WITHDRAWN`, no correction, and the claim is released if the signal disappeared.
- **A crash in between:** startup turns `SENDING` into `UNCERTAIN` and applies a stored outcome in the same transaction, before the dispatcher starts. Without this step the old message could go out once more; the model found that case.
- A correction is not sent while its original still has a `PENDING` row.
- All 1,056 valid orders of send, result, crash and change were checked: no obsolete original is sent after the change is known, no second correction, no lost claim. With v3's rules 540 of 1,064 failed (Z-11).
- Any further change after a correction is recorded but not sent.
- **Releasing a claim** happens in the same transaction as the state change. It deletes only the claim whose version, zone, group and first event match the original.
- **A released zone can be claimed again only by a `135m` bar strictly later than the withdrawn or retracted one.** If the signal reappears on the same bar it is recorded, not sent. Without this rule the same bar takes the claim back silently and the next real touch is lost (Y-3).
- **Moving to another claim group** is one transaction. If the target group is free, the event takes it and gives up its old claim. **If the target group already has an owner, nothing moves:** the owner keeps its claim, the event keeps its old claim, and `group_conflict` is recorded. A later retraction of the event releases only the claim it still holds. v3 released the old claim here, so the zone could alert twice (Z-11).

**Outbox.** A correction uses `alert_kind = CORRECTION` and an internal suffix on `strategy_version`, so it cannot collide with its original. No outbox schema change. The suffix never leaves the outbox: history, API and exports show the business version, `event_id` and `parent_event_id` from the ledger. Statistics count originals from the ledger and messages from the outbox, separately. Cleanup keeps an original while its correction exists.

**Delivery guarantee:** one durable original and at most one durable correction per zone and bar. Telegram delivery is at least once: a crash after sending and before recording can repeat a message, but only the same, still valid one.

---

## 8. Retry, Escalation and Storage Recovery

### 8.1 Retry
- Delays: 15, 30, 60, 120, then 300 s.
- **Progress** is only: a range became `VERIFIED`, or a journal entry, fence or storage barrier was durably cleared. A changed reason is not progress.
- Five attempts without progress become `STUCK`.
- The watchdog also relaunches a contract that has been `RECOVERING` with no active task for one retry interval.

**Clocks.** Each uncertain range stores accumulated seconds, so a restart neither resets nor inflates them. Time while the app is stopped does not count.

| Situation | Attempts | Clock | Visible outcome |
|---|---|---|---|
| Normal retry, hub connected | counts | `active_s` | `STUCK` after 5 attempts or 30 min |
| 429 cooldown or executor queue full, hub connected | no | `deferred_s` | `STUCK` after 30 min, reason `provider_rate_limited` or `executor_overloaded`; the message says no attempt was made |
| Hub down or signed out, unplanned | no | contract outage clock | Contracts are `DISCONNECTED`; after 30 min of open market, one incident for the whole hub, or for one contract if only its subscription is missing. Ranges show `waiting_for_connection` |
| Hub paused by the user | no | none | `paused by user`, no incident |
| Storage unhealthy | no | app outage clock | One app-wide incident after 5 failed probes |
| Market closed (daily break, weekend, holiday) | counts only for due work | outage clocks stop | — |

Every uncertain range is therefore verified, `STUCK`, or covered by a visible contract, app or user-pause reason within 30 minutes of counted time.

### 8.2 Incidents
- Identity: contract, timeframe and earliest uncertain bucket, stored in the settlement row, so a restart does not create a new one. A storage fault is one app-wide incident.
- One durable Telegram intent per incident, with the at-least-once limit in 7.4. A contract or app incident covers its ranges: they create no messages of their own while it is open.
- The incident closes when its range is verified, or when the connection or storage is healthy again.

### 8.3 Reopening storage
Health flags are re-probed with the same backoff. Writes reopen only after all of these, in order:

1. SQLite, Parquet and the journal each pass a write-and-read-back probe.
2. Writers from the previous generation have finished or been rejected.
3. The journal is reloaded from disk and its epoch advanced.
4. **Uncertain ranges are recorded durably.** Phase 1: one finite `startup_pending_fences` row with reason `storage_reopen` per contract and timeframe, from the scan floor (5.4) to now, plus known overflow ranges. Phase 2: settlement rows. `R04` refuses these ranges in both phases.
5. Reconciliation (5.4) is queued.

- If a step fails, the app stays `DEGRADED` with that step as the reason.
- Closes that arrive while storage is blocked cannot be written anywhere. They are found again by the scan in step 4, not from memory. If the app dies while blocked, the same scan runs at startup.
- Rows are written before writes reopen, so no window exists in which a lost close is untracked.

### 8.4 Maintenance
`coverage_fence_log` is pruned to its cap and the WAL checkpointed while running. `startup_pending_fences` is never pruned by age.

---

## 9. Calendar

- Early closes become data: product group, date, close time, source, retrieval date, and `confirmed` or `unconfirmed`. The set has a version number.
- Phase 1 changes only the two observed sessions, each with a source **[V-4]**: FX on 12-24 and metals on 11-27. Metals on 12-24 and all equity-index rows stay as they are.
- CME usually finalises hours about two weeks ahead, so later rows are added when published. Until then the current rule applies and is marked `unconfirmed`.
- **A bar outside the calendar is kept.** It is stored as a mismatch record, shown in diagnostics and on the native chart, and excluded from derived bars and alerts until the calendar is corrected.

**Activation has one owner.** Shipping a row does not activate it. `metadata.db` stores the active calendar version, and the app uses only that one.

| Row affects | Activated by |
|---|---|
| Only sessions that have not opened yet | The app, at startup. No stored bar is affected |
| Any session with stored data | Only the offline P1-B command, after the Owner's approval |

**The command never changes the live data folder.** It works on a copy and swaps the two at the end. The marker is a file next to the data folder, written and flushed **before** anything else.

| Step | Action | Marker |
|---|---|---|
| 0 | Check: app stopped, enough disk space, data folder is not a mount point, verified backup exists. If the target version is already active, verify and stop | none |
| 1 | Write the marker with run ID, target version, manifest hash and backup hash | `PREPARING` |
| 2 | Copy the data folder: SQLite with its WAL, Parquet and journal | `PREPARING` |
| 3 | In the copy: refetch native bars, including `1d` with the new close; rebuild derived bars; set the calendar version | `PREPARING` |
| 4 | Verify every bucket of the manifest in the copy: `COMPLETE`, bar stored, values match the new version | `PREPARING` |
| 5 | Close the copy and change the marker | `SWAPPING` |
| 6 | Rename the live folder to `data.prev-<id>`, then the copy to the live name | `SWAPPING` |
| 7 | Remove the marker | none |

- **The app refuses to start while the marker exists** and says which command to run. No reader, chart, indicator or alert can see a mixture. Data, coverage and calendar version become visible together, with one rename.
- **Resume** repeats from step 2 while `PREPARING`, and only finishes the renames while `SWAPPING`. **Abort** is possible while `PREPARING`: delete the copy, then the marker. The live folder was never touched.
- **Older builds** do not know the marker. While `PREPARING` they would still find consistent old data. The runbook forbids starting them. If one creates a new, empty data folder between the two renames, resume detects a folder it does not expect and stops.
- **Buckets that cannot be verified.** Two valid replies without the bar are evidence, not proof. Such a bucket blocks activation, unless the approved manifest lists it as an exclusion. An excluded bucket keeps a fence with reason `calendar_excluded` and stays refused.
- **Restore** uses a backup taken before step 1, so it never contains a half-finished run. `data.prev-<id>` is kept until the Owner approves its removal.
- Docker mounts the data folder as a volume, which cannot be renamed. The command refuses there; that deployment is not covered.
- With real stores and real process death at each step, v3's procedure served mixed data after 3 of 5 kills. This one never did, and resume and abort both worked (Z-12).
- If no CME source is found, nothing is activated. Those windows stay as mismatch records and are reported as **not repaired**.

**Effect on `1d` padding.** A changed close changes the padded request end only when the requested span starts or ends between the old and the new close. In 2,867 changed spans around the two sessions, none was outside that interval (Y-5).

---

## 10. Rollback and Compatibility

| Stored state | Read by the baseline | Rollback |
|---|---|---|
| Phase 1 repaired bars and coverage | Works in replay; keeps them (X-14) | Revert code and restart. The old `1m` status rule and the original defects return |
| `storage_reopen` fences | Treated as any finite fence; can block for good (X-6) | See "Fences before reverting" |
| `confirmed_empty` reason on a `PROVIDER_GAP` row | Reason ignored | None |
| Published state and its verdict | Never stored | None |
| `feed_fault_ledger.json` and `.created` | Ignored | When reverting P1-A2, and after a data restore, remove the ledger and **keep** `.created`. Faults from the time in between are unknown, so a later start treats the past as unproven |
| Activated calendar version | Ignored; old boundaries are computed | Data restore (section 9) |
| `bar_settlement`, watermark, reconnect window | Ignored **[V-5]** | Switch to `legacy_1m` and restart |
| Withheld derived bars | Appear as missing | Old recovery handles or marks them |
| Zone claims, including released ones | A claim blocks the zone; a released zone can be claimed by the same bar | Keep claims. For a retracted bar still being evaluated, write its claim back before switching |
| `SUPPRESSED` events | Their claims remain, so the zone stays touched | None |
| `HELD` originals | Not in the outbox, so never sent | Listed in the rollback report |
| `QUEUED` originals and corrections | Sent as normal rows by the old dispatcher | Expire unsent corrections; keep originals under 10 min old |
| `SENDING` and `UNCERTAIN` | `PENDING` in the outbox; would be sent again, even if obsolete | Expire the outbox row of each one before switching, then list them |
| Original with a queued correction | Both `PENDING` | Expire both; the ledger keeps the retraction |

**Order when switching or rolling back:** stop evaluation; stop the dispatcher and wait for the send in progress; apply the table; change the mode; restart. The same order applies when enabling `rest_15m`.

**Fences before reverting P1-C.** The order is fixed:
1. Stop taking new work and let the current build settle its `storage_reopen` ranges.
2. The rollback check counts the remaining ones. **If any is left, it refuses the revert.** Listing them is not enough.
3. The Owner then chooses: wait, use the data restore, or revert knowingly with the listed contracts blocked. A fence is never deleted to get past this check.

The check only reads, so it can be repeated after a crash.

**What a restore cannot undo:** a delivered Telegram message. Claims, suppressions, retractions and the ledger exist only locally and cannot be fetched from REST.

**Order of a data restore with alert state.** The dispatcher stays off until the last step:
1. Export ledger, claims, released-zone records and outbox from the current state, with a hash.
2. Restore the backup into a separate folder and merge there, in one SQLite transaction:

| Order | Item | Which side wins |
|---|---|---|
| 1 | Ledger, by `event_id` | The later state in this order: `HELD`, `QUEUED`, `SENDING`, `UNCERTAIN`, `FAILED`, `DELIVERED`, then the final states. A final state never goes back |
| 2 | Released zones | Both sides are kept; the latest released bar counts |
| 3 | Claims | Derived from the merged ledger: a claim exists only if its event still holds it. If two events claim one group, the earlier claim stays and `group_conflict` is recorded |
| 4 | Outbox | Rebuilt from the ledger. A row stays `PENDING` only if its event is `QUEUED` **and** at most 600 s old. Every other `PENDING` row becomes `EXPIRED` |

3. `SENDING` and `UNCERTAIN` rows are not sent after a restore. They are listed.
4. Check that no `PENDING` row belongs to a retired event, then swap the folders as in section 9 and start.

A crash before the swap leaves the current state untouched, and the merge starts again from the export. Merging twice gives the same result.

- The switch `FEED_AUTHORITY_MODE` (`legacy_1m` or `rest_15m`) selects **code paths**. It does not undo data.
- **Data restore** is a separate offline procedure: stop the app, back up the current state, restore SQLite with its WAL, Parquet and journal from the same backup, merge alert state as above, then start and let reconciliation refetch what was written since. It is rehearsed on a copy before any backfill write.
- Unless V-5 passes for a phase, that phase must use the data restore.

---

## 11. Invariants

| ID | Invariant |
|---|---|
| INV-1 | Every **expected** closed bucket after the cutover floor has a settlement row or lies below the watermark. Nothing is skipped silently. |
| INV-2 | A `15m` problem blocks only derived buckets that contain it. |
| INV-3 | No reply received before close +10 s records a gap. |
| INV-4 | A stored bar is replaced, never deleted first. An omission never overwrites a verified bar. |
| INV-5 | No `1m` condition changes contract state, alert eligibility or a derived bar. Phase 1 covers only the published state (5.5). |
| INV-6 | Every uncertain range becomes verified, or has a visible bounded outcome as defined in 8.1. The one exception is a known-empty `5m` bucket, which is shown as empty and can reopen. |
| INV-7 | Journal entries and fences are retired only under a settlement proof, journal first, and only for proven spans. |
| INV-8 | Every contract-wide unhealthy flag can clear without a restart, only through 8.3 or 4.4. |
| INV-9 | A derived bar commits only if its `15m` source is unchanged. |
| INV-10 | A bar outside the calendar is kept and reported, and is not used in derived bars. |
| INV-11 | A write path of this feature never marks a closed canonical in-session bucket `COMPLETE` without a stored closed bar. |
| INV-12 | No route in this feature changes data, journal entries or fences of an expired contract. |
| INV-13 | An alert is recorded only if the data, coverage and settlement revision of all its inputs are unchanged since they were read. |
| INV-14 | At most one original and one correction per zone and bar. |
| INV-15 | An older reply never overwrites a newer result. |
| INV-16 | A contract is `LIVE` only with a confirmed subscription and, in Phase 2, a `DONE` reconnect window. |
| INV-17 | A released zone is claimed only by a strictly later bar. |
| INV-18 | A calendar version that affects stored data becomes active only after that data has been rebuilt and verified. |
| INV-19 | In Phase 1, the published state is read only to draw the feed label and its tooltip. A change of the label alone is never sent as `feed_status` and starts no retry, abort, fetch or indicator refresh. Existing status fields keep their operational meaning on REST and WebSocket. |
| INV-20 | An obsolete alert payload is never sent after the change is recorded, except by a send that had already started. |
| INV-21 | A REST or login permit covers one HTTP attempt and is returned exactly once. |
| INV-22 | A bucket without a stored bar is treated as empty only if a known-empty record exists. |

INV-5 is complete only after Phase 2. INV-1, 13, 14, 17, 20, 21 and 22 start with Phase 2.

---

## 12. Failure Coverage

| Class | Cause | Required outcome | Exit |
|---|---|---|---|
| Transport | Socket drop | `DISCONNECTED` → `RECOVERING` → `LIVE` | Window fetch |
| Transport | `RECOVERING` with no active task | Relaunched | Watchdog |
| Transport | 429 | Stay `LIVE`; checks paused. With an open reconnect window: `RECOVERING`, then `DEGRADED` after 30 min | Cooldown, or `STUCK` naming the rate limit after 30 min |
| Transport | Reconnect inside a forming bar | Bar provisional; corrected after close | 4.4, then first check |
| Transport | Reconnected, window not fetched | Not `LIVE` | 4.4 |
| Transport | Hub down for long | `DISCONNECTED`; one incident after 30 min of open market | Reconnect |
| Auth | Session or key rejected | `DISCONNECTED` with reason | Owner signs in |
| Tick | Late trade | No state change | Second check or look-back |
| Tick | Malformed tick | Quarantined; bucket checked | Verification |
| Source | Quiet `1m` minutes | Phase 1: published `LIVE`, alerts as today. Phase 2: no effect | — |
| Source | Quiet minute and an unusable reply together | The fault blocks | Later valid reply over the whole range |
| Source | Tick seen in a minute that REST omits | Blocks | Stored closed bar for that minute |
| Source | REST empty just after close | `SETTLING` | Second check |
| Source | REST omits a bucket with no stored bar | `REPAIRING`, or `ABSENT` if the hub was up throughout | Later bar reopens it |
| Source | REST omits a verified bar | Stored bar kept; counted | — |
| Source | Old hole behind newer verified bars | Row added | Watermark scan |
| Source | Replies out of order | Older reply ignored | — |
| Source | Invalid REST bar | Stored bar kept; `REPAIRING` | Retry, Repair |
| Derived | No coverage row (`MYM`) | Rebuilt from `15m` | Automatic |
| Derived | Differs from `15m` | Rebuilt and corrected | Automatic |
| Storage | Write failure, unreadable journal | `DEGRADED`, writes stop | 8.3 |
| Storage | Leftover entry or fence (`6B`) | Bar rechecked, then retired | 5.4 |
| Storage | `COMPLETE` without a bar | Refused in this feature's write paths | Range stays unsettled and is retried |
| Storage | Bar replaced between compare and retire | Retirement refused | Restart at step 0 |
| Storage | Close lost while storage was blocked | Found by the calendar scan | 8.3 |
| Storage | Outage longer than 14 days | Fenced from the scan floor; settled in parts | 5.4 |
| Storage | Record of an empty bucket missing | Refused and rechecked | 4.3 |
| Storage | Log or WAL growth | No state change | 8.4 |
| Load | Persist queue overflow | `DEGRADED` until the window is verified | Window fetch |
| Load | Executor queue full | Deferred | Queue drains, or `STUCK` |
| Load | Four requests get a 401 together | One login; all continue | Section 6 |
| Load | Chart request waits over 45 s | Visible "busy" error | User or chart retries |
| Load | Alternating failure reasons | Not progress | `STUCK` |
| Restart | Crash at any step of 5.3 | Range untrusted or reconciled | 5.4 |
| Restart | Crash around a Telegram send | Message may repeat | — |
| Alert | Input changes after sending | One correction | 7.4 |
| Alert | Input changes while evaluating | Re-evaluated | 7.2 |
| Alert | Signal retracted, then returns on the same bar | Recorded, not sent | Next later touch alerts |
| Alert | Original retracted while being sent | Wait for the result, then correct | 7.4 |
| Alert | Original retracted, delivery unknown | Original retired, one correction | 7.4 |
| Alert | Correction moves to an occupied claim group | Both claims stay | 7.4 |
| Calendar | Wrong for a product | Bar kept, mismatch reported | Sourced correction |
| Calendar | Correction interrupted | App refuses to start; old data untouched | Resume or abort |
| Logic | Unknown exception in one repair | Only that range fails | Retry → `STUCK` |

---

## 13. Repair and Diagnostics

- `POST /api/feed/contracts/{contract_id}/repair` requires the existing session and CSRF check and returns `202`.
  - Refetches `5m`, `15m` and `1d` for unsettled ranges plus the last two sessions, rebuilds derived bars and resets backoff.
  - Merged per contract, at most once per 60 s, and refused during a 429 cooldown with the remaining time.
  - Returns `409` when disconnected, not signed in, storage is unhealthy, or the contract is expired or untracked.
- `GET /api/feed/contracts/{contract_id}/diagnostics` returns states, reconnect window, settled watermark, unsettled rows, oldest uncertainty, attempts, deferrals, held and suppressed alerts, calendar mismatches, recent redacted errors, app commit and feed settings. It never returns credentials, tokens or account data.
- **UI:** feed state and data state are shown separately. Every non-verified timeframe shows its range and reason. `Repair` shows a result per timeframe.

---

## 14. Risks

| Risk | Mitigation |
|---|---|
| Alerts depend on REST, the queue and the settlement table | Held and suppressed alerts are visible; delay and drop counts are measured |
| P1-A2 hides a real defect behind a quiet minute | Everything unknown blocks; obligations keep their cause; only the published state changes, so alerts and recovery act as today; V-1b |
| `LIVE` is read as "alerts on" | The label and the status show that alerts are held |
| Recovery passes on quiet contracts continue in Phase 1 | Accepted: this keeps alerts identical. Phase 2 removes them |
| A missing `15m` is reported up to 30 s later than today | Accepted: it matches the second check, and alerts stay held meanwhile |
| Chart requests wait longer around each quarter hour | At most one slot is guaranteed for about 23 s; the wait is limited to 45 s and measured (V-6, V-8) |
| The alert ledger adds state that REST cannot restore | Exported and merged on restore (section 10) |
| The app cannot start after an interrupted calendar run | Resume or abort takes one command; the message names it |
| INV-11 rejects a commit that is legitimate today | Limited to this feature's write paths and to closed canonical buckets; V-2 |
| Existing tests encode old behaviour | Each changed assertion cites a decision; see PLAN Appendix A |
| One 17,000-line file | Sequential packets, one writer at a time |
| Busy-hour latency is unmeasured | V-8 before the soak is accepted |
