# Feature / Fix Spec 12: Feed `DEGRADED` Resilience — 15m/REST Authority, Per-Timeframe Health, Verified Alerts

- **Status:** DRAFT — ready for spec review; Owner approval still required before implementation. No product code has been changed.
- **Date:** 2026-12-30
- **Base SHA of all line references:** `ebd6a1d` (`LFS` = `backend/app/services/live_feed_service.py`)
- **Incident:** `MYM.H27`, `DA6.H27` (`6A`) and later `BP6.H27` (`6B`) looping `DEGRADED <-> RECOVERING` on 2026-12-30
- **Owner's working timeframes:** `5m`, `15m`, `45m`, `135m`, `405m`, `1d`

---

## 1. Goal

Real faults (network loss, storage failure) must still be reported, so "never `DEGRADED`" is not the goal. The goal is:

> **Every non-healthy state has a named reason, an automatic exit or a visible `STUCK` escalation, and never loops silently. A defect in one bar never takes down a contract whose live ticks are healthy.**

### Non-goals
- No order, position or user-hub functionality. Only the existing read-only `/api/History/retrieveBars` and MarketHub are used.
- No change to BT7H signal rules or chart drawing. The CME calendar changes only as described in section 3.8.
- **No deletion of `startup_pending_fences` rows for expired contracts.** The Owner's decision of 2026-12-29 (spec 10, `DR-004`) stands: those rows are kept, and `R04` keeps refusing those contracts.
- No LLM agent is invoked at runtime. The Repair button runs deterministic code.

---

## 2. Owner Decisions (locked 2026-12-30)

| # | Decision |
|---|---|
| D1 | Separate feed health from bar repair. A contract stays `LIVE` while ticks are healthy; only the affected timeframe is `REPAIRING` and has its alerts held. |
| D2 | Fixed authority per timeframe: `5m`, `15m`, `1d` from REST; `45m`, `135m`, `405m` derived from `15m`. |
| D3 | A late trade no longer launches full contract recovery. The chart closes a bar at +2 s as today, then REST verifies it at about +10 s and +30 s and corrects the chart if it differs. |
| D4 | `1h` and `4h` are repaired in the background and never affect contract state or alerts. |
| D5 | Retry backs off from 15 s to 5 min. Five attempts without progress become `STUCK`, shown in the UI with one Telegram message per incident. |
| D6 | Two stages: fix the deadlock and backfill missing bars first, then the structural work. |
| D7 | `1m` becomes display-only. It never causes `DEGRADED`, blocks an alert, or sources a repair. Existing `1m` data is kept. |
| D8 | **Alerts wait for REST verification** (expected extra delay 10–30 s) in exchange for fewer wrong alerts. |
| D9 | The UI gets a per-contract `Repair` button and a `Copy diagnostics` button. |
| D10 | An alert verified between 30 s and 10 min after close is still sent, labelled with its delay. After 10 min it is only logged. |

---

## 3. Evidence

Database and Parquet analysis was read-only. Code pilots ran in scratch clones of `ebd6a1d` against a consistent copy of the live database, Parquet files and close-intent journal taken at 03:44Z. Live reads used the app's own `/api/bars`, which stores what it fetches.

### 3.1 Root cause of the current deadlock — reproduced
1. A late trade triggers scoped recovery, and the pending closes are recorded in `affected_intervals` (`LFS:2902-2917`).
2. `_recover_higher_timeframes_from_1m` excludes a higher-timeframe bucket from `clean_htf_spans` if it overlaps a `1m` `PROVIDER_GAP`. When `15m` is `COMPLETE` it then hits `continue` (`LFS:9315-9322`), so it writes neither a bar nor any coverage.
3. The repair-from-`15m` branch (Case A) only runs for buckets already marked `CORRUPTED`. A bucket with **no** coverage row is never repaired.
4. `_heal_fenced_15m_aligned_htfs_for_contract` exits early because there is no fence, journal entry or `CORRUPTED` row (`LFS:11971` ff.).
5. `_can_release_contract_to_live` requires coverage for every affected interval (`LFS:3576-3600`), so it returns `False` forever.
6. The watchdog relaunches recovery every 15 s with no backoff or progress check (`LFS:17180-17203`).

| Pilot (existing test fixture adapted to a bucket with no coverage) | Result |
|---|---|
| Current code, 5 recovery passes | `DEGRADED` / `RECOVERY_OWNED` after every pass, no `45m` bar |
| Pilot: missing bucket also takes the `15m` repair branch | `LIVE` on pass 1, correct `45m` OHLCV |

The effect of a fuller prototype on the whole backend suite is in section 3.9.

### 3.2 Bars are missing on disk, including on contracts reported as `LIVE`
Buckets since 2026-12-20 23:00Z that have source bars but no stored bar (`5m` checked against `1m`; the others against `15m`):

| Contract | 5m | 45m | 135m | 405m |
|---|---|---|---|---|
| `BP6` | 469 / 1653 | 80 / 186 | 18 / 66 | 4 / 24 |
| `DA6` | 267 / 1659 | 72 / 186 | 15 / 66 | 2 / 24 |
| `EU6` | 87 / 1659 | 38 / 186 | 19 / 66 | 7 / 24 |
| `MYM` | 41 / 1653 | 18 / 186 | 13 / 66 | 1 / 24 |
| `MES` | 0 | 0 | 0 | 0 |

- Missing `45m`/`135m`/`405m` buckets have no coverage row at all. Missing `5m` buckets are mostly marked `PROVIDER_GAP`: one quiet minute discards the whole `5m` bar.
- Some stored bars differ from their `15m` source. Example: `MYM` `45m` at 12-29 23:00Z has open 50790 stored, 50813 derived.
- Chart history already resamples `45m`/`135m`/`405m` from `15m`, so these holes can be invisible on screen.
- `MNQ` and `MGC` also have 0 missing in this window. **Older holes exist on every contract**, including `MES`, `MNQ` and `MGC` (for example `MGC` `45m`: 1,296 since 10-04, the last at 12-01).
- **Rebuild dry run:** since 12-20 23:00Z every missing `45m`, `135m` and `405m` bucket on all 7 contracts can be derived from stored `15m`. Buckets that cannot be rebuilt are older, mostly from the period before the contract became active, when `15m` itself has empty buckets.

### 3.3 `15m` is far more reliable than `1m`, but not immune
| Measure | 1m | 15m |
|---|---|---|
| Empty in-session buckets since 12-15, 7 contracts, using the app's calendar | 1,852 | **0** of about 5,770 |
| Distinct bars hit by a late trade since 11-29 | 2,079 | 25 (each together with the bar's final minute) |

Exception: `15m` bars at 18:15Z and 18:30Z on 12-24 are missing for `6A`, `6B` and `6E`. The app's calendar treats that time as closed (section 3.8).

### 3.4 REST must not be trusted immediately after a close
First-minute terminal results for `15m` in `coverage_fence_log`:

| Seconds after close | `COMPLETE` | `PROVIDER_GAP` |
|---|---|---|
| 0–4 | 2 | 1 (at +1 s) |
| 5–9 | 4 | 1 (at +5 s, resolved by +8 s) |
| 10–60 | 41 | **0** |

This supports the +10 s first check. The sample is small and shaped by when the app happened to ask, so Phase 0 re-measured it (section 6).

### 3.5 Other measurements
- **Late trades** (941 `1m` buckets since 12-14): median lag 6 s, p75 12 s, p90 36 s, p95 58 s. The current grace is 2 s. Lag comes from the first recorded issue time.
- **Repair churn** in one hour: `DA6` 27,513 and `MYM` 11,162 fence-log rows; `MES`, `MNQ`, `MGC` 3 each.
- **Alert delay today:** the middle of the 61 stored BT7H `135m` alerts is about 15 s after bar close, so D8 adds less than its nominal delay.
- **Quiet minutes:** 1,236 `5m`/`15m` buckets with at least one empty minute matched their `1m` aggregation exactly in OHLCV. Some of those `15m` bars may themselves derive from `1m`, so this is strong but not fully independent evidence.

### 3.6 Second root cause: a close-intent entry that never retires (`BP6`) — proven
1. The hub reconnected at about 03:30:57Z and all contracts ran recovery. No late trade was involved on `BP6`.
2. The `5m` close at 03:25Z was still in `close_intent_journal.json`. A quiet `1m` minute made that `5m` bucket a `PROVIDER_GAP`, so no pass rewrote it and the entry was never retired.
3. `_can_release_contract_to_live` returns `False` while **any** journal entry exists for the contract (`LFS:3538`).

| Replay on the 03:44Z snapshot | `6B` | `6A` |
|---|---|---|
| Current code | Never released, 4 passes | Released |
| Current code, that one journal entry removed | Released | not run |
| Current code, **after an app restart** | Never released | **Never released** |
| Prototype that retires only the journal entry, after restart | Never released | not run |
| Prototype that also removes the mirrored SQLite fence | `LIVE` on pass 1 | `LIVE` on pass 1 |

- **Restarting the app does not fix this, and can make it worse.** The startup barrier copies the journal entry into `startup_pending_fences`, which is a second release blocker.
- `MYM` replays as `LIVE` from the snapshot, because its blocker (`affected_intervals`, section 3.1) exists only in memory.
- Even when released, a contract is reported `DEGRADED` while any `1m` minute from the last 15 minutes is empty. D7 removes this.

### 3.7 Other findings
| ID | Defect | Evidence | Fixed in |
|---|---|---|---|
| F-1 | **A transient storage error blocks every contract until restart.** `_non_overflow_storage_unhealthy` is set in 5 places and never cleared (`LFS:751`, `:1436`, `:15937`). | Replay with the flag set by hand: healthy SQLite probe, still blocked after 4 passes, and left in `RECOVERING`, which the watchdog does not retry | P1-C |
| F-2 | An unreadable-journal flag is not re-checked, even when the file is readable again | Replay with the flag set by hand: blocked for 4 passes | P1-C |
| F-3 | `coverage_fence_log` is pruned only at startup (`sqlite_store.py:866`) | 106,215 rows written on 12-30 before 03:48Z, against a cap of 5,000; WAL file 100 MB | P1-C |
| F-4 | `ExecutorOverloadError` during recovery is treated as a contract failure (`LFS` generic `except` in `_run_contract_recovery_impl`) | Live on `DA6`: `Executor queue full for P1 (limit=8)` | P1-C |
| F-5 | Wrong early-close times for FX and metals | Section 3.8 | P1-D |
| F-6 | **Not a defect.** 1,038 `omitted_tail` fences exist for the rolled-over `MES`, `MNQ` and `MYM` `Z26` contracts | Kept by Owner decision (spec 10, `DR-004`). They do not block active contracts, because the release check reads only the contract's own fences. The approved growth cap is already in the baseline (`fefef95`) and takes effect when `Z26` counts as expired, at 2027-01-01 00:00Z. Growth at restarts before then is expected | No change |
| F-7 | **Recovery can mark a bucket `COMPLETE` without storing its bar.** The `MYM` `5m` bar for 03:45Z was absent from `/api/bars` at +10, +20 and +30 s and present at +60 s. | The log shows recovery wrote `COMPLETE` at +7 s, so the chart never asked REST. Seen once in 42 closes; why the bar was missing is **not** established, and a replay with late `1m` did not reproduce it | P1-A (coverage and bar must commit together), P2-C test |

### 3.8 The CME calendar is wrong for FX and metals early closes
`_cme_holidays_for_year` gives FX the equity-index times.

| Session | App closes | Last stored trade minute | Effect |
|---|---|---|---|
| 12-24, `6A`, `6B`, `6E` | 13:15 ET | 13:44 ET | 30 minutes lost. Coverage says `COMPLETE`, so nothing repairs it |
| 11-27, `MGC` | 13:45 ET | 14:44 ET | 60 minutes outside the calendar |

[Third-party calendars](https://sundaygap.com/futures-holiday-hours/christmas-2026) also give 12:45 CT for FX on 12-24, and [PipBack](https://pipback.com/tools/cme-holiday-schedule) gives 1:45 CT for metals on the day after Thanksgiving. **CME's own pages could not be reached.** FX hours for the other US holidays, the next being 2027-01-18, are not verified. `standard_early` for FX must be confirmed from CME before it is changed.

### 3.9 Prototype against the full backend suite
| Run | Passed | Failed |
|---|---|---|
| Unmodified code | 914 | 1 (requires the folder name `topstep-chart-app`; passes in a correctly named clone) |
| Prototype: native `5m`/`15m` settlement, derivation from `15m`, `1m` never blocks | 896 | 19 (the same folder-name case plus 18) |

The 18 failures are requirements for the implementer, not noise:
- **15 encode the old `1m` policy** that D7 replaces: 13 in `test_thin_liquidity_1m_interior_gap.py`, plus `test_r8_commit_barrier_orderings_controls_rollback_and_compat` and `test_contention_budget_and_offline_baseline_rollback`. Their storage, rollback and contention assertions must be kept.
- **3 need a decision per assertion:** `test_corrupted_htf_healed_from_complete_15m_despite_ancient_1m_pgap` (source replaced during a write), `test_active_writer_drain_timeout_global_takeover_and_age_gap_rule`, and `test_g4_round3_journal_first_htf_pgap_delete_inventory_and_scanner_rest` (journal retired before fence).

The prototype is throwaway code. It also showed one flaw to avoid: it reported `LIVE` with a missing `5m` bar and no pending record. INV-1 forbids this.

---

## 4. Target Design

### 4.1 Authority

| Timeframe | Closed-bar authority | Gates alerts | Can affect contract state |
|---|---|---|---|
| `5m`, `15m`, `1d` | REST native | yes | no (own timeframe only) |
| `45m`, `135m`, `405m` | Derived from verified `15m` | yes | no |
| `1h`, `4h` | Derived from verified `15m` | no | no |
| `1m` | Live ticks; REST on chart request | no | no |

- Live ticks still build every forming bar directly, so chart responsiveness does not change.
- Derivation reuses the existing session-aware `resample_complete_buckets`. A derived bar is written only when every in-session `15m` bucket inside it is settled.
- `1d` is never derived from `15m`: three contracts already showed a different `1d` close on the 12-24 early-close session.

### 4.2 Two independent state models

**Contract feed state** (existing names, narrower meaning):

| State | Only when |
|---|---|
| `DISCONNECTED` | Hub is down or the subscription is pending |
| `RECOVERING` | Reconnected; the missed window is being fetched |
| `DEGRADED` | Contract-wide trust is lost: storage unhealthy, journal unreadable, unresolved queue overflow, or the reconnect window cannot be fetched |
| `LIVE` | Everything else, **including while individual bars are being repaired** |

**Per-contract, per-timeframe data state** (new):

```text
SETTLING --verified--> VERIFIED
SETTLING --REST differs--> corrected --> VERIFIED
SETTLING --REST missing/invalid at +30s--> REPAIRING
REPAIRING --verified--> VERIFIED
REPAIRING --5 attempts without progress--> STUCK
STUCK --slow retry or Repair button succeeds--> VERIFIED
```

- Unsettled work is an explicit record: `(contract, timeframe, start, end, reason, attempts, next_attempt_at)`.
- **Release rule:** `_can_release_contract_to_live` no longer inspects per-bar coverage. It checks only contract-wide conditions: storage health, journal readability, writers and overflow. A close-intent entry for one bucket is a pending record for that timeframe, not a contract-wide condition.
- **Mid-bar reconnect:** seed the forming bar from the REST partial bar, then apply later ticks. The result stays provisional: REST partials trail the tick stream slightly, so volume can be off by a few contracts. Only the +10 s REST bar is final.
- A repair never sets `write_owner_mode = "RECOVERY_OWNED"` for the contract, because that stops normal live tick ingestion (`LFS` `_ingest_live_tick_sync`).

### 4.3 Structural invariants

| ID | Invariant |
|---|---|
| INV-1 | Every bucket examined by a repair pass ends as `VERIFIED`, `NO_TRADE`, or an explicit pending record. There is no silent `continue`. |
| INV-2 | A `15m` problem blocks only the derived buckets that overlap it. |
| INV-3 | No REST response received before close +10 s may record a gap. This also applies to chart history requests. |
| INV-4 | No repair deletes a stored bar before its replacement is committed. |
| INV-5 | No `1m` condition can change contract state, alert eligibility or a derived bar. |
| INV-6 | Every retry is bounded by backoff, and a no-progress streak always becomes `STUCK`. |
| INV-7 | A settled bucket retires **both** its journal entry and its mirrored SQLite fence, journal first. Neither may outlive the bucket's settlement. This covers only buckets settled by a repair, never fences of expired contracts. |
| INV-8 | Every contract-wide unhealthy flag has a code path that re-probes and clears it without a restart. |
| INV-9 | A derived bar commits only if its `15m` source is unchanged since it was read (`require_source_snapshot`). |
| INV-10 | The calendar never discards a REST bar that contains trades. The bar is kept and a calendar mismatch is reported. |
| INV-11 | Coverage becomes `COMPLETE` only in the same commit as its stored bar, or as an explicit `NO_TRADE`. |

### 4.4 Settlement verifier
1. The aggregator closes the bar at +2 s and publishes it to the chart as provisional.
2. At **+10 s**, fetch from REST all buckets now due, in one request per contract and timeframe: every `15m` first, then `5m`.
3. If REST matches, mark `VERIFIED`. If it differs, commit the REST bar, rebuild overlapping derived bars, and publish the corrected bar.
4. At **+30 s**, check again to catch late trades. Any later difference found by chart history or Repair is corrected the same way.
5. If the bar is still missing at +30 s, create a `REPAIRING` record.

**No-trade buckets:** an empty bucket becomes `NO_TRADE` only when two successful REST responses at least 20 s apart omit it, REST returns a later bar, and no live trade was seen in it. `NO_TRADE` satisfies derivation and never deletes a stored bar.

**Late trades:** they are recorded for telemetry only. They do not bump the generation, launch recovery or change state.

**Request budget:** about 32 requests per contract-hour (12 `5m` and 4 `15m` closes, checked twice), or 224 per hour for 7 contracts, with a burst of 14 at each quarter hour. Phase 0 saw no 429 at this burst size. Requests share the existing 429 cooldown, which pauses repairs without changing a `LIVE` contract.

### 4.5 Alerts
- A BT7H `135m` alert is evaluated only after its final `15m` bar passes the +10 s check and the `135m` bar has been rebuilt from verified `15m`. Normal extra delay is about 10 s, or about 30 s if the first check fails.
- Eligibility checks the inputs actually used (`15m`, `135m`, `405m`, plus `45m` where the message uses it). The current `1m` and `5m` veto is removed (`alert_service.py:873-881`, `:928-936`, `:956-964`, and the matching flags in `bt7h_dataset_service.py:1807-1829`).
- **Late verification (D10):** if verification succeeds between 30 s and 10 min after close, send the alert labelled with its delay. After 10 min, do not send it; record it as suppressed with the reason.
- If a later check changes any bar field used by the signal, including volume, after its alert was sent, re-evaluate. Send one correction only if the signal disappears or changes direction.
- Existing outbox deduplication is preserved: a verified bar emits at most one alert.

### 4.6 Retry and escalation
- Delays: 15 s, 30 s, 60 s, 120 s, then 300 s.
- **Progress** means the set of `(timeframe, span, reason)` shrank or changed. Five attempts without progress become `STUCK`.
- `STUCK` keeps retrying every 5 min, shows timeframe, time range and reason, and sends one Telegram message per incident. The incident closes when the range is verified.
- 429 cooldowns, disconnects and executor overload do not count as attempts.

### 4.7 Repair and diagnostics
- `POST /api/feed/contracts/{contract_id}/repair` requires the existing session and CSRF check and returns `202`.
  - It re-fetches `5m`, `15m` and `1d` for the pending ranges plus the last two sessions, rebuilds derived bars and resets backoff.
  - It is coalesced per contract, limited to once per 60 s, and rejected during a 429 cooldown with the remaining time.
  - It returns `409` for causes it cannot fix: disconnected, not authenticated, or storage unhealthy.
- `GET /api/feed/contracts/{contract_id}/diagnostics` returns states, pending records, attempts, recent redacted errors, app commit and settings that affect the feed. It never returns credentials, tokens or account data.
- **UI:** the contract status shows feed state and any non-verified timeframe with its reason. `Repair` shows progress and a per-timeframe result; `Copy diagnostics` copies the JSON.

---

## 5. Failure Coverage

| Class | Cause | Required outcome | Exit |
|---|---|---|---|
| Transport | Socket drop, missed window | `DISCONNECTED` → `RECOVERING` → `LIVE` | Reconnect and REST window fetch |
| Transport | HTTP 429 | Stay `LIVE`, repairs paused; `DEGRADED` only if a reconnect window is outstanding | Cooldown expiry |
| Auth | Session or key rejected | `DISCONNECTED` with reason | Owner signs in again |
| Tick | Late trade | No state change | +10 s / +30 s verification |
| Tick | Malformed price or timestamp | Quarantine the tick; force verification of current `5m`/`15m` | Verification |
| Source | Quiet `1m` minutes | No effect | Not needed |
| Source | REST empty just after close | `SETTLING` | Check at +30 s |
| Source | REST missing `5m`/`15m` persistently | That timeframe `REPAIRING` → `STUCK` | Retry, Repair |
| Source | Invalid REST bar | Keep stored bar, quarantine response, `REPAIRING` | Retry, Repair |
| Derived | Missing bucket with no coverage row (`MYM`, section 3.1) | Rebuild from `15m` | Automatic |
| Derived | Stored bar differs from `15m` | Rebuild and publish correction | Automatic |
| Storage | Write failure, unreadable journal | `DEGRADED`, writes stop, reason shown | Re-probe with backoff clears the flag, then journal replay (F-1, F-2) |
| Storage | Close-intent entry or fence outlives its bucket (`BP6`, section 3.6) | That timeframe `REPAIRING`; contract stays `LIVE` | Settlement retires both |
| Storage | Log or WAL growth | No state change | Periodic pruning and checkpoint |
| Load | Persist queue overflow | `DEGRADED` until the window is verified | REST window fetch |
| Load | Executor queue full (`ExecutorOverloadError`, seen live on `DA6`) | Repair is deferred with backoff; contract state unchanged; not counted as a failed attempt | Queue drains |
| Load | Recovery loop | Impossible beyond the backoff limit | `STUCK` |
| Restart | Crash mid-write | Existing startup barrier; affected ranges become pending records | Verification |
| Calendar | Early close, holiday, DST, rollover | Expected buckets come from the CME calendar | Not needed |
| Calendar | Calendar wrong for a product (section 3.8) | Keep the REST bar, report the mismatch | Calendar correction |
| Logic | Unknown exception in one repair | That record fails; other timeframes and contracts continue | Retry → `STUCK` → diagnostics |

---

## 6. Implementation Plan

All packets touch `LFS`, so they run **sequentially**, one writer at a time, through the normal `G0`–`G5` gates. Each bugfix packet needs observed RED on its base SHA.

### Phase 0 — Measurement results (2026-12-30, 03:45–04:16Z)

Six consecutive `5m` closes and two quarter-hour closes, all 7 contracts, through the running app. The fence log confirms that the +10 s reads triggered REST fetches for exactly those buckets, except the one `MYM` bucket in F-7.

| Check | Result | Verdict |
|---|---|---|
| Bar available when first requested at +10 s | `5m` 41 of 42 (the other is F-7, where REST was not asked); `15m` 14 of 14 | **Pass**, small sample |
| `5m` bars read at about +10 s against `15m` fetched after the third one closed | 14 of 14 `15m` bars equal the sum of their three `5m` bars, two of which had been read 5 and 10 minutes earlier | **Pass**: no later change seen |
| Native REST `5m` for missing buckets | 46 of 48 sampled over 12-20 to 12-29 match `1m` aggregation exactly; the other 2 are in the 12-24 calendar gap (F-5) | **Pass** |
| REST partial plus later ticks against the final bar | 180 samples on 4 `LIVE` contracts: OHLC correct in 180; volume exact in 89, off by at most 58 contracts | **Pass for price**; volume needs the REST close |
| Request burst of 14 at +10 s | No 429 in either burst, but **12.6 s and 13.9 s** to finish; bursts of 7 took 1.0–1.7 s | **Pass with a design change** |
| Live-tick close against REST | 32 bars: 21 identical, 10 differ in volume only (all 8 `MGC` bars, 2 `EU6`), 1 differs in open by one tick (`MNQ`) | Confirms D3 and D8 |

**Consequences for the design**
- `15m` is fetched before `5m`, because only `15m` gates `45m`/`135m`/`405m` and their alerts.
- The verifier calls the REST client directly instead of the chart backfill path. In the bursts, server time per request rose from about 0.4–1.1 s to 1.3–5.7 s while three contracts were looping. The app allows 4 upstream requests at a time (`upstream_max_concurrency`).
- `MGC` needs a volume correction on almost every bar, so a volume-only difference is a routine correction, not a fault or a warning.

**Not measured:** readiness before +10 s, a real socket drop in the middle of a `15m` bar, busy market hours (US open), and burst time without looping contracts. These are checked in the live acceptance run. They change timings, not the design.

### Phase 1 — Stop the incident and restore data

**P1-A: deadlock fix.** `LFS` and tests.
- An intraday bucket (`45m`, `1h`, `135m`, `4h`, `405m`) with no coverage row and complete `15m` source is rebuilt from `15m`, using the existing snapshot and generation guards. `1d` is excluded and keeps its REST repair path, although `_HTF_15M_ALIGNED_TFS` currently includes it.
- A `5m` bucket overlapping a `1m` gap is fetched as native `5m` from REST instead of being deleted.
- When a bucket is settled, retire its journal entry and then its mirrored fence (section 3.6).
- Never write `COMPLETE` for a bucket whose bar was not stored in the same commit (F-7).
- Regression cases: late trade with a `1m` gap; reconnect on a quiet contract; restart with a leftover entry; source replaced during a derived write.
- *Accept:* all of these cases except the source-replacement guard, which already holds for the existing path, are RED on base and GREEN on candidate; the existing recovery suite passes; `MYM`, `DA6` and `BP6` reach `LIVE` after restart.

**P1-B: backfill.** One idempotent maintenance command with `--dry-run` as the default.
- Back up `metadata.db` and affected Parquet files first, and verify the backup opens. The app must be stopped.
- Fetch missing `5m` from REST; rebuild missing or mismatching `45m`/`135m`/`405m`/`1h`/`4h` from `15m`.
- *Accept:* 0 missing and 0 mismatching for every bucket whose source is complete, on all 7 contracts. Buckets that cannot be rebuilt are listed with a reason. A second run changes nothing.
- Expired `Z26` contracts, their fences and their stored data are out of scope.
- *Owner gate:* review the dry-run report before the write run.

**P1-C: contract-wide latches and load.** F-1 to F-4: re-probe and clear storage and journal flags, prune `coverage_fence_log` (not `startup_pending_fences`) and checkpoint the WAL while running, and defer repair on executor overload.
- *Accept:* one injected write failure followed by healthy storage returns all contracts to `LIVE` without a restart; the fence log stays under its cap during a 1-hour simulated loop.

**P1-D: calendar.** Per-product early closes for FX and metals, with a source cited for each time.
- *Accept:* the 12-24 and 11-27 sessions above are expected in full, and equity-index sessions are unchanged. Existing false `COMPLETE` rows for those times are reopened by P1-B.

**Order:** P1-A, P1-C, P1-D, then P1-B, so the backfill uses the corrected calendar.

### Phase 2 — Structural work

| Packet | Scope | Acceptance |
|---|---|---|
| **P2-A Authority** | REST recovery for `5m`/`15m`/`1d`, derivation from `15m`, `1m` display-only | INV-2, INV-4, INV-5; injected `1m` corruption changes nothing outside the `1m` chart |
| **P2-B State split** | Pending records, per-timeframe state, narrowed release rule | INV-1; a broken `45m` leaves the contract `LIVE` with ticks flowing |
| **P2-C Verifier** | +10 s / +30 s checks, chart correction, late-trade handling, `NO_TRADE` | INV-3; replaying the 12-28 late-trade pattern launches 0 contract recoveries |
| **P2-D Alerts** | Verified-only evaluation, delay label, correction message | No alert from an unverified bar; at most one alert per bar |
| **P2-E Escalation** | Backoff, progress fingerprint, `STUCK`, Telegram | INV-6; exactly one Telegram message per incident |
| **P2-F UI and API** | Repair, diagnostics, status display | CSRF, rate limit, redaction and `409` tests; browser check of both buttons |
| **P2-G Cleanup** | Remove superseded `1m` recovery code and the rollback switch | Starts only after the soak passes |

P2-A to P2-D ship behind one switch, `FEED_AUTHORITY_MODE` (`legacy_1m` or `rest_15m`), so a rollback needs only a configuration change and restart. No packet changes the stored bar format.

### Test strategy
- **Fault injection:** one test for each row in section 5.
- **Liveness property test:** random sequences of late trades, gaps, 429s, disconnects, restarts and write failures. After faults stop, each contract must reach `LIVE` within a bounded number of passes, or show `STUCK` with a reason when the source stays broken.
- **Calendar cases:** early close, DST, Sunday open, contract rollover and the daily break.
- **Regression:** full backend suite, `arch_check.py`, `build_verifier.py` and the two-pass independent review on the exact commit.

### Live acceptance (5 trading sessions, all 7 contracts)
- No contract is `DEGRADED` without a cause from the `DEGRADED` row in section 4.2.
- 0 missing or mismatching bars in the six working timeframes.
- p95 alert delay is at most 35 s after bar close, with 0 alerts from unverified bars. At the two measured bursts the last `15m` bar committed at +23 s.
- Fence-log growth is at most 150 rows per contract-hour (today's loop: 11,000–27,000).
- No unplanned 429 caused by verification.

---

## 7. Risks

| Risk | Mitigation |
|---|---|
| REST becomes a stronger dependency | Live ticks keep the chart moving; bars stay provisional and alerts hold, instead of the contract failing |
| More REST requests | One request covers all due buckets; shared 429 cooldown; `15m` first |
| Removing `1m` checks hides a real defect | `15m` is verified twice against REST, independently of `1m` |
| Existing tests encode the old behaviour | Each changed assertion must cite the decision (D1–D10) that changed it; none may be deleted to pass a gate |
| Large change in one 17,000-line file | Sequential packets, a rollback switch, and P1 delivering value on its own |

---

## 8. Open Points for Owner Review

D1–D10 are locked. These additions came from the final investigation and need the Owner's approval with the rest of this document:

1. Packets **P1-C** and **P1-D** are added to Phase 1.
2. The CME calendar is now in scope, for FX and metals early closes only.
3. FX hours for US holidays other than Christmas Eve need confirmation from CME before 2027-01-18.

## 9. Governance on Implementation
- Update `docs/features/README.md` and `docs/statecharts.md` with the packets that change states, routes or UI.
- After landing, rebuild the frontend and restart the backend on `127.0.0.1:8001`.
