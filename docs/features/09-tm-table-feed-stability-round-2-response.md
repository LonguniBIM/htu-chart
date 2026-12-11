# Final Design Review Round 2 Response & Amended Traces (`TP-20261210-04`)

> **Responding To:** `TP-20261210-04-tm-table-live-feed-stability-final-review-round-2.md` (Round 2 of 3, `REVISION_REQUIRED`)
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (verified identical in `backend/` and `frontend/` at current `main` HEAD `1a74f212995a6e52c3aa7438cfc16cdb9b5f9378`; harness commits `b9b8c67`, `1a74f21` touch only `harness/` and `.agents/`).
> **Prior Candidate (Preserved):** `09-tm-table-feed-stability-plan.candidate-v3.md` (`bf87504d61a020e2012ca6d2cff1d6083aa6f816bf7667684dfcd0b48d2e2301`)
> **New Candidate (Round 3 of 3):** [09-tm-table-feed-stability-plan.candidate-v4.md](./09-tm-table-feed-stability-plan.candidate-v4.md)
> **Authority Scope:** Read-only design revision only. Zero production code modified.

---

## 1. Focused Dispositions for `R2-A` through `R2-E`

| ID | Linked DRs | Disposition | Resolution in Candidate v4 |
| :--- | :--- | :---: | :--- |
| **R2-A** | `DR-001`, `DR-003`, `DR-006` | **ACCEPT** | Moved minimal `_StoragePublicationCoordinator` seam into **Packet 1A** so 1A has zero dependency on 1B (v4 §1.2). Replaced lexicographic triple with linearizable `snapshot_order_id` assigned **inside** the post-verification lock only when `post_storage == pre_storage` AND `post_forming_rev == pre_forming_rev` (closing the `(epoch 12, forming 5)` mixed-snapshot witness). Carried `requestDispatchSeq` + scope/demand fence into all terminal errors (`503`/`409`). Separated replay table eligibility (`F08` replay tables always apply even when live feed is unhealthy). Added explicit finite queue bounds for both lanes (`4/8` Interactive, `2/4` Forming) + executor headroom guard (`<= 2` forming threads in `default_executor`). |
| **R2-B** | `DR-002` | **ACCEPT** | Defined strict fail-closed multi-store commit ordering: **SQLite `CORRUPTED` first** for quarantine/corruption pairs, and **Parquet first → SQLite `COMPLETE` second** for repair/heal pairs (crash/rollback between steps leaves disk strictly fail-closed across restarts; v4 §2.2). Replaced global epoch equality on misses with **scoped `capture_scoped_stamp(relevant_keys_with_cutoffs)`** so unrelated contracts and out-of-cutoff `1m` appends cause `0` spurious retries. Unified warm-hit and miss validation under the same linearizable pre/post check. Restricted external maintenance to offline-only. |
| **R2-C** | `DR-004` | **ACCEPT** | Removed early force-close on third bucket; added bounded `_pending_future_bars` (max depth `6` buckets covering `+300s` `DEFAULT_MAX_FUTURE_SKEW_SEC` at `1m`) so `wall=61, ts=120` never forces unexpired `B0(dl=62)` (v4 §2.4.1). Used `session_calendar.bucket_bounds` right-exclusive end. Added per-stream `_pending_close_ack` + `_held_successor_open` in `LiveFeedService` so `B_next(open)` is released **only** after durable persistence + ordered `B_prev(closed)` publication (including coincident HTF batching and persist-failure quarantine). |
| **R2-D** | `DR-005` | **ACCEPT** | Added server startup `boot_id` + monotonic `status_seq` shared by both `GET /api/status` and WS `feed_status` (accepting `914 → 1` across restart and discarding stale-boot delayed REST snapshots; v4 §2.4.2). Classified all work during takeover: new ingress routes to recovery queue; queued closes record `(tf, bar.time)` into `unhealed_gap_starts` before clearing; in-flight persist/quarantine tasks also record `(tf, bar.time)` into `unhealed_gap_starts` before bounded `5.0s` cancel-and-drain (never inferring "no write" from shielded Parquet cancellation) so REST reconcile confirms/overwrites committed-without-watermark bars. |
| **R2-E** | `DR-003`, `DR-006` | **ACCEPT** | Unified single authoritative Gate Matrix (v4 §3) reflecting the 1A/1B seam, explicit mixed-intrabar (`<= 24 full GET/min`) and Lane 1 (`p95 < 150 ms` under barrier-held forming worker) pass limits, single `VAL-WIN-PARQUET` rule (removing ambiguous prose), explicit `Owner` and `Advancement Receipt` (including `AGENTS.md` post-landing rebuild/restart), and explicit product (`f4a09d8`) vs harness (`1a74f21`) commit refs. |

---

## 2. Required Amended Traces (Closing All Round 2 Witnesses)

### Amended Trace A (`R2-A`) — Mixed Snapshot Rejection, Late `503`, Replay on Degraded Live Feed & Mixed-Traffic Backlog

| Scenario | Sequence | Expected Outcome |
| :--- | :--- | :--- |
| **A1. Mixed-snapshot interleave** (`(epoch 12, forming 5)` vs `(epoch 11, forming 6)`) | `Req X` captures `pre=(storage=11, forming=5)`. Storage advances to `12` and forming advances to `6`. `Req Y` captures `pre=(12, 6)`, reads, post-verifies `(12, 6)==(12, 6)` → gets `snapshot_order_id=2` and applies. `Req X` reaches post-verify: `post=(12, 6) != pre=(11, 5)` → **fails post-verify**, never assigned an order ID, retries against `(12, 6)` (gets `order_id=3`). | `(12, 5)` mixed snapshot **cannot** be produced or win; monotonicity holds in both arrival orders. |
| **A2. Late `503` after newer table applied** | `Req 1` (forming, `dispatchSeq=10`) hits Lane 2 overflow (`503`, delayed in transit). `Req 2` (forming, `dispatchSeq=11`) succeeds and applies (`lastAppliedTableDispatchSeq=11`). Late `503` from `Req 1` arrives. | Arbiter checks `10 < 11` → **discards late `503`**; newer table stays clean (not marked `capacity_stale`, no hydration scheduled). |
| **A3. Replay on unhealthy live feed** | Live feed transitions to `DEGRADED`/`DISCONNECTED`. User steps Bar Replay cursor (`playbackMode="replay"`, `replayCursorTime=T`). Full GET returns replay-causal series + Trend Magic MTF table (`replay_cutoff_utc=T`). | Replay eligibility ignores live transport state → series **and** replay table both apply cleanly (strictly `<= T`, `F08`). Background forming ticks stay suppressed. |
| **A4. Mixed traffic + barrier-held forming worker + disconnect** | 1 forming worker held at barrier; 4 forming requests fill Lane 2 queue; 5th forming gets fast `503`; client of queued forming #2 disconnects (`http.disconnect`) → waiter removed, item canceled before dispatch. Simultaneously, Interactive/Close Lane 1 request arrives. | Lane 1 executes immediately on reserved `default_executor` headroom (`p95 < 150 ms`); `0` leaked tasks after shutdown drain. |

---

### Amended Trace B (`R2-B`) — Two-Store Failure/Restart, Warm-Hit Interleave & Unrelated-Write Immunity

| Scenario | Sequence | Reader Observation & Return |
| :--- | :--- | :--- |
| **B1. Two-store quarantine failure & restart** (SQLite FIRST) | Step 1: SQLite commits `CORRUPTED` for `MES 1m` (`begin_write` → `COMMIT` → `end_write`, version `v7→v8`). Step 2: Process crashes (or secondary Parquet op fails). Backend restarts. | Both before crash and after restart, SQLite durably holds `CORRUPTED` → readers **fail closed** (`DataQualityError`) until repair completes. |
| **B2. Two-store repair failure & restart** (Parquet FIRST, SQLite SECOND) | Step 1: Repaired `MES 1m` Parquet commits (`begin_write` → `os.replace` → `end_write`, version `v3→v4`). Step 2: SQLite `COMPLETE` / `clear_provider_gap_intervals` rolls back or process crashes. Backend restarts. | SQLite still durably holds `CORRUPTED`/gap → readers remain **fail-closed** until recovery retries Step 2 and commits SQLite `COMPLETE` (only then does healed data become visible). |
| **B3. Warm-hit interleave** | Cache holds valid entry for `MES` (`scoped_stamp = S1`). Writer calls `begin_write(MES 405m)` (`in_flight_writes=1`). Reader calls `capture_scoped_stamp(MES)` → receives `None` → retries (up to 3). If writer finishes (`S2`), reader misses cache and reloads `S2`; if writer stays in-flight past 3 retries, reader **fails closed** (`ServiceUnavailable`). | Never returns a stale warm hit during or after an overlapping relevant write. |
| **B4. Unrelated writes during `MES` BT7H miss** | `MES` BT7H miss captures `pre_scoped = {MES 1m/5m/15m/405m before q_end}`. Concurrently, `MNQ 1m` commits AND `MES 1m` appends a live bar `bar_time >= q_end` (bumping global `storage_pub_epoch`, NOT `MES` `< q_end` versions). `MES` post-verifies `post_scoped == pre_scoped`. | **PASSES on Attempt 1** (`0` spurious retries, cached & returned). |

---

### Amended Trace C (`R2-C`) — Positive-Skew Third Bucket Before Deadline, Held/Failed Persist & Coincident Timeframes

*Setup: `late_tick_grace_sec = 2`, `DEFAULT_MAX_FUTURE_SKEW_SEC = 300`, raw unshifted `now_utc`, coincident `1m` + `15m` boundary at `t=60` (`bucket_bounds` right-exclusive end = `60`, deadline = `62`).*

| Wall `now_utc` | Input / Async Event | `_grace_open_bars` | `_open_bars` / `_pending_future_bars` | `_pending_close_ack` | Outward WS to `ChartPane` |
| :---: | :--- | :--- | :--- | :--- | :--- |
| `60` | Tick `ts=60` (`1m` & `15m` rollover) | `B0(1m, dl=62)`, `B0(15m, dl=62)` | `_open: B60(1m/15m)` | empty | *(held — no `B60` emitted)* |
| `61` | **Positive-skew tick `ts=120`** (`+59s <= 300s`) | `B0(1m/15m, dl=62)` *(NOT forced!)* | `_open: B60`, `_future: {120: B120}` | empty | *(held)* |
| `61` | **Late tick `ts=59.9`** (`bucket=0 < dl=62`) | `B0(1m/15m)` updated internally | `_open: B60`, `_future: {120: B120}` | empty | *(none — internal merge, `0` false `stale_local_bucket`)* |
| `62` | Watchdog `flush_closed_bars(now_utc=62)` (raw clock) | Cleared (`_last_closed=0` for `1m` & `15m`) | `_open: B60`, `_future: {120: B120}` | `{1m: {0}, 15m: {0}}` | *(held while persist in-flight!)* |
| `62.2` | New tick `ts=62.2` arrives while `B0` persist is held | empty | `B60` updated, coalesced in `_held_successor_open` | `{1m: {0}, 15m: {0}}` | *(still held — `B60` NOT emitted early!)* |
| `62.4` | **Case 1 (Persist OK):** `B0(1m)` then `B0(15m)` durably persisted | empty | `B60` open | cleared | **1. `B0(1m, closed)`**<br>**2. `B0(15m, closed)`** → Scanner/MTF<br>**3. `B60(1m/15m, open)`** (`ChartPane` receives all closes, `0` drops) |
| `62.4` | **Case 2 (Persist FAIL):** `B0(1m)` disk write raises | empty | `_held_successor_open` dropped | cleared | Recorded in `unhealed_gap_starts["1m"]=0` → targeted contract recovery → `resync_required` after REST heal |

---

### Amended Trace D (`R2-D`) — Server Restart (`914 → 1` + Delayed Old REST) & Takeover With Partial Commit / Queued Close / In-Flight Quarantine

#### D1. Server Restart Across `status_seq` `914 → 1` With Delayed Old REST Snapshot
| Step | Channel / Event | Payload `(boot_id, status_seq, hub_connected, global_recovery)` | Client `(activeBootId, lastStatusSeq)` | Outcome |
| :---: | :--- | :--- | :--- | :--- |
| 1 | Steady WS before restart | `(boot-A, 914, true, false)` | `(boot-A, 914)` | `MES=LIVE`, `MNQ=LIVE` |
| 2 | Client issues `GET /api/status` (delayed in flight); backend restarts as `boot-B` | WS disconnects → browser immediately sets `"DISCONNECTED"` | `(boot-A, 914)` | Global fence `"DISCONNECTED"` active |
| 3 | WS reconnects to `boot-B`, delivers initial snapshot | `(boot-B, 1, true, false)` | **`(boot-B, 1)`** | **ADOPTED** (new `boot_id` resets `lastStatusSeq=1`; `914 → 1` accepted) |
| 4 | Delayed REST `/api/status` from `boot-A` arrives | `(boot-A, 914, true, false)` | `(boot-B, 1)` | **DISCARDED** (`boot-A != boot-B`) |
| 5 | Partial/malformed status without `hub_connected` arrives | `{status_seq: 2}` | `(boot-B, 1)` | **REJECTED / DOES NOT WEAKEN FENCE** |

#### D2. Targeted Takeover (`MES`) With Committed-Without-Watermark Bar, Dropped Queued Close & In-Flight Quarantine
| Step | State / Worker | Action & Ownership | `MNQ` (Healthy) |
| :---: | :--- | :--- | :--- |
| 1 | `MES` has: (a) active persist `P1(bar=100)` mid-Parquet-write (`os.replace` finishes, watermark not written), (b) queued close `Q2(bar=160)` in `MES.persist_queue`, (c) in-flight quarantine `Quar1(bar=40)`. | `MES` receives late trade past grace (`bar=100`, `stale_local_bucket`). | `MNQ` continues live ingest, persistence, Scanner alerts, and `ChartPane` MTF refresh (`LIVE`). |
| 2 | Takeover fence begins for `MES` (`cG: 1 → 2`; global `G=1` unchanged). | 1. New `MES` ticks route to `MES.recovery_queue`.<br>2. `Q2(bar=160)` and active `P1(bar=100)` recorded in `MES.unhealed_gap_starts["1m"] = min(40, 100, 160) = 40` before clearing queue.<br>3. Cancel-signal + **`await` bounded `5.0s` drain** of `P1` and `Quar1`. | Uninterrupted `LIVE`. |
| 3 | `P1` exits shielded Parquet write, sees `cG=1 != 2`, aborts before watermark/broadcast. `Quar1` exits cleanly. | Drain completes. `MES` REST reconcile fetches `[40..now]` with `preserve_existing_closed=False`, overwrites/confirms `bar=100` (fixing missing watermark) & `bar=160`, heals `unhealed_gap_starts`, drains `MES.recovery_queue`, emits scoped `resync_required(contract_id=MES)`, transitions `MES → LIVE`. | Uninterrupted `LIVE` throughout (`0` global generation bump, `0` `MNQ` resync/loading). |
| 4 | Global event (e.g., hub disconnect or auth refresh) occurs while `MES` is still recovering. | Global `G: 1 → 2`, `global_recovery_active=true` (precedence overrides cached `MNQ=LIVE`), cancels & drains `MES` targeted recovery + all per-contract persist workers (recording any queued/active bars into each contract's `unhealed_gap_starts`) before global REST reconcile begins. | `MNQ` cleanly fenced into global `RECOVERING` (`0` post-takeover writes/alerts). |
