# Final Design Review Round 1 Response & Sequence Traces (`TP-20261210-04`)

> **Responding To:** `TP-20261210-04-tm-table-live-feed-stability-final-review-round-1.md` (Round 1 of 3, `REVISION_REQUIRED`)
> **Baseline Commit SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (`main`)
> **Prior Candidate (Preserved):** `09-tm-table-feed-stability-plan.candidate-v2.md` (`a9178426d78740d67559f671dfca9d509ff27e487038382ea6d322c0f7800841`)
> **New Candidate:** [09-tm-table-feed-stability-plan.candidate-v3.md](./09-tm-table-feed-stability-plan.candidate-v3.md)
> **Authority Scope:** Read-only design revision only. Zero production code modified.

---

## 1. Focused Dispositions for Corrections A–E

| Correction | Linked DR IDs | Disposition | Resolution in Candidate v3 | Verified Code Anchors |
| :--- | :--- | :---: | :--- | :--- |
| **A. Table freshness & full-load compatibility** | `DR-001`, `DR-003` | **ACCEPT** | Replaced pre-read `evaluation_seq` with post-validation `table_snapshot_token = (storage_pub_epoch, forming_rev, commit_seq)` shared by both routes; scoped visibility & `DEGRADED` rejection strictly to forming/table effects (preserving full/interactive/replay loads); added explicit `status_by_indicator_id` (`ok`/`corrupted`/`unavailable`) + `503` `capacity_stale` distinction; added 2-lane admission (Interactive/Close vs Forming) and active ASGI `request.receive()` disconnect watcher + waiter release + orphan cancellation (v3 §2.1). | `routes_agent.py:390-410`, `context_service.py:4961-5054`, `agentStore.ts:3423-3772`, `client.ts:90-153` |
| **B. Observable stable publication generation** | `DR-002` | **ACCEPT** | Introduced `_StoragePublicationCoordinator` (seqlock `in_flight_writes` + `storage_pub_epoch` + `_DatasetVersionTracker`) shared by `ParquetStore` and `SqliteStore`. Writers call `begin_write` before `os.replace` / SQLite `COMMIT` and `end_write` immediately in `finally` (before metadata upsert); multi-store quarantine/repair pairs hold `in_flight_writes` across both stores. Readers capture `pre` and `post` stamps (returning `None` if `in_flight_writes > 0`); only `pre == post` snapshots qualify for cache hit/insert/return; retry exhaustion fails closed (v3 §2.2). | `parquet_store.py:132-141, 251-261, 427-465`, `sqlite_store.py:1481-1666, 1792-1884`, `context_service.py:3020-3188, 3963-4182` |
| **C. Preserve close delivery & single clock contract** | `DR-004` | **ACCEPT** | Adopted successor coalescing while `_grace_open_bars` holds `B_prev` (so `ChartPane.tsx:2285-2288` never sees `B_next` before `B_prev` closes; outward stream is strictly `[B_prev(closed), B_next(open)]` after durable persistence). Unified clock contract: pass raw unshifted `now_ts` to both `process_tick` and `flush_closed_bars` when `late_tick_grace_sec > 0` (eliminating the `t=62` vs `t=64` double-shift). Reconciled drain rule: `_drain_due_grace_bars` drains whenever `now_utc >= deadline` OR a third bucket arrives (v3 §2.4.1). | `bar_aggregator.py:420-575`, `live_feed_service.py:4441-4511, 5102-5119`, `ChartPane.tsx:2285-2288` |
| **D. Complete consumer routing, health precedence & atomic takeover** | `DR-005` | **ACCEPT** | Re-routed SignalR tick dispatcher (`1832-1850`), `is_contract_live_alerts_enabled` (`593-599`), and watchdog auth/Scanner/DEGRADED loops (`5125-5225`) onto explicit global-transport vs per-contract gates with isolated per-contract recovery queues & overflow flags. Added authoritative versioned `status_seq` snapshots with strict precedence (`!hub_connected` > `global_recovery_active` > missing contract > `contracts[cid].state`). Replaced shared persist queue with per-contract persist workers + ordered cancel-and-drain fence before any new generation writes (v3 §2.4.2). | `live_feed_service.py:593-599, 615-629, 1825-1850, 4829-4920, 5125-5225`, `main.py:246`, `ChartPane.tsx:4298-4316` |
| **E. Single unified gate & evidence matrix** | `DR-003`, `DR-006` | **ACCEPT** | Consolidated all gates into one table (v3 §3): Core Packet 1B explicitly qualifies with both optional toggles OFF; `VAL-WIN-PARQUET` (≥30% writer p95 or `<50ms`, 0 exhaustion) and `VAL-EXEC-POOL` (≥15% lag/SQLite improvement, neutral stays OFF) are optional enablement gates; post-merge 30-min soak explicitly classified as Owner-authorized optional live observation; original `VAL-001` & MTF integration tracked separately. | Candidate v3 §3 |

---

## 2. Required Verification Sequence Tables (Closing Round 1 Counterexamples)

### Trace 1 — Same-Revision Data Freshness (`DR-001`, Correction A)
*Closes the Round 1 witness where `seq 1` (paused) evaluates `G1` and `seq 2` (delayed) evaluates `G0` at the same `context_revision = 42`.*

| Step | Actor / Event | `storage_pub_epoch` | `forming_rev` | `table_snapshot_token` Assigned | Arbiter `lastApplied` | Outcome |
| :---: | :--- | :---: | :---: | :---: | :---: | :--- |
| 1 | `Req A` (full GET) acquires workspace lock (`rev=42`), pauses before storage read | 10 | 5 | *(not yet assigned)* | `(42, 9, 4, 0)` | Waiting |
| 2 | `Req B` (MTF GET) acquires lock (`rev=42`), completes coherent read (`G0`), validates | 10 | 5 | `(42, 10, 5, 1)` | `(42, 9, 4, 0)` | Response delayed in transit |
| 3 | `LiveFeedService` commits new closed bar (`G1`) & forming update | 11 | 6 | — | `(42, 9, 4, 0)` | Published |
| 4 | `Req A` resumes, completes coherent read (`G1`), validates | 11 | 6 | `(42, 11, 6, 2)` | `(42, 9, 4, 0)` | Response sent |
| 5 | `Req A` arrives at frontend arbiter | 11 | 6 | `(42, 11, 6, 2)` | **`(42, 11, 6, 2)`** | **APPLIED** (series + `G1` table) |
| 6 | `Req B` arrives late with `G0` | 11 | 6 | `(42, 10, 5, 1)` | `(42, 11, 6, 2)` | **REJECTED** (`(10,5,1) < (11,6,2)`); `G1` preserved |

---

### Trace 2 — Storage Publication Interleave (`DR-002`, Correction B)
*Closes the Round 1 witness where an unlocked reader samples `stamp=7`, sees `os.replace`, and samples `stamp=7` again before version bump.*

| Step | Writer (`ParquetStore.upsert_bars`) | Reader (`ChartContextService`) | `in_flight_writes[k]` | `version[k]` | `storage_pub_epoch` | Outcome |
| :---: | :--- | :--- | :---: | :---: | :---: | :--- |
| 1 | Calls `coordinator.begin_write(k)` | — | **1** | 7 | 10 | Write window opened |
| 2 | — | Calls `pre = capture_read_stamp([k])` | 1 | 7 | 10 | Returns **`None`** (in-flight write visible) → retries after brief yield; **cannot** treat `7` as stable |
| 3 | Executes `_atomic_replace_with_retry(tmp, target)` | — | 1 | 7 | 10 | File atomically replaced on disk |
| 4 | `finally`: calls `end_write(k, committed=True, min_ts)` *(before SQLite metadata upsert)* | — | **0** | **8** | **11** | Version & epoch atomically published |
| 5 | *(Even if subsequent `upsert_dataset_metadata` fails)* | Retry 2: `pre = capture_read_stamp([k])` → `(11, {k: 8})`, reads new file, `post = (11, {k: 8})` | 0 | 8 | 11 | `pre == post` → **proven coherent snapshot**; cached & returned |

*Alternate interleave (Reader captures `pre = (10, {k: 7})` at Step 0 before Writer calls `begin_write`):* At Step 3/4 Reader calls `post`: either `None` (if Step 1–3) or `(11, {k: 8}) != (10, {k: 7})` (if Step 4+) → **rejected**, never cached, retried; fails closed after 3 attempts.

---

### Trace 3 — Normal Old-Close / New-Open Delivery & Skipped-Bucket Counterexample (`DR-004`, Correction C)
*Closes both the `ChartPane.tsx:2285-2288` old-close drop, the `t=62` vs `t=64` double-shift, and the `[60, 0]` counterexample (`late_tick_grace_sec = 2`, raw unshifted `now_utc`).*

#### 3A. Normal Minute Rollover (`t=59` → `t=60` → late `t=59` → `t=62`)
| Wall `now_utc` | Input Event | `_grace_open_bars` | `_open_bars` | Durable Persist | Outward WS to `ChartPane` | `ChartPane.lastFullBarTimeRef` |
| :---: | :--- | :--- | :--- | :--- | :--- | :---: |
| `59` | Tick `ts=59` (bucket `0`) | empty | `B0(open)` | — | `B0(open)` | `0` |
| `60` | Tick `ts=60` (bucket `60`) | `B0(grace, dl=62)` | `B60(open, coalesced)` | — | *(none — `B60` held)* | `0` |
| `61` | Late tick `ts=59.8` (bucket `0`) | `B0(updated, dl=62)` | `B60(open, coalesced)` | — | *(none — internal merge)* | `0` |
| `62` | Watchdog `flush_closed_bars(now_utc=62)` *(or tick at `62`)* | empty (`_last_closed=0`) | `B60(open)` | **Persist `B0(closed)` first** | **1. `B0(closed)`**<br>**2. `B60(open)`** | `0` → **`60`** (`B0` closed cleanly, `0` drops) |

#### 3B. Delayed Watchdog + Skipped Bucket (`t=60` → `t=180`)
| Wall `now_utc` | Input Event | `_grace_open_bars` | `_open_bars` | Emitted Close Order | `_last_closed_times` |
| :---: | :--- | :--- | :--- | :--- | :---: |
| `60` | Tick `ts=60` | `B0(dl=62)` | `B60` | `[]` | `-1` |
| `180` | Tick `ts=180` (watchdog delayed; `180 >= dl(B0)` & `180 >= dl(B60)`) | `_drain_due_grace_bars` drains `B0` **first**, then closes `B60` | `B180(open)` | **`[B0(closed), B60(closed)]`** then `B180(open)` | **`60`** (strictly monotonic; `[60, 0]` impossible) |

---

### Trace 4 — Mixed-Contract Recovery & Global Takeover With Barrier-Held Commit (`DR-005`, Correction D)
*Closes the global tick-buffer block (`1832-1850`), Scanner/ChartPane halt, stale status lookup, and post-takeover commit race (`4829-4920`).*

| Step | Event | Global State (`hub_connected`, `global_recovery`, `gen`) | `MES` State (`state`, `gen`) | `MNQ` State (`state`, `gen`) | `MNQ` Ingest / Alerts / ChartPane | `MES` Persist & Takeover Fence |
| :---: | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | Normal live operation (`status_seq=100`) | `(true, false, G=1)` | `(LIVE, cG=1)` | `(LIVE, cG=1)` | `LIVE` (ticks, Scanner, MTF active) | `MES` persist task `P1(G=1, cG=1)` in-flight at Parquet await |
| 2 | `MES` receives late trade past grace (`stale_local_bucket`) | `(true, false, G=1)` *(unchanged)* | `(RECOVERING, cG=2)` | `(LIVE, cG=1)` *(unchanged)* | **Uninterrupted `LIVE`**: `1832` checks `global_recovery_active` (`false`) & `MNQ.state` (`LIVE`); `is_contract_live_alerts_enabled(MNQ)=True`; `ChartPane(MNQ)` sees `LIVE` | `MES` recovery bumps `cG=2`, cancels queued `MES` items, **`await`s drain of `P1`** before starting `MES` REST reconcile |
| 3 | `P1` exits Parquet await; sees `cG=1 != 2` | `(true, false, G=1)` | `(RECOVERING, cG=2)` | `(LIVE, cG=1)` | Uninterrupted `LIVE` | `P1` aborts cleanly before watermark/broadcast; `MES` REST reconcile begins with `0` racing commits |
| 4 | Hub stays connected, auth token refresh triggers **global recovery** (`status_seq=102`) | **`(true, true, G=2)`** | `(RECOVERING, cG=2)` | `(RECOVERING, cG=1)` | **Precedence rule:** `global_recovery_active=true` overrides cached `MNQ=LIVE` → `ChartPane` & `is_contract_live_alerts_enabled` immediately see `RECOVERING` | Global takeover bumps `G=2`, cancels & **`await`s drain** of `MES` targeted recovery task + all per-contract persist workers before global REST reconcile begins |
| 5 | Late/out-of-order WS status `status_seq=101` arrives at `ChartPane` | `(true, true, G=2)` | — | — | **Ignored** (`101 < 102`) | Global fence preserved |
