# Focused Patch to Candidate v4 & Corrected Traces — Supplemental Round 4 (`TP-20261210-04`)

> **Authorization:** Owner-authorized single bounded supplemental review limited strictly to Round 3 Findings 1–4.
> **Target Candidate Patched:** `docs/features/09-tm-table-feed-stability-plan.candidate-v4.md` (SHA-256 `f237a43bd5963ff08ff4c3396d1720fd8f068153a46093dacd0ec94ec0a756ab`, preserved untouched).
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (`backend/`, `frontend/`, tracked feature docs, statecharts, and `AGENTS.md` unchanged at current `main` HEAD `a69b8d33d8921e32234abbe8713b4d04cb7afb88`; intervening commits `b9b8c67`, `1a74f21`, `6c2b1e8`, `a69b8d3` touch only `harness/` and `.agents/`).
> **Preserved Directions:** Both Owner-confirmed directions (`DR-003` optional toggles OFF by default pending `VAL-WIN-PARQUET`/`VAL-EXEC-POOL`; `DR-005` two-layer per-contract health under global transport authority) and all unaffected v4 decisions remain unchanged.
> **Authority Scope:** Read-only design patch only. Zero production code, database, or runtime changes performed.

---

## 1. Exact Patch Delta Against Candidate v4 (Limited to Findings 1–4)

### Patch 1 — Stage Failure Paths Using Only Present Primitives (`Finding 1`: `DR-001`, `DR-004`, `DR-006`)
*Replaces v4 §1.2 Checkpoint Dependency Table and v4 §2.4.1 line 101–106 failure adapter.*

1. **Packet 1A `R04` Quality Fence:** Packet 1A lands `_StoragePublicationCoordinator` (with range-aware `in_flight_writes`, `boot_id`, `next_linearization_seq`, `forming_rev`) **AND** the fail-closed paired publication fence (Patch 2 below) alongside `GET /api/agent/indicators/mtf-table`, while **preserving the existing conservative `os.stat` / `metadata_db_fp` cache keys**. Packet 1B (Core) then swaps *only* the cache keys to cutoff-aware `_DatasetVersionTracker` + BT7H `end_ts = q_end - 1` on top of the 1A publication fence.
2. **Packet 2A Failure Adapter (Zero 2B Dependency):** At Packet 2A, `LiveFeedService` still uses its **existing shared `_live_persist_queue` and existing global recovery coordinator** (`live_feed_service.py:4602-4669`). Therefore:
   - Packet 2A enqueues coincident closed bars onto the **existing shared `_live_persist_queue`** and tracks `_pending_close_ack` + `_held_successor_open` against that shared worker.
   - On persist failure or queue overflow at 2A, `LiveFeedService` awaits a **durable SQLite `CORRUPTED` coverage commit** for all unacknowledged bars in the failed batch, drops `_held_successor_open`, and invokes the **existing global recovery coordinator**.
   - **Packet 2B** then swaps the underlying queue/recovery adapter from shared `_live_persist_queue` + global recovery to per-contract `c_state.persist_queue` + per-contract targeted recovery.

#### Updated Checkpoint Dependency & Rollback Table (Replaces v4 §1.2)
| Checkpoint | Primitives Produced at This Checkpoint | Primitives Consumed (All Present Here) | Failure Path Used at This Checkpoint | Independent Rollback |
| :--- | :--- | :--- | :--- | :--- |
| **Packet 1A** | `_StoragePublicationCoordinator` (range-aware `in_flight_writes`, `boot_id`, `next_linearization_seq`, `forming_rev`), Patch 2 fail-closed paired publication fence, `GET /api/agent/indicators/mtf-table`, unified arbiter, 2-lane bounded admission + explicit executor slot caps + active ASGI disconnect. | Existing `os.stat`/`metadata_db_fp` cache keys & `_compute_quality_metadata` (`f4a09d8`). | Retry exhaustion / unstable stamp → fail-closed `503`/`DataQualityError`; paired commit failure → durable SQLite `CORRUPTED` (Patch 2). | Route `forming_tick` to legacy `/indicators`, keep `DEGRADED` guards & 2-lane admission. |
| **Packet 1B (Core)** | BT7H `end_ts = q_end - 1` alignment + cutoff-aware `_DatasetVersionTracker` cache keys for BT7H & MTF. *(Optional toggles OFF.)* | 1A coordinator & 1A fail-closed publication fence. | Same 1A fail-closed fence; `AGENT_CACHE_STRICT_STAT_BYPASS=true` honors same durable SQLite fence. | Set `AGENT_CACHE_STRICT_STAT_BYPASS=true`. |
| **Packet 2A** | `BarAggregator` raw-clock `bucket_bounds` deadline + `_pending_future_bars` (cap 6) + `LiveFeedService` `_pending_close_ack` & `_held_successor_open`. | 1B Core + **existing shared `_live_persist_queue` & existing global recovery** (`live_feed_service.py:4602-4669`). | Persist failure / overflow → durable SQLite `CORRUPTED` for all unacked batch bars → **existing global recovery**. | Set `late_tick_grace_sec=0` after draining staged bars (restores legacy watchdog grace). |
| **Packet 2B** | Cross-channel `(boot_id, status_seq)` handshake, two-layer health routing, per-contract `c_state.persist_queue` & `c_state.recovery_queue`, `ownership_fenced` flag, exact `affected_intervals` union verification. | 2A ordered close hold + 1A durable `CORRUPTED` fence. | Swaps 2A failure adapter to durable SQLite `CORRUPTED` + **per-contract targeted recovery** (with `ownership_fenced` on drain timeout). | Feature-flag back to global recovery coordinator via tested cancel/drain path. |

---

### Patch 2 — Fail-Closed Publication Transaction & Real Scoped Stamp (`Finding 2`: `DR-002`)
*Replaces v4 §2.2 lines 64–80.*

1. **Explicit Cutoff-vs-No-Cutoff Stamp Expression (Fixes `0 or 7 == 7`):**
   ```python
   def _resolve_key_version(tracker: _DatasetVersionTracker, cutoff: int | None) -> int:
       if cutoff is not None:
           return tracker.version_before(cutoff)  # 0 stays 0; NEVER `or tracker.version`
       return tracker.version
   ```
2. **Range-Aware In-Flight Marks (Fixes Same-Key Out-of-Cutoff False Rejection):**
   - `coordinator._in_flight: dict[StorageDatasetKey, list[int | None]]` stores the `min_touched_ts` (`None` = unbounded/full-dataset) of each active writer on `key`.
   - `has_conflicting_in_flight(key, cutoff)`: returns `len(active) > 0` if `cutoff is None`, else `any(ts is None or ts < cutoff for ts in active)`.
   - Consequently, an in-flight OR completed live `1m` append at `bar_time >= q_end` has `ts >= q_end` → `has_conflicting_in_flight(key_1m, q_end) == False` and `version_before(q_end)` is unchanged!
3. **Fail-Closed Paired Publication Transaction & Overlapping Repair/Quarantine Serialization:**
   - Maintain a per-`(provider, live_mode, contract_id, tf)` serialization lock `_dataset_quality_locks[key]` and monotonic `quality_fence_seq` in SQLite/coordinator.
   - **Rule A — Quarantine / Corruption Commit:** Under `_dataset_quality_locks[key]`, commit durable SQLite `CORRUPTED` row (tagged with `fence_seq = next_seq()`) **first** (`begin_write(key, min_ts=start_ts)` → `COMMIT` → `end_write`), before any secondary Parquet action.
   - **Rule B — Paired Repair / Backfill / Heal (`Parquet + SQLite`, Including Initially Clean or Merely Incomplete Intervals):**
     - **Step 0 (Mandatory Durable Unavailable Entry Fence):** Under `_dataset_quality_locks[key]`, record a durable SQLite `CORRUPTED` marker (reason `repair_in_progress`, tagged with `my_repair_seq = next_seq()`) covering `[start_ts, end_ts)` via `begin_write` → `COMMIT` → `end_write`. *(Because `_compute_quality_metadata` refuses `CORRUPTED`, both initially clean and incomplete/provider-gap intervals become durably fail-closed before Parquet is touched!)*
     - **Step 1 (Parquet Replacement):** Commit repaired/backfilled Parquet bars (`begin_write(key, min_ts=start_ts)` → `_atomic_replace_with_retry` → `end_write(committed=ok, min_ts=start_ts)`).
     - **Step 2 (Conditional Compare-and-Clear SQLite `COMPLETE`):** Under `_dataset_quality_locks[key]` and `sqlite._lock`:
       - Verify **no newer overlapping `CORRUPTED` row with `fence_seq > my_repair_seq`** exists in `[start_ts, end_ts)`.
       - If a newer overlapping quarantine arrived: **ABORT clear** — keep the newer `CORRUPTED` row intact (older heal can **never** overwrite newer quarantine!).
       - Otherwise: atomically replace **only** the `my_repair_seq` / covered interval with `COMPLETE` (clearing `provider_gap` intervals) via `begin_write` → `COMMIT` → `end_write`.
     - **Crash / Interruption / Restart / Cache-Bypass Safety:** Interruption at any point between Step 0 and Step 2 leaves durable `CORRUPTED` (`repair_in_progress`) in SQLite on disk; both cached readers and `AGENT_CACHE_STRICT_STAT_BYPASS=true` readers remain strictly fail-closed across restarts until recovery completes.
   - **Rule C — Simple Live `upsert_bars` + `upsert_dataset_metadata`:** Unchanged — live newly-closed bar append is not a historical repair; `end_write(committed=True, min_ts=bar.time)` runs immediately after `os.replace` before `upsert_dataset_metadata`, so a metadata-only failure cannot hide the Parquet commit or corrupt `R04` quality.
   - **Final Publication Validation (Hits & Misses):** Both cache hits and cache misses execute the identical linearizable check (`pre_storage` + `pre_forming_rev` → compute/hit → post-verify `post_storage == pre_storage`, `post_forming_rev == pre_forming_rev`, and `next_corrupted_start_ts` clock check → assign `snapshot_order_id`).

---

### Patch 3 — Explicit Executor Slot Budget & Honest Wall-Time Drain (`Finding 3`: `DR-003`)
*Replaces v4 §2.1 lines 46–49 (removes the unsupported `>= 80%` formula and `asyncio.wait_for(drain_all())`).*

1. **Deterministic Minimum-Capacity Schedule (No Unverified Percentage Claim):**
   - At FastAPI lifespan startup (`main.py`), explicitly size the loop's default `ThreadPoolExecutor` to `W = max(8, min(32, (os.cpu_count() or 2) + 4))` (compatible with both Python 3.12 and 3.13+, guaranteeing `W >= 8` even on 2-CPU hosts).
   - Enforce static slot partitioning across `ChartContextService`:
     - **Forming Lane (`Lane 2`):** `AGENT_FORMING_MAX_CONCURRENT = 1` (if `W < 10`) or `2` (if `W >= 10`), `AGENT_FORMING_MAX_QUEUED = 4`.
     - **Interactive / Close / Replay Lane (`Lane 1`):** `AGENT_INTERACTIVE_MAX_CONCURRENT = 2` (if `W < 10`) or `4` (if `W >= 10`), `AGENT_INTERACTIVE_MAX_QUEUED = 8`.
     - **Guaranteed Non-Agent Minimum Capacity:** On minimum `W = 8`: `Lane2 (1) + Lane1 (2) = 3` max agent threads → **at least `5` threads permanently reserved** for `LiveFeedService`, `SqliteStore`, and non-agent work (`W >= 10`: `2 + 4 = 6` → **at least `4` threads** reserved). Core Packet 1B passes with both optional toggles OFF.
2. **Wall-Time Decision Separated From Tracked Worker Completion:**
   - Every dispatched worker future is registered in `_running_workers[worker_id]` and **retains its lane slot until its thread actually exits** (`done_callback` releases slot & unregisters). Canceling an HTTP waiter **never** releases a running worker's slot or treats it as completed.
   - **Shutdown / Drain Protocol:**
     1. Set `_draining = True` (new admissions immediately return HTTP `503`).
     2. Cancel all **queued (undispatched)** waiters immediately.
     3. Wait via `done, pending = await asyncio.wait(active_futures, timeout=5.0)` (never `asyncio.wait_for`, avoiding silent waiter detachment).
     4. If `not pending`: return `QUIESCED_CLEAN`.
     5. If `pending` is non-empty at `t = 5.0s`: **preserve all ownership/fences and lane slots**, log exact `remaining_worker_ids` + lane + elapsed duration, return explicit **`DRAIN_TIMEOUT_ACTIVE_WORKERS`** (blocking unsafe in-process restart and failing fixture quiescence tests until remaining workers actually exit).

---

### Patch 4 — Ownership Fence Through Timeout, Durable Close Failure & Exact Interval Union (`Finding 4`: `DR-004`, `DR-005`)
*Replaces v4 §2.4.1 line 106 and v4 §2.4.2 lines 110–125.*

1. **Durable Fail-Closed Close Failure & Real CME Coincident-Boundary Ordering (`DR-004`):**
   - On persist failure or queue overflow of any coincident close batch (e.g., `1m` + `15m` both ending at `18:15:00 ET`), **await a durable SQLite `CORRUPTED` commit** for **every unacknowledged bar in the batch** (both failed and not-yet-persisted higher TFs), drop `_held_successor_open`, and keep the generation fenced until recovery repairs and emits `resync_required`. If SQLite itself fails, mark `storage_unhealthy=True` (fail-closed refusal on indicator reads).
   - **Coincident Multi-TF Persist vs Signal Order (`live_feed_service.py:4937-5004`):** Persist **low-TF first** (`1m` → `15m`), then publish/signal **high-TF first** (`15m` → `1m`) to Scanner/MTF/WS, then release coalesced open successors (`15m@18:15`, `1m@18:15`) only after durable ack of the entire batch.
2. **Ownership Fence Independent of Display Status (`DR-005` — Fixes `DEGRADED` Timeout Ingress Fall-Through):**
   - Add **`c_state.ownership_fenced: bool`** (orthogonal to display status `LIVE | RECOVERING | DEGRADED | DISCONNECTED`).
   - On persist/quarantine drain timeout at `t + 5.0s`: set `c_state.state = "DEGRADED"` (`last_error="persist_drain_timeout"`) **AND keep `c_state.ownership_fenced = True`** until all old-generation shielded workers actually exit!
   - **Universal Fence Check:** SignalR tick dispatcher (`1832-1850`), watchdog flush (`5103-5123`), persistence, replay, quarantine, and outbound broadcast ALL check `c_state.ownership_fenced`: while `True`, incoming ticks for `cid` route **only** into bounded `c_state.recovery_queue` (overflow sets `c_state.local_overflowed = True` + durable SQLite `CORRUPTED` marker — **never** into live aggregation/persistence!). Unaffected contracts (`ownership_fenced == False`) proceed uninterrupted.
3. **Exact Union of Affected Intervals Before Marking `LIVE`:**
   - Maintain **`c_state.affected_intervals: dict[str, set[tuple[int, int]]]`** containing the exact union of all queued closes, active in-flight closes, failed closes, and overlapping higher-TF intervals (using `min(start)` only as the REST fetch hint).
   - Transition back to `LIVE` is permitted **iff**: (a) zero prior-generation workers remain active (`ownership_fenced` cleared), AND (b) SQLite coverage query proves **every `(start, end)` in `c_state.affected_intervals[tf]`** is now covered by `COMPLETE` (or explicit `PROVIDER_GAP`).
4. **Same-Boot Reconnect & First Complete Snapshot Authority:**
   - Initial authority on any newly opened WS connection is the **first complete status snapshot** (`boot_id, status_seq, hub_connected, global_recovery_active, contracts`).
   - On a **same-boot reconnect** (`msg.boot_id === activeBootId`), **never lower `lastStatusSeq`**: accept WS handshake iff `msg.status_seq >= lastStatusSeq`, and discard any delayed older same-boot REST snapshot (`res.status_seq < lastStatusSeq`) or partial message without weakening a confirmed global fence.

---

## 2. Corrected Verification Traces (Closing All Round 3 Witnesses)

### Corrected Trace 1 (`Finding 1`) — Packet 2A Persist Failure Using Only 2A Primitives (No 2B Dependency)
| Step | Active Primitives at 2A | Event | Durable SQLite State | Outward WS / Recovery |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `BarAggregator` (2A) + **shared `_live_persist_queue`** (`f4a09d8`) + `_pending_close_ack` | Coincident close `1m@18:14` + `15m@18:00` (end `18:15`, `dl=18:15:02`) enqueued on shared queue | Clean prior | `_held_successor_open` holds `18:15` opens |
| 2 | Shared persist worker | `1m@18:14` Parquet write raises I/O error (before `15m@18:00` persists) | Awaits durable **`CORRUPTED`** for **both** `1m[18:14,18:15)` and `15m[18:00,18:15)` | `_held_successor_open` dropped; **existing global recovery** invoked (no 2B primitive referenced) |
| 3 | Restart before repair | Backend restarts | SQLite retains durable `CORRUPTED` for both intervals | Indicator reads fail closed (`R04`) until recovery heals both |

---

### Corrected Trace 2 (`Finding 2`) — Clean/Incomplete Backfill Interruption, Overlapping Heal vs Quarantine, Cutoff `0` & Same-Key Out-of-Cutoff Writes
| Scenario | Sequence | Observable State & Reader Return |
| :--- | :--- | :--- |
| **2A. Initially clean/incomplete backfill interrupted** | Interval `[T1, T2)` is `INCOMPLETE` (not `CORRUPTED`). Step 0 commits durable SQLite `CORRUPTED(repair_in_progress, seq=10)`. Step 1 replaces Parquet. Process crashes before Step 2 (`COMPLETE`). Backend restarts. | Both cached and `STRICT_STAT_BYPASS` readers see durable `CORRUPTED(seq=10)` → **fail closed (`DataQualityError`)** until recovery completes Step 2. |
| **2B. Overlapping old heal vs newer quarantine** | Old heal (`seq=10`) finishes Step 1 (Parquet). Meanwhile, newer quarantine (`seq=11`) commits durable SQLite `CORRUPTED(seq=11)` under `_dataset_quality_locks[key]`. Old heal enters Step 2: sees `fence_seq=11 > 10` → **aborts `COMPLETE` clear**. | Newer `CORRUPTED(seq=11)` survives on disk and across restarts; stale clean decision impossible. |
| **2C. Cutoff `0` & same-key out-of-cutoff in-flight/completed write** | `MES 1m` has `version=7`, `version_before(q_end)=0`. Live `MES 1m` append at `bar_time >= q_end` enters `begin_write(MES 1m, min_ts=bar_time)` (`in_flight=[bar_time]`), then finishes (`version=8`, `version_before(q_end)=0`). | During in-flight: `has_conflicting_in_flight(MES 1m, q_end) == False` (since `bar_time >= q_end`). After commit: `_resolve_key_version(tracker, q_end) == 0` (stays `0`, **not** `7→8`!). `MES` BT7H hits/completes on Attempt 1 with `0` spurious retries. |

---

### Corrected Trace 3 (`Finding 3`) — Minimum Capacity (`W=8`) & Non-Cooperative Worker Timeout (`t + 5s`)
| Step | State (`W = 8`: `Lane2_max = 1`, `Lane1_max = 2`, `Reserved = 5`) | Event | Outcome |
| :---: | :--- | :--- | :--- |
| 1 | Forming worker `W_f1` is held at a non-cooperative barrier (`Lane2: 1/1 active`, `4/4 queued`). | 5th forming request arrives → fast `503`. Simultaneously, `LiveFeedService` persist + `SqliteStore` write + 2 Lane 1 Interactive/Close requests arrive. | Lane 1 uses 2 slots; Feed/SQLite use **5 permanently reserved threads** → `0` starvation (`Lane1 p95 < 150 ms`). |
| 2 | Shutdown begins (`_draining = True`). | All 4 queued forming waiters canceled immediately; `await asyncio.wait({W_f1}, timeout=5.0)` runs. | At `t = 5.0s`, `W_f1` is still in `pending`. |
| 3 | Deadline reached (`t = 5.0s`). | `W_f1` stays registered in `_running_workers` (slot **NOT** released); fences preserved; shutdown returns **`DRAIN_TIMEOUT_ACTIVE_WORKERS`** naming `W_f1`. | Never treats detached waiter as completed worker; blocks unsafe restart until `W_f1` actually exits. |

---

### Corrected Trace 4A (`Finding 4`) — Real CME Coincident Boundary (`18:14 ET` + `18:00 ET` → `18:15 ET`) & Failed Close + Restart
| Wall Time (ET) | Input / Event | `_grace_open_bars` | `_open_bars` / `_pending_future_bars` | Durable Persist Order | Outward WS / Scanner / MTF Order |
| :---: | :--- | :--- | :--- | :--- | :--- |
| `18:15:00` | Tick `ts=18:15:00` | `1m@18:14(dl=:02)`, `15m@18:00(dl=:02)` | `_open: 1m@18:15, 15m@18:15` | — | *(held)* |
| `18:15:01` | Positive-skew tick `ts=18:16:00` (`+59s <= 300s`) | `1m@18:14`, `15m@18:00` *(NOT forced)* | `_open: 1m@18:15, 15m@18:15` (updated!); `_future[1m]: {18:16}` | — | *(held — note `18:16` stays inside `15m@18:15`!)* |
| `18:15:01.5` | Late tick `ts=18:14:59` | `1m@18:14` & `15m@18:00` updated internally | unchanged | — | *(none; `0` false `stale_local_bucket`)* |
| `18:15:02` | Watchdog `flush_closed_bars(now=18:15:02)` | Cleared (`_last_closed`: `1m=18:14, 15m=18:00`) | `_pending_close_ack = {1m:{18:14}, 15m:{18:00}}` | **Normal:** Low-TF first (`1m@18:14` → `15m@18:00`) | **Normal:** High-TF signal first (`15m@18:00` → `1m@18:14`) to Scanner/MTF/Chart, then coalesced opens (`15m@18:15`, `1m@18:15`) |
| `18:15:02.3` | **Failure case:** `1m@18:14` persist fails | — | `_held_successor_open` dropped; generation fenced | Awaits durable SQLite **`CORRUPTED`** for **both** `1m[18:14,18:15)` & `15m[18:00,18:15)` | Recovery repairs both before `resync_required`; process restart stays fail-closed (`R04`) until healed |

---

### Corrected Trace 4B (`Finding 4`) — `t + 5s` Drain Timeout (`ownership_fenced`), Late Commit, Global Takeover & Same-Boot Reconnect
| Step | Event | `MES` `(state, ownership_fenced, cG)` | `MNQ` `(state, ownership_fenced)` | Exact Behavior & Invariants |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `MES` stale triggers drain of shielded `P1(bar=100, cG=1)`; `affected_intervals["1m"] = {[100,160), [160,220)}` | `(RECOVERING, True, cG=2)` | `(LIVE, False)` | `MNQ` runs live ingest, persist, Scanner, ChartPane uninterrupted. |
| 2 | `t + 5.0s`: `P1` still running → drain timeout | **`(DEGRADED, True, cG=2)`** | `(LIVE, False)` | Display is `DEGRADED`, **but `ownership_fenced=True` stays locked!** |
| 3 | New `MES` tick + watchdog pass arrive at `t + 5.5s` | `(DEGRADED, True, cG=2)` | `(LIVE, False)` | Tick routes to bounded `MES.recovery_queue` (overflow → `local_overflowed` + durable SQLite `CORRUPTED`), **NEVER** into live aggregation/persist; watchdog skips live flush for fenced `MES`. |
| 4 | `t + 6.2s`: `P1` finally exits shielded Parquet write | `(DEGRADED, True→RECOVERING, cG=2)` | `(LIVE, False)` | `P1` sees `cG=1 != 2` → aborts before watermark/broadcast, retires `cG=1`. Targeted recovery now fetches `[100..now]`, verifies SQLite `COMPLETE` covers **every interval in `affected_intervals`** before clearing `ownership_fenced` → `LIVE`. |
| 5 | *(Alternate)* Global hub disconnect arrives at `t + 5.5s` while `P1` still running | `(DISCONNECTED, True, G=2)` | `(DISCONNECTED, True, G=2)` | Global `G=2` fences both contracts; `P1` cannot publish; global recovery waits for `P1` exit & heals full union of affected intervals. |
| 6 | Same-boot WS reconnect (`boot-A`, `status_seq=914`), followed by delayed older same-boot REST (`boot-A`, `status_seq=910`) | Client `(boot-A, 914)` | Client `(boot-A, 914)` | WS reconnect establishes first complete snapshot (`914 >= 914`); delayed REST (`910 < 914`) is **strictly discarded** without lowering sequence or weakening global fence. |
