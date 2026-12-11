# Focused Patch & Corrected Traces (Findings 2–4) — Supplemental Round 5 (`TP-20261210-04`)

> **Authorization:** Owner-authorized single read-only supplemental review limited strictly to the 3 remaining blockers from Round 4 (Findings 2, 3, and 4). Round 3 Finding 1 (checkpoint sequencing) is already `RESOLVED_AT_DESIGN_STAGE`.
> **Supersedes (For Findings 2–4 Only):** Overlaid on Candidate v4 (`f237a43bd5963ff08ff4c3396d1720fd8f068153a46093dacd0ec94ec0a756ab`) + Round 4 Patch (`943d9b40a0243562d49fe56b0963a4f04a2897a4b307c60242d9670bd3da41d6`), both preserved untouched.
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (verified unchanged in `backend/`, `frontend/`, tracked feature docs, statecharts, and `AGENTS.md` at current `main` HEAD `6314d408df30bff4bc956d54ae423355759ced43`).
> **Preserved Directions:** Optional `VAL-WIN-PARQUET` / `VAL-EXEC-POOL` toggles OFF by default; two-layer per-contract health under global transport authority; 2 packets / 4 checkpoints (`1A → 1B → 2A → 2B`); all unaffected v4 + r4 choices intact.
> **Authority Scope:** Read-only design patch only. Zero production code, database, or runtime changes performed.

---

## 1. Surgical Patch Delta (Strictly Findings 2, 3, and 4)

### Patch R5-2 — Ownership-Fenced Parquet Replacement & 1A Cache-Entry Stamp Binding (`Finding 2`: `DR-002`, `DR-001`)
*Amends r4 Patch 2 (lines 47–58) and Packet 1A cache-hit validation.*

1. **Canonical Lock Order & Ownership Admission Held Across `os.replace` + `COMPLETE` (Closes the `R10` vs Completed `R11` Witness):**
   - Enforce one canonical lock hierarchy for all dataset-mutating operations on `key`:
     1. `_dataset_quality_locks[key]` (outer logical repair/quality serialization mutex)
     2. `ParquetStore._get_lock(key)` / `_get_thread_lock(key)` (per-file write lock)
     3. `SqliteStore._lock` / `coordinator._lock` (innermost metadata/DB lock)
   - **Paired Repair / Backfill / Heal Transaction (`R_k` with unique monotonic `my_seq = k`):**
     - **Step 0 (Durable Entry Fence):** Acquire `_dataset_quality_locks[key]`, commit durable SQLite `CORRUPTED(repair_in_progress, fence_seq=my_seq)` covering `[start_ts, end_ts)`, record `active_max_fence_seq[key] = my_seq`, release `_dataset_quality_locks[key]` while fetching REST/computing outside the lock.
     - **Step 1 + Step 2 (Atomic Fenced Commit — `_dataset_quality_locks[key]` Held Continuously):**
       1. Re-acquire `_dataset_quality_locks[key]`.
       2. **Pre-Replace Ownership Admission Check:** Query SQLite/coordinator for `max_overlapping_fence_seq(key, [start_ts, end_ts))` across **all** overlapping operations (both active `CORRUPTED` markers **AND** any newer completed repair `R_{m}` with `m > my_seq`).
          - If `max_overlapping_fence_seq > my_seq` (whether from a newer quarantine `Q11` **or** a newer completed repair `R11`): **ABORT IMMEDIATELY BEFORE `os.replace`**! Zero Parquet bytes and zero SQLite rows are modified.
       3. Only if `max_overlapping_fence_seq == my_seq`: while still holding `_dataset_quality_locks[key]`:
          - Execute Parquet `begin_write(key, min_ts=start_ts)` → `_atomic_replace_with_retry(tmp, target)` → `end_write(committed=ok, min_ts=start_ts)`.
          - Execute SQLite `begin_write(key, min_ts=start_ts)` → replace only `my_seq`'s marker with `COMPLETE` (recording `last_completed_fence_seq = my_seq`) → `end_write(committed=ok, min_ts=start_ts)`.
       4. Release `_dataset_quality_locks[key]`.
     - **Result:** No superseded repair (`R10`) can ever replace visible Parquet bytes after a newer repair (`R11`) or quarantine (`Q11`) has claimed `seq = 11`. Crash/cancellation between Step 0 and Step 2 leaves durable `CORRUPTED(repair_in_progress)` on disk (fail-closed across restarts and `AGENT_CACHE_STRICT_STAT_BYPASS=true`).
2. **Packet 1A Cache-Entry Stamp Binding (`context_service.py:3322-3334, 3993-4006, 4167-4182`):**
   - In Packet 1A (while legacy `os.stat` / `metadata_db_fp` lookup keys remain active), every entry inserted into `_bt7h_eval_inputs_cache` or `_mtf_closed_bar_cache` stores its validated **`entry_scoped_stamp`** captured at compute time.
   - On a 1A cache hit: require **`pre_storage == entry.entry_scoped_stamp`** AND `post_storage == pre_storage` AND `post_forming_rev == pre_forming_rev` AND `next_corrupted_start_ts` check; any mismatch forces a cache miss and recomputation.
   - Cutoff-zero (`_resolve_key_version` without `or`) and range-aware `in_flight_writes` from r4 Patch 2 remain unchanged.

---

### Patch R5-3 — Shared-Executor Priority Arbiter & Honest Capacity Contract (`Finding 3`: `DR-003`)
*Replaces r4 Patch 3 lines 65–78 (removes the ungrounded "5 threads permanently reserved" claim against unmanaged non-agent producers).*

1. **Managed Shared-Executor Priority Arbiter (`_SharedExecutorArbiter`, Core 1A/1B With Optional Toggles OFF):**
   - Size `default_executor` explicitly at startup to `W = max(8, min(32, (os.cpu_count() or 2) + 4))`.
   - Route **all** managed `asyncio.to_thread` offloads across `LiveFeedService`, `SqliteStore`, `ParquetStore`, `ChartContextService`, and background tasks through one lightweight in-process `_SharedExecutorArbiter` with **4 strict priority classes and per-class concurrency caps**:
     | Priority Class | Producers | Max Active Threads (`W = 8` / `W >= 10`) | Max Queued | Overload Behavior |
     | :--- | :--- | :---: | :---: | :--- |
     | **`P0` (Critical Feed/Storage)** | `LiveFeedService` persist/reconcile/quarantine, `SqliteStore` writes | Uncapped up to `W` (strictly prioritized first; **>= 1 thread guaranteed free** when `P1+P2+P3` are all saturated: `8 - (2+4+1) = 1`) | Bounded by feed queues | Never preempted by `P1–P3` |
     | **`P1` (Interactive/Close/Replay)** | `GET /api/agent/indicators` (non-forming), interactive/close/replay | `2` / `4` | `8` | Fast `503` on queue full |
     | **`P2` (Non-Agent Background)** | Non-critical background reads, historical scans, status/research offloads | `4` / `W - 6` | `16` | Fast `503` / retryable backpressure |
     | **`P3` (Forming MTF)** | `GET /api/agent/indicators/mtf-table`, mixed `?trigger=forming` | `1` / `2` | `4` | Fast `503` (`capacity_stale`) |
   - **Exact Guarantee on `W = 8`:** Because `P1 (2) + P2 (4) + P3 (1) = 7 < 8`, **`P0` (Feed/SQLite) ALWAYS has at least 1 immediately available worker thread** even if `P3` (`1/1`), `P2` (`4/4`), and `P1` (`2/2`) are simultaneously saturated; and `P1` strictly preempts queued `P2`/`P3` on the very next released slot.
   - **Honest Scope of Latency Numbers:** Latency targets (`Lane 1 p95 < 150 ms`, `:00..:05` lag `p95 < 25 ms`) are **implementation-gate measurements to be run on pinned fixtures**, not inferred from trace 3.
2. **Tracked Worker Ownership at `5.0s` Shutdown Deadline:**
   - Every dispatched worker future is registered in `_running_workers[worker_id]` (holding its class slot until its underlying thread genuinely exits; canceling a waiter never releases the slot).
   - On shutdown: stop admitting (`503`), cancel all queued waiters, run `done, pending = await asyncio.wait(active_futures, timeout=5.0)`. If `pending` is non-empty, preserve all ownership/fences and class slots, log exact `worker_id` + priority class + elapsed time, and return **`DRAIN_TIMEOUT_ACTIVE_WORKERS`** (blocking unsafe in-process restart until quiescence).

---

### Patch R5-4 — Restart-Safe Close Failure Sidecar, Explicit Recovery Owner Mode & Qualified Gap Rule (`Finding 4`: `DR-004`, `DR-005`)
*Amends r4 Patch 4 lines 85–97.*

1. **Restart-Safe Sidecar Intent When SQLite Fault-Mark Fails (`DR-004`):**
   - On close persist failure (or persist queue overflow), `LiveFeedService` first attempts to commit a durable SQLite `CORRUPTED` row for all unacknowledged intervals in the coincident batch.
   - **Fallback If That SQLite Write Also Fails:** Atomically write & fsync **`data/pending_close_fence.json`** (via unique temp file + `os.replace`) recording `{ "boot_id", "entries": [{ "contract_id", "live_mode", "tf", "start", "end", "reason": "sqlite_corrupt_mark_failed" }] }`, and mark `storage_unhealthy = True` (fail-closed refusal on indicator reads and Scanner alerts).
   - **Mandatory Startup & Read Admission Barrier (`main.py` lifespan, before serving `/api/agent/*` or enabling Scanner alerts — including under `AGENT_CACHE_STRICT_STAT_BYPASS=true`):**
     - Load `data/pending_close_fence.json` if present. Hold every listed `(contract_id, live_mode, tf, [start, end))` **fail-closed** (`DataQualityError` on indicator reads, alerts disabled) until SQLite durably records the `CORRUPTED` rows (or recovery reconciles and proves them resolved), then atomically delete the sidecar file.
     - *Result:* A crash/restart after a failed SQLite fault-mark can never silently expose partial Parquet or omitted HTF closes against pre-failure coverage.
2. **Explicit Recovery Owner State Machine (`write_owner_mode`, Replacing Ambiguous `ownership_fenced` Boolean — `DR-005`):**
   - Replace `c_state.ownership_fenced: bool` with explicit `(write_owner_mode, active_owner_gen, retired_gen)`:

   | `write_owner_mode` | Display State | Live Tick Ingest / Watchdog Live Flush | Old-Gen Workers (`gen < active_owner_gen`) | Current Recovery Owner (`gen == active_owner_gen`) | Overflow Durable Quarantine (`CORRUPTED`) |
   | :--- | :--- | :--- | :--- | :--- | :--- |
   | **`LIVE`** | `LIVE` | Allowed (`gen == active_owner_gen`) | Rejected/aborted | N/A | N/A |
   | **`DRAINING_OLD`** | `RECOVERING` (or `DEGRADED` after `t+5s` drain timeout) | **BLOCKED** (ticks route only into bounded `c_state.recovery_queue`) | Must exit & abort before watermark/broadcast; updates `retired_gen` on exit | **BLOCKED from Parquet/`COMPLETE` writes** until `retired_gen == active_owner_gen - 1` | **ALLOWED** (append-only SQLite `CORRUPTED` via `_dataset_quality_locks` with `fence_seq`; never writes Parquet or `COMPLETE`) |
   | **`RECOVERY_OWNED`** *(entered only once `retired_gen == active_owner_gen - 1`)* | `RECOVERING` | **BLOCKED** (ticks stay in `c_state.recovery_queue`) | None exist | **SOLE AUTHORIZED WRITER** for REST reconcile, fenced Parquet repair, SQLite `COMPLETE`, and replay drain | **ALLOWED** (bumps `active_owner_gen`, re-enters `DRAINING_OLD`) |

3. **Exact Eligible Coverage Classification Before `RECOVERY_OWNED → LIVE` (`live_feed_service.py:140, 2887-2917, 3307-3415`):**
   - Transitioning `c_state` back to `LIVE` requires: (a) `retired_gen == active_owner_gen - 1` (zero active old-gen workers), AND (b) every `(start, end)` in `c_state.affected_intervals[tf]` satisfies **zero overlapping `CORRUPTED` / quarantined rows** AND is covered by either:
     - **`COMPLETE`**, **OR**
     - **Qualified Non-Blocking `PROVIDER_GAP`** strictly matching the repository's existing pinned rule (`_is_non_blocking_provider_gap` in `live_feed_service.py:2887-2917, 3307-3415`: verified provider-empty `1m` zero-trade span >15m or its derived HTF classification).
   - **Any ordinary unresolved gap (`INCOMPLETE`, unqualified `PROVIDER_GAP`, or `CORRUPTED`) remains fenced** (`write_owner_mode` stays non-`LIVE`; `R04` remains fail-closed).

---

## 2. Corrected Discriminating Traces (Closing All 3 Round 4 Witnesses)

### Discriminating Trace R5-2 (`Finding 2`) — Two-Writer Barrier (`R10` Paused Before Replace, `R11` Commits First) + Cache Hit + Restart
| Step | Writer `R10` (`seq=10`) | Writer `R11` (`seq=11`) | `_dataset_quality_locks[k]` | Disk State (Parquet / SQLite) | Reader / Cache Hit Verdict |
| :---: | :--- | :--- | :--- | :--- | :--- |
| 1 | Step 0: commits `CORRUPTED(seq=10)`, releases lock, pauses before Step 1 | — | Free | Old Parquet / `CORRUPTED(seq=10)` | Fail-closed (`DataQualityError`) |
| 2 | Paused | Step 0: commits `CORRUPTED(seq=11)`. Step 1+2 (holding lock): `max_fence=11 == 11` → writes **`R11` Parquet** → commits **`COMPLETE(last_completed=11)`** | Held by `R11` → Free | **`R11` Parquet / `COMPLETE(11)`** | Cache populates `R11` with `entry_scoped_stamp=S11` |
| 3 | Resumes Step 1: acquires `_dataset_quality_locks[k]`, checks `max_overlapping_fence_seq = 11 > 10` → **ABORTS BEFORE `os.replace`!** | Done | Held by `R10` → Free | **`R11` Parquet / `COMPLETE(11)`** *(untouched!)* | 1A cache hit checks `pre == S11 == post` → serves coherent `R11` |
| 4 | Process restarts | — | — | **`R11` Parquet / `COMPLETE(11)`** | Coherent `R11` bytes match `COMPLETE(11)` |

*(Cutoff-zero `0→0` and same-key out-of-cutoff in-flight/completed controls from r4 Trace 2C remain preserved unchanged.)*

---

### Discriminating Trace R5-3 (`Finding 3`) — `W = 8` Schedule With Held Forming Worker + Saturated Non-Agent Cohort + Interactive + Feed Write
| Step | Active Workers (`W = 8`: `P3≤1, P2≤4, P1≤2, P0≥1`) | Incoming Work | Arbiter Action | Hard `5.0s` Shutdown Deadline |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `P3`: `W_f1` held at barrier (`1/1`); `P2`: `W_bg1..4` held (`4/4`); `P1`: `0/2`; `P0`: `0` (3 threads free) | 5th `P2` background task arrives; 2nd `P3` forming task arrives | Both queued in their class queues (`P2` capped at `4`, `P3` capped at `1`) — **cannot** consume the remaining 3 threads | — |
| 2 | Same (`5/8` threads active) | 2 `P1` Interactive/Close requests + 1 `P0` Feed/SQLite persist arrive | All 3 dispatch **immediately** onto the 3 available threads (`P1: 2/2`, `P0: 1/1`; `8/8` active); next `P0` preempts queued `P2`/`P3` when any slot frees | — |
| 3 | Shutdown begins (`_draining=True`); `W_f1` remains non-cooperative | Queued `P2`/`P3` waiters canceled (`0` leaked); `asyncio.wait(active, timeout=5.0)` runs | At `t = 5.0s`, `W_f1` still in `pending` → retains `P3` slot & ownership; returns **`DRAIN_TIMEOUT_ACTIVE_WORKERS(remaining=["W_f1:P3"])`** | Unsafe restart blocked until `W_f1` genuinely exits |

---

### Discriminating Trace R5-4 (`Finding 4`) — Failed Close + Failed SQLite Fault-Mark + Restart, Timed-Out Owner + Overflow + Global Takeover + Qualified vs Unqualified Gap

#### 4A. Failed Close Where SQLite Fault-Mark Also Fails → Process Restart
| Step | Event | Disk State (`Parquet` / `SQLite` / `pending_close_fence.json`) | Reader / Scanner Verdict |
| :---: | :--- | :--- | :--- |
| 1 | Coincident `1m@18:14` + `15m@18:00` close fails persist; fallback SQLite `CORRUPTED` write **also fails** | Partial/missing Parquet; SQLite unchanged; **sidecar `data/pending_close_fence.json` atomically written & fsynced** with both intervals | `storage_unhealthy=True` → fail-closed (`DataQualityError`, alerts off) |
| 2 | Process crashes & restarts before repair | Startup barrier reads `data/pending_close_fence.json` **before** opening `/api/agent/*` or Scanner | Both intervals held **fail-closed** (even under `STRICT_STAT_BYPASS=true`) → startup commits SQLite `CORRUPTED` & triggers recovery → sidecar deleted only after SQLite durably records `CORRUPTED` or heals |

#### 4B. Timed-Out Owner (`DRAINING_OLD`), Bounded Overflow, Global Takeover & Qualified vs Unqualified Gap Resolution
| Step | Event | `MES` `(mode, display, active_gen, retired_gen)` | `MNQ` | Persistence & Publication Authority |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `MES` drain times out at `t+5s` while `P1(gen=1)` runs | `(DRAINING_OLD, DEGRADED, 2, 0)` | `(LIVE, LIVE)` | Live ingest/persist for `MES` **BLOCKED**; `P1` cannot watermark/broadcast; `MNQ` runs normally |
| 2 | `MES.recovery_queue` hits maxsize (overflow) | `(DRAINING_OLD, DEGRADED, 2, 0)` | `(LIVE, LIVE)` | Overflow commits append-only SQLite `CORRUPTED` (allowed in `DRAINING_OLD`), records overflow interval in `affected_intervals`; **no Parquet/`COMPLETE` write** |
| 3 | `P1(gen=1)` exits at `t+6.2s` | `(RECOVERY_OWNED, RECOVERING, 2, 1)` | `(LIVE, LIVE)` | `retired_gen` advances to `1 == active_gen - 1` → `gen=2` becomes **sole authorized writer** for `MES` REST repair & replay |
| 4 | Repair results for two intervals in `affected_intervals`:<br>• `[18:00, 18:20)` = **qualified non-blocking `PROVIDER_GAP`** (verified >15m zero-trade `1m` span per `live_feed_service.py:2887-2917`)<br>• `[18:20, 18:21)` = **ordinary unresolved `INCOMPLETE` gap** | Stays `(RECOVERY_OWNED / DEGRADED, 2, 1)` | `(LIVE, LIVE)` | `[18:00, 18:20)` passes qualified non-blocking check; **`[18:20, 18:21)` fails coverage check → `MES` REMAINS FENCED** (cannot mark `LIVE` until `[18:20, 18:21)` reaches `COMPLETE`) |
| 5 | Global hub disconnect arrives before `MES` finishes | Global `G: 1 → 2`, both `MES` & `MNQ` enter `DRAINING_OLD` (`DISCONNECTED`) | Fenced (`DISCONNECTED`) | `MES` `gen=2` recovery canceled & drained; `MNQ` persist workers drained; global recovery starts only after all old workers retire |
