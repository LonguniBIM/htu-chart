# Focused Patch & Corrected Traces (Findings 3 & 4 Only) — Supplemental Round 6 (`TP-20261210-04`)

> **Authorization:** Owner-authorized single read-only supplemental review limited strictly to the 2 remaining blockers from Round 5: **Finding 3 (Executor)** and **Finding 4 (Recovery)**. Round 3 Finding 1 (checkpoint sequencing) and Finding 2 (publication ownership & cache validity) are already `RESOLVED_AT_DESIGN_STAGE`.
> **Overlay Stack:** Applied cleanly on top of `v4` (`f237a43bd5963ff08ff4c3396d1720fd8f068153a46093dacd0ec94ec0a756ab`) + `r4` (`943d9b40a0243562d49fe56b0963a4f04a2897a4b307c60242d9670bd3da41d6`) + `r5` (`fae8431639d23f4dc91a6cb1574335c8e0514acf9c4723683bf39bbafd487f4d`), taking precedence strictly for Findings 3 and 4. All prior files remain untouched.
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (verified unchanged in `backend/`, `frontend/`, tracked feature docs, statecharts, and `AGENTS.md` at current `main` HEAD `1804b203e1b3d43f72120736883bce2790d59b15`).
> **Preserved Directions:** Optional `VAL-WIN-PARQUET` / `VAL-EXEC-POOL` toggles OFF by default; two-layer per-contract health under global transport authority; 2 packets / 4 checkpoints (`1A → 1B → 2A → 2B`); all closed Finding 1 & Finding 2 rules intact.
> **Authority Scope:** Read-only design patch only. Zero production code, database, or runtime changes performed.

---

## 1. Surgical Patch Delta (Strictly Findings 3 and 4)

### Patch R6-3 — Universal Executor Slot Formula (`W = 8, 9, >= 10`), Bounded `P0`/`P1` Progress & Originating-Work Priority Inheritance (`Finding 3`: `DR-003`)
*Replaces r5 Patch R5-3 lines 42–55.*

1. **Closed-Form Total Slot Allocation Valid for EVERY Supported `W >= 8` (`W = max(8, min(32, (os.cpu_count() or 2) + 4))`):**
   - Route all managed `to_thread` offloads through `_SharedExecutorArbiter` using exact per-class concurrency caps:

   | Pool Size `W` | `P3_max` (Forming MTF) | `P1_max` (Interactive/Close/Replay) | `P2_max` (Background/Other) | Lower-Priority Sum (`P1+P2+P3`) | Guaranteed `P0` Headroom (`W - (P1+P2+P3)`) | `P0_max` (Feed/SQLite Cap) |
   | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
   | **`W = 8`** | `1` | `2` | `3` | `6` | **`2` threads** | `7` (`W - 1`) |
   | **`W = 9`** | `1` | `2` | `4` | `7` | **`2` threads** | `8` (`W - 1`) |
   | **`W >= 10`** *(e.g. 10, 12, ...)* | `2` | `3` | `W - 7` *(e.g. 3 at 10, 5 at 12)* | `W - 2` | **`2` threads** | `W - 1` |

   - **Universal Invariant:** For **every** `W >= 8`, `P1_max + P2_max + P3_max == W - 2`, guaranteeing **`2` threads strictly unclaimable by `P1/P2/P3`** for arriving `P0` work, AND `P0_max == W - 1`, guaranteeing `P0` can never monopolize all `W` threads.
2. **Bounded Progress & Overload Policy Under `P0` Backlog:**
   - **Queue Limits:** `P3_queued <= 4`, `P2_queued <= 16`, `P1_queued <= 8` (overflow fails fast with HTTP `503`), `P0` queued FIFO bounded by feed queues.
   - **Weighted Release Anti-Starvation (`3:1`):** When a worker thread frees and both `P0` and `P1` have waiting tasks, dispatch `P0` first up to **3 consecutive releases**, then yield **1 release to waiting `P1`** (whenever `P1_active == 0`), preventing continuous `P0` from indefinitely starving `P1`.
   - **Explicit Bounded Wait / Failure:** Every queued `P1` task has a finite admission wait deadline (`AGENT_INTERACTIVE_WAIT_TIMEOUT_SEC = 5.0s`); if exceeded under extreme sustained `P0` saturation, `P1` returns typed HTTP `503` (bounded failure, never silent hang). If `P0` itself saturates all `P0_max = W - 1` slots, additional `P0` tasks queue FIFO ahead of `P2`/`P3` (with `3:1` yield to `P1`).
3. **Originating-Work Priority Inheritance for Nested Offloads (`context_service.py:2947`):**
   - Bind `_CURRENT_OFFLOAD_CLASS: ContextVar[PriorityClass]` at entry (`P0` for `LiveFeedService`, `P1` for Interactive/Close/Replay, `P2` for Background, `P3` for Forming MTF).
   - **No Privilege Escalation:** Any nested storage/SQLite/Parquet offload inherits `effective_class = max_numeric_priority(caller_class, op_default_class)` (where `P0=0 < P1=1 < P2=2 < P3=3`). Thus a forming-originated quality/coverage write from `context_service.py:2947` runs at **`P3`** (counted against `P3_max` & `P3_queued`), **never** inheriting `P0` capacity.
4. **Tracked Worker Shutdown Semantics:** Unchanged from r5 (`_running_workers` retains class slot until genuine thread exit; `asyncio.wait(..., timeout=5.0)` returns `DRAIN_TIMEOUT_ACTIVE_WORKERS` listing remaining `worker_id:class` on deadline without detaching ownership; performance percentiles remain implementation-gate tests with optional toggles OFF).

---

### Patch R6-4 — Pre-Mutation Durable Close Intent, Serialized Mergeable Journal, Exact Writer-Set Retirement & Pinned Age-Based Gap Rule (`Finding 4`: `DR-004`, `DR-005`)
*Replaces r5 Patch R5-4 lines 62–81.*

1. **Write-Ahead Durable Intent BEFORE First Mutation + Clean-Shutdown Sentinel (Eliminating the Unrecorded-Crash Window):**
   - Maintain a serialized, mergeable journal **`data/close_intent_journal.json`** protected by a dedicated mutex `_journal_lock` (every mutation does atomic read-merge-write-fsync-`os.replace` under `_journal_lock`, keyed by unique `entry_id = f"{contract_id}|{int(live_mode)}|{tf}|{bar_start}|{bar_end}|{global_gen}:{contract_gen}"`):
     - **Step 0 (Write-Ahead Intent — BEFORE First Parquet Write or Overflow Disposition):** Before `LiveFeedService` executes `ParquetStore.upsert_bars` for a closed-bar batch (or immediately when `recovery_queue` overflows before dropping ticks), acquire `_journal_lock` and durably persist all `entry_id`s of the batch into `close_intent_journal.json` (merge-union with any existing entries!).
     - **If BOTH SQLite AND Journal Write Fail:** **ABORT before mutating Parquet** (zero partial bytes written!), set `storage_unhealthy = True` (fail-closed refusal on `/api/agent/*` and Scanner alerts), and do **not** write the clean-shutdown sentinel.
     - **Selective Retirement (Safe Under Concurrent Writers):** When `entry_id_A` finishes durable persistence + watermark (or recovery resolves `entry_id_A`), acquire `_journal_lock`, remove **only `entry_id_A`** from the map (preserving any concurrent `entry_id_B`!), and write back the merged remainder atomically. Delete the file only when the map becomes `{}`.
   - **Clean-Shutdown Sentinel (`data/clean_shutdown.marker`):**
     - Removed at startup before live ingest starts; written atomically **only** on clean quiesced shutdown (`0` active workers, `0` journal entries).
     - **Mandatory Startup Admission Barrier (`main.py` lifespan, BEFORE serving `/api/agent/*` or Scanner — including `AGENT_CACHE_STRICT_STAT_BYPASS=true`):**
       - If `close_intent_journal.json` is non-empty **OR** `clean_shutdown.marker` is absent (uncertain prior crash): hold all journaled ranges (and on dirty exit without journal, all active contracts' watermark-to-disk tail intervals) **fail-closed** (`DataQualityError`, Scanner alerts disabled) until startup commits durable SQLite `CORRUPTED` markers and reconciliation resolves them.
2. **Exact Active-Writer-Set Retirement Across Skipped Empty Generations & Global Takeover:**
   - Retain `write_owner_mode ∈ {"LIVE", "DRAINING_OLD", "RECOVERY_OWNED"}`.
   - Replace scalar `retired_gen == active_owner_gen - 1` with an **explicit tracked writer set** `c_state.active_writers: dict[tuple[int, int], set[str]]` mapping `(global_gen, contract_gen) -> set[worker_id]`:
     - Every persist, replay, or repair worker registers its unique `worker_id` under `(g_gen, c_gen)` before starting and removes **only its own `worker_id`** on genuine exit.
     - **Exact Transition Predicate (`DRAINING_OLD` → `RECOVERY_OWNED`) for owner `(cur_g, cur_c)`:**
       ```python
       all_prior_writers_exited = all(
           len(wids) == 0
           for (g_gen, c_gen), wids in c_state.active_writers.items()
           if (g_gen, c_gen) < (cur_g, cur_c)
       )
       ```
     - An exit callback for 1 worker never retires a generation with another still-running writer; a skipped empty generation (e.g., `gen 2` with `0` workers) trivially has `len == 0` while still waiting for any active `gen 1` worker!
     - Authorized append-only `CORRUPTED` quarantine on overflow (allowed during `DRAINING_OLD`) atomically records its affected interval into **both** `close_intent_journal.json` (via `_journal_lock`) and `c_state.affected_intervals`.
3. **Executable Pinned Non-Blocking Gap Predicate (`live_feed_service.py:140-158, 2887-2917, 3307-3415`):**
   - Transitioning `RECOVERY_OWNED → LIVE` requires: (a) `all_prior_writers_exited == True`, AND (b) every `(start_ts, end_ts)` in `c_state.affected_intervals[tf]` has **zero overlapping `CORRUPTED` / quarantined rows** AND is covered by either:
     1. **`COMPLETE`**, **OR**
     2. **Pinned `_persisted_non_blocking_1m_spans` predicate (`live_feed_service.py:140-158`):** for `1m`, `iv.status == "PROVIDER_GAP"` AND `not iv.truncated` AND **`iv.end_ts <= closed_1m_end - _RECENT_1M_GAP_BLOCK_WINDOW_SEC`** (`_RECENT_1M_GAP_BLOCK_WINDOW_SEC = 900s`, i.e., **age relative to `closed_1m_end`**, NOT span duration!); and for derived HTF, the pinned derived-TF non-blocking rule (`2887-2917, 3307-3415`).
   - Any recent `PROVIDER_GAP` (`end_ts > closed_1m_end - 900s`, regardless of duration!), any truncated `PROVIDER_GAP`, any `INCOMPLETE` gap, or any `CORRUPTED` interval **remains fenced**.

---

## 2. Corrected Discriminating Traces (Findings 3 and 4)

### Trace R6-3 (`Finding 3`) — Universal Pool Sizes (`W=9`, `W=10`), `P0` Backlog vs `P1` Wait & Forming-Originated Quality Write
| Scenario | Pool & Occupancy | Incoming Work | Exact Arbiter Outcome |
| :--- | :--- | :--- | :--- |
| **3A. `W = 9` saturated lower tiers** | `P3=1/1`, `P1=2/2`, `P2=4/4` (`7/9` active; `2` threads unclaimable by `P1–P3`) | Arriving `P0` Feed/SQLite persist | Dispatches **immediately** onto 1 of the 2 reserved `P0` threads (`8/9` active). |
| **3B. `W = 10` saturated lower tiers** | `P3=2/2`, `P1=3/3`, `P2=3/3` (`8/10` active; `2` threads unclaimable by `P1–P3`) | 2 arriving `P0` Feed/SQLite persists | Both dispatch **immediately** (`10/10` active). |
| **3C. Continuous `P0` backlog while `P1` waits (`W = 8`)** | `P0=7/7` (`P0_max = W-1`), `P2=1/3` (`8/8` active); `P0` queue has 5 items, `P1` queue has 1 Interactive request (`P1_active=0`) | Worker threads complete sequentially | First 3 releases go to `P0`; on the 4th release (`3:1` anti-starvation yield while `P1_active==0`), waiting **`P1` dispatches** (bounded wait; if `> 5.0s` under extreme hang, `P1` returns typed `503`). |
| **3D. Forming-originated SQLite quality write (`context_service.py:2947`)** | Caller context `_CURRENT_OFFLOAD_CLASS = P3` (`P3=1/1` active) | Indicator eval invokes nested SQLite coverage/quarantine offload | Inherits `max(P3, P0) = P3` → **cannot escalate to `P0`**; bounded by `P3_max` & `P3_queued` (optional toggles remain OFF). |

---

### Trace R6-4A (`Finding 4`) — Write-Ahead Close Intent, Crash Before Sidecar/Parquet, Failed Sidecar & Concurrent Journal Entries
| Scenario | Sequence | Disk State on Crash / Restart | Startup Admission Verdict |
| :--- | :--- | :--- | :--- |
| **4A-1. Crash between partial Parquet & SQLite** | Step 0 writes `entry_A` to `close_intent_journal.json` (fsynced) **BEFORE** Parquet `upsert_bars`. Parquet writes; process crashes before SQLite watermark. | `close_intent_journal.json` contains `entry_A`; `clean_shutdown.marker` absent. | Startup barrier sees `entry_A` → holds `entry_A` **fail-closed** (`DataQualityError`, Scanner off, incl. `STRICT_STAT_BYPASS=true`) until reconciled. |
| **4A-2. Crash before Step 0 completes OR Step 0 journal write fails** | `close_intent_journal.json` write fails (and SQLite fails) → **Parquet `upsert_bars` is ABORTED** (`0` partial bytes written). Process crashes. | `clean_shutdown.marker` absent (dirty exit); zero partial Parquet bytes. | Startup barrier sees missing `clean_shutdown.marker` → holds recent unconfirmed watermark-to-disk tail **fail-closed** until startup reconciliation verifies coverage. |
| **4A-3. Concurrent journal entries + selective retirement** | Writer 1 merges `entry_A` under `_journal_lock`; Writer 2 merges `entry_B` under `_journal_lock` → journal holds `{entry_A, entry_B}`. Writer 1 finishes and retires **only `entry_A`** under `_journal_lock`. | Journal atomically written with `{entry_B}` (not deleted, `entry_B` never lost). | `entry_B` remains durably fenced until its own resolution. |

---

### Trace R6-4B (`Finding 4`) — Compound Writer Retirement (2 Active `gen 1` Workers + Skipped Empty `gen 2` + Overflow + Global Takeover) & Pinned Age-Based `PROVIDER_GAP`
| Step | Event | `MES` `active_writers` | `MES` `(mode, cur_owner)` | Verdict / Authority |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `MES` stale bumps `(G=1, cG=2)` while **two** `gen 1` workers `{W1a, W1b}` are active | `{(1,1): {W1a, W1b}}` | `(DRAINING_OLD, (1,2))` | `W1a` exits → `{(1,1): {W1b}}` still non-empty → stays `DRAINING_OLD` (no `(1,2)` repair starts early!). |
| 2 | `MES.recovery_queue` overflows during drain | `{(1,1): {W1b}}` | `(DRAINING_OLD, (1,2))` | Overflow records durable `CORRUPTED` + merges interval into `close_intent_journal.json` & `affected_intervals` (append-only, no Parquet/`COMPLETE`). |
| 3 | **Global takeover** bumps `(G=2, cG=3)` — `gen (1,2)` never started any worker (skipped empty!) | `{(1,1): {W1b}, (1,2): {}}` | `(DRAINING_OLD, (2,3))` | `all_prior_writers_exited` checks `(1,1)` (`{W1b}` non-empty) → **still waits for `W1b`** despite empty skipped `(1,2)`! |
| 4 | `W1b` finally exits & aborts before watermark/broadcast | `{(1,1): {}, (1,2): {}}` | **`(RECOVERY_OWNED, (2,3))`** | `all_prior_writers_exited == True` → `(2,3)` becomes sole authorized writer for repair. |
| 5 | Repair horizon `closed_1m_end = 19:00:00 ET` (`recent_cutoff = 18:45:00 ET`, `_RECENT_1M_GAP_BLOCK_WINDOW_SEC = 900s`):<br>• Interval X: **old short `PROVIDER_GAP` `[18:20, 18:21)`** (`end=18:21 <= 18:45`, `truncated=False`, `0` `CORRUPTED`)<br>• Interval Y: **recent long `PROVIDER_GAP` `[18:35, 18:55)`** (`end=18:55 > 18:45`, duration 20m) | `{}` | Stays **`RECOVERY_OWNED`** (fenced!) | Interval X **QUALIFIES** under `_persisted_non_blocking_1m_spans`; Interval Y **FAILS** (`18:55 > 18:45` despite 20m duration) → `MES` **remains fenced** until Interval Y is resolved! |
