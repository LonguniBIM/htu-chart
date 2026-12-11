# Technical Spec & Implementation Plan (CANDIDATE v4): `TM Table: On` Live Feed Stability

> **Status:** `CANDIDATE v4 — READY FOR FINAL DESIGN REVIEW ROUND 3 OF 3 (TP-20261210-04)`
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (`backend/` and `frontend/` verified identical at current `main` HEAD `1a74f212995a6e52c3aa7438cfc16cdb9b5f9378`; commits `b9b8c67` and `1a74f21` touch only `harness/` and `.agents/`).
> **Supersedes (Upon Approval):** `candidate-v3.md` (`bf87504d61a020e2012ca6d2cff1d6083aa6f816bf7667684dfcd0b48d2e2301`), `candidate-v2.md` (`a9178426d78740d67559f671dfca9d509ff27e487038382ea6d322c0f7800841`), and original `09-tm-table-feed-stability-plan.md` (`14749a614fdd1f8717f97580ddfe1b8d8fcdbbe0046e8641053ce80924f0c742`) — all preserved untouched.
> **Round 2 Dispositions & Amended Traces:** [09-tm-table-feed-stability-round-2-response.md](./09-tm-table-feed-stability-round-2-response.md) (`R2-A` through `R2-E`, closing `DR-001` through `DR-006`).
> **Authority Boundary:** Read-only design candidate only. Zero production code, database, or runtime changes performed.

---

## 1. Confirmed Directions, Checkpoint Dependency Order & Invariants

### 1.1 Owner-Confirmed Directions (Recorded 2026-12-10 in `TP-20261210-04`)
1. **`DR-003` Optional Toggles Off by Default:** `PARQUET_LOCK_FREE_READS=false` and `AGENT_DEDICATED_COMPUTE_EXECUTOR=false` remain disabled unless their respective pre-enablement validation gates (`VAL-WIN-PARQUET`, `VAL-EXEC-POOL`) pass. Core Packet 1B qualifies independently with both toggles off.
2. **`DR-005` Two-Layer Health Model:** Scanner alerts, SignalR tick ingest, watchdog maintenance, and `ChartPane` rendering consume per-contract health governed by global transport/hub authority.
3. **Retained Choices:** Dedicated `GET /api/agent/indicators/mtf-table`; nominal `2.5s` starting cadence (`24 req/pane/min` ceiling for no-intrabar panes); two external S-L-P packets with 4 independently qualifiable checkpoints (`1A → 1B → 2A → 2B`); WebSocket table push deferred.

### 1.2 Checkpoint Dependency Table (`R2-A`, `DR-006`)
| Checkpoint | Produces | Depends On | Independently Qualifiable? |
| :--- | :--- | :--- | :---: |
| **Packet 1A** | `_StoragePublicationCoordinator` minimal seam (`boot_id`, `in_flight_writes`, per-dataset `version`, `next_linearization_seq`, `forming_rev`), `GET /api/agent/indicators/mtf-table`, unified frontend arbiter + `table_snapshot_token`, two-lane admission & active ASGI disconnect watcher. | Baseline `1a74f21` (`f4a09d8` product code) only | **YES** (zero dependency on 1B) |
| **Packet 1B (Core)** | BT7H live loader `end_ts = q_end - 1` alignment, cutoff-aware `_DatasetVersionTracker` cache keys for BT7H & MTF (using 1A coordinator), fail-closed multi-store commit ordering. *(Both optional toggles OFF.)* | Packet 1A | **YES** (toggles OFF) |
| **Packet 1B (Optional Toggles)** | `VAL-WIN-PARQUET` (`PARQUET_LOCK_FREE_READS`) and `VAL-EXEC-POOL` (`AGENT_DEDICATED_COMPUTE_EXECUTOR`). | Packet 1B (Core) | **YES** (individually gated) |
| **Packet 2A** | `BarAggregator` unified raw-clock deadline, `_pending_future_bars` positive-skew buffer, and `LiveFeedService` `_pending_close_ack` durable-persist outward hold. | Packet 1B (Core) | **YES** |
| **Packet 2B** | Cross-channel `(boot_id, status_seq)` health snapshots, two-layer ingest/alert/watchdog routing, per-contract persist workers, and drain-before-takeover recovery fence. | Packet 2A | **YES** |

### 1.3 Non-Negotiable Invariants
`SEC-001` (Hard Read-Only Prop Firm), `SEC-002` (Zero-Secret-in-Browser), `F08` (Replay Cursor Isolation), `R04` (Fail-Closed Corrupted Coverage), `R05` (CME Globex 18:00 `America/New_York` Calendar), `ARCH-001..006` (timeframe-agnostic `storage/`, pure `engine/`, untouched `../lightweight-charts/`).

---

## 2. Detailed Specification (Candidate v4)

### 2.1 Pillar 1 — Minimal Publication Seam, Linearizable Freshness Token & Unified Arbiter (`R2-A`: `DR-001`, `DR-003`)

#### Backend Contract (`routes_agent.py`, `context_service.py`)
- **Route:** `GET /api/agent/indicators/mtf-table?workspace_id=default&pane_id=<id>` (reusing `require_session`, `_require_agent_enabled`, `_translate_agent_error`, and optimistic workspace lock validation).
- **Linearizable Coherent Capture & `table_snapshot_token` (Closing the `(epoch 12, forming 5)` Witness):**
  - Both `GET /api/agent/indicators` and `GET /api/agent/indicators/mtf-table` capture and validate **the entire relevant dependency vector** atomically:
    1. **Pre-capture:** Under `_StoragePublicationCoordinator` + `open_bar_provider`, capture `pre_storage = coordinator.capture_scoped_stamp(relevant_keys_with_cutoffs)` (returns `None` if any relevant key has `in_flight_writes > 0`) AND `pre_forming_bars, pre_forming_rev = open_bar_provider.capture_forming_snapshot(contract_id, live_mode)` (immutable bar copies + monotonic per-contract `forming_rev`, incremented on every open-bar tick update, bar rollover, reset, mode change, or reconnect).
    2. **Compute / Cache Hit:** Evaluate (or read cache) using `pre_storage` and `pre_forming_bars` under one causal clock/cutoff.
    3. **Post-verify & Linearize:** Under coordinator's short O(1) lock, verify `post_storage == pre_storage` AND `open_bar_provider.get_forming_rev(contract_id, live_mode) == pre_forming_rev` (and for BT7H, `next_corrupted_start_ts` clock check). **Only if both match** does the lock atomically assign `snapshot_order_id = coordinator.next_linearization_seq()`!
    4. **Result:** Every accepted snapshot (from either route, cache hit or cache miss) has a single linearization point `T_lin` ordered strictly by `table_snapshot_token = { "boot_id": <uuid>, "context_revision": <int>, "snapshot_order_id": <int> }`. Mixed snapshots like `(epoch 12, forming 5)` cannot pass post-verify and can never receive a higher `snapshot_order_id` than a newer coherent snapshot.
  - **Response Status Semantics:** `status_by_indicator_id[id] ∈ {"ok", "corrupted", "unavailable"}` (with `[]` + `"ok"` = legitimate empty table; `"corrupted"|"unavailable"` = explicit `R04` stale/unavailable UI state); HTTP `503` = overload (`capacity_stale` UI flag, never presented as current); HTTP `409` = `RevisionConflictError`.
- **Two-Lane Bounded Admission, Executor Headroom & Active ASGI Disconnect (`DR-003`):**
  - **Lane 1 (Interactive / Bar-Close / Replay):** `AGENT_INTERACTIVE_MAX_CONCURRENT = 4`, `AGENT_INTERACTIVE_MAX_QUEUED = 8`. Priority is server-derived: `GET /api/agent/indicators` without `?trigger=forming` (interactive, bar-close, replay) routes to Lane 1; `GET /api/agent/indicators/mtf-table` and mixed-pane `GET /api/agent/indicators?trigger=forming` route to Lane 2.
  - **Lane 2 (Forming):** `AGENT_FORMING_MAX_CONCURRENT = 2`, `AGENT_FORMING_MAX_QUEUED = 4`, with per-key single-flight waiter sets. Overflow fails fast with HTTP `503`.
  - **Shared Default Executor Headroom (Core Guarantee Without Separate Pool):** Lane 2 never dispatches more than `AGENT_FORMING_MAX_CONCURRENT` (`<= 2`) concurrent worker calls into Python's `default_executor` (size `min(32, cpu_count + 4)`), leaving `>= 80%` of executor threads permanently available for `LiveFeedService`, `SqliteStore`, and Lane 1 work.
  - **Active ASGI Disconnect & Shutdown Drain:** Each handler pairs its compute awaitable with an `asyncio.Task` watching `request.receive()` for `http.disconnect`. Disconnect immediately removes the request's waiter; queued items with `0` waiters cancel before dispatch; running worker threads continue counting against concurrency until exit and are tracked for lifespan shutdown (`asyncio.wait_for(drain_all(), timeout=5.0)`, rejecting new work with `503` during shutdown and logging/failing fixture tests on any timeout leak).

#### Frontend Unified Per-Pane Arbiter (`client.ts`, `agentStore.ts`, `ChartPane.tsx`)
- Single per-pane arbiter owns the trailing timer (`2500ms`), `AbortController`, request sequence `requestDispatchSeq`, and applied fences:
  - **Full-Payload vs Table-Field Separation & Replay Eligibility (`F08`):**
    - **Replay Mode (`playbackMode === "replay"` or `replayCursorTime !== null`):** Live transport health (`effectiveContractState`) is **never** applied to replay requests! Full/interactive GETs in replay mode apply both series and replay-causal `outputs.tables` (validated against `replay_cutoff_utc` via `filterAgentOutputsByReplayCursor`) even when the live feed is `DEGRADED` or `DISCONNECTED`.
    - **Live Mode:** Visibility (`trendMagicTableVisible`) and `effectiveContractState === "LIVE"` gate **only** `forming_tick` scheduling/dispatch and forming table patches; full/interactive GETs remain usable for series/zones/primitives when hidden or `DEGRADED`.
  - **Terminal Error Fence:** Every terminal response (`200`, `503`, `409`, `DataQualityError`, network error) checks `(sessionEpoch, scopeKey, mtfDemandGen, boot_id, context_revision, requestDispatchSeq)`. A late `503` or `409` whose `requestDispatchSeq < lastAppliedTableDispatchSeq` (or stale scope/demand) is **discarded** and cannot mark a newer table `capacity_stale` or schedule hydration.
  - **Token Ordering & Bounded Fallback:** Table fields apply iff `boot_id` matches active server boot (or adopts new `boot_id` on reconnect/restart) AND `(context_revision, snapshot_order_id) > lastAppliedTableToken[paneId]` (reset on scope change, pane reopen, or reconnect). Table-only patches preserve series/zones/primitives object identity. At most 1 bounded full-hydration fallback per `(scopeKey, targetRevision)`, eligibility-checked immediately before dispatch.

---

### 2.2 Pillar 2 — Fail-Closed Multi-Store Publication & Scoped Cache Validation (`R2-B`: `DR-002`)

#### Exact Loader Horizon & Scoped Stamp
- **BT7H Live Loader Alignment:** `_closed_405m_quality_bounds` uses `q_end = latest_closed_bucket_end_utc(now_utc, "405m", root_symbol=root_symbol)`. Bound `_read_bars_paginated_bounded` with `end_ts = q_end - 1` when `effective_cursor is None` so pagination (`hit_ceiling`) never depends on bars `>= q_end`.
- **Scoped Validation Stamp (Zero Unrelated-Write Starvation):** `coordinator.capture_scoped_stamp(relevant_keys_with_cutoffs)` returns `None` if any `key` in `relevant_keys` has `in_flight_writes > 0`; otherwise returns `tuple((key, tracker.version_before(cutoff) or tracker.version) for key, cutoff in relevant_keys_with_cutoffs)`.
  - **Unrelated contracts** (e.g., `MNQ` writing while `MES` evaluates) and **out-of-cutoff `1m` appends** (`min_ts >= q_end`) do **not** alter `scoped_stamp` — eliminating spurious retries while preserving exact invalidation on every relevant write.
  - Both **warm cache hits** and **cache misses** execute the same pre-capture / post-verify + `next_corrupted_start_ts` + `forming_rev` linearizable check (§2.1). Exhausting `max_attempts = 3` fails closed (`ServiceUnavailable` / `DataQualityError`; never returns an unproven uncached snapshot).

#### Fail-Closed Multi-Store Commit Ordering (Closing Partial-Pair Failure & Restart)
- **Single-Store Parquet Write (`upsert_bars`):** `begin_write(key)` → `_atomic_replace_with_retry(tmp, target)` → `finally: end_write(key, committed=replace_ok, min_ts)` **before** `upsert_dataset_metadata`. A subsequent metadata-only failure cannot hide a committed Parquet file or compromise `R04` quality.
- **Single-Store SQLite Coverage Write (`record_coverage`, `quarantine_bar`, `clear_provider_gap_intervals`, splits):** `begin_write(key)` → SQLite `COMMIT` under `self._lock` → `finally: end_write(key, committed=commit_ok, min_ts=earliest_touched_ts)` (for splits, `earliest_touched_ts` = leftmost affected interval start).
- **Multi-Store Quarantine / Corruption Pair (Fail-Closed Order: SQLite FIRST):**
  1. Commit SQLite `CORRUPTED` / quarantine row **first** (with `begin_write` / `end_write`).
  2. Perform any secondary Parquet action second.
  - *Crash/rollback safety:* If step 2 fails or the process crashes after step 1, SQLite already durably records `CORRUPTED` → readers remain strictly fail-closed across retries and restarts!
- **Multi-Store Repair / Backfill / Heal Pair (Fail-Closed Order: Parquet FIRST, SQLite `COMPLETE` SECOND):**
  1. Commit repaired Parquet bars **first** (`begin_write` → `os.replace` → `end_write`).
  2. Commit SQLite `COMPLETE` / `clear_provider_gap_intervals` **second** (`begin_write` → `COMMIT` → `end_write`).
  - *Crash/rollback safety:* If step 2 fails or the process crashes after step 1, SQLite still durably records `CORRUPTED` / unhealed gap → readers remain strictly fail-closed on disk and after restart until recovery retries step 2 and commits `COMPLETE`!
- **External Maintenance Policy:** External file restore or DB maintenance is **offline-only** (backend stopped). `AGENT_CACHE_STRICT_STAT_BYPASS=true` is a rollback/debug switch using the same fail-closed SQLite-first/Parquet-first disk state, not a live multi-writer protocol.

---

### 2.3 Pillar 3 — Optional Storage & Compute Toggles (Disabled by Default, `R2-E`: `DR-003`)
- **`PARQUET_LOCK_FREE_READS=false` (default):** Core 1B runs serialized `ParquetStore` reads. Enable **only** if `VAL-WIN-PARQUET` passes the single authoritative rule in §3.
- **`AGENT_DEDICATED_COMPUTE_EXECUTOR=false` (default):** Core 1B runs on `default_executor` protected by §2.1 headroom bounds. Enable **only** if `VAL-EXEC-POOL` passes the single authoritative rule in §3.

---

### 2.4 Pillar 4 — Deadline-Safe Close Delivery & Cross-Channel Atomic Takeover (`R2-C`, `R2-D`)

#### 2.4.1 Positive-Skew-Safe Grace & Durable-Persist Outward Hold (`bar_aggregator.py`, `live_feed_service.py` — `R2-C`: `DR-004`)
- **Single Raw-Wall-Clock Deadline (Using `session_calendar.bucket_bounds`):**
  - When `late_tick_grace_sec > 0`, `LiveFeedService` passes **unshifted `now_utc = now_ts`** to both `process_tick` and `flush_closed_bars`.
  - Deadline for any bucket `b` is `deadline(b) = bucket_bounds(b.time, tf, root_symbol=eff_root)[1] + self._late_tick_grace_sec` (right-exclusive `bar_end`, closing at `now_utc >= deadline(b)`).
  - Rollback (`late_tick_grace_sec = 0`) preserves legacy `now_ts - bar_close_flush_grace_sec` watchdog behavior.
- **No Early Force on Positive-Skew Future Buckets (`+300s` Tolerance):**
  - Replace the single `_open_bars` successor slot with a bounded per-stream ordered map **`_pending_future_bars: dict[StreamKey, dict[int, _PendingBarState]]`** (max depth `6` buckets, covering the `+300s` `DEFAULT_MAX_FUTURE_SKEW_SEC` window at `1m`).
  - `_drain_due_grace_bars(stream_key, now_utc)` **ONLY** finalizes bars whose `now_utc >= deadline(bar)` (never forces an unexpired grace bar when a positive-skew tick arrives at `wall=61` with `ts=120`!).
  - When `now_utc >= deadline(B_grace)`, finalize all due bars across `_grace_open_bars`, `_open_bars`, and `_pending_future_bars` in **strictly ascending `bar.time` order**, promoting the earliest non-due bucket into `_open_bars` (and advancing `_last_closed_times` monotonically).
- **Per-Stream Durable Close Acknowledgment & Outward Hold (`LiveFeedService`):**
  - `LiveFeedService` maintains `_pending_close_ack: dict[StreamKey, set[int]]` and `_held_successor_open: dict[StreamKey, AggregatedBarEvent]`, coordinated across tick, watchdog, retry, and fast paths:
    1. When `BarAggregator` logically closes `B_prev` (and any coincident HTF closes at the same boundary), `LiveFeedService` adds `B_prev.time` to `_pending_close_ack[stream_key]` and enqueues the coincident batch into `c_state.persist_queue` (persisting contributing timeframes before Scanner/MTF signals per `live_feed_service.py:4937-5004`).
    2. While `_pending_close_ack[stream_key]` is non-empty (or while `B_prev` is in `_grace_open_bars`), all outward WS open updates for `B_next` on that stream are coalesced into `_held_successor_open[stream_key]` — never emitted early via the no-close fast path (`4441-4511`).
    3. Upon **durable persistence success** (including REST override resolution), `LiveFeedService` publishes `B_prev(closed)` to WS / Scanner / MTF, removes `B_prev.time` from `_pending_close_ack[stream_key]`, and—when `_pending_close_ack[stream_key]` becomes empty—publishes `_held_successor_open[stream_key]` (`B_next(open)`) in strict chronological order!
    4. Upon **persist failure / queue overflow**: record `B_prev.time` in `c_state.unhealed_gap_starts` (fail-closed quarantine), drop `_held_successor_open[stream_key]`, clear `_pending_close_ack[stream_key]`, and trigger targeted contract recovery (which emits `resync_required` once healed).

#### 2.4.2 Cross-Channel `(boot_id, status_seq)` Authority & Complete Drained-Work Contract (`R2-D`: `DR-005`)
- **Cross-Channel Status Snapshot (Shared by `GET /api/status` & WS `feed_status`):**
  - Both `routes_status.py:179-180` and `ws_broadcaster.py:580-582` emit complete authoritative snapshots carrying `boot_id` (server startup UUID4), monotonic `status_seq`, `hub_connected`, `global_recovery_active`, `feed_state`, and `contracts[cid] = { state, live_mode, generation, local_overflowed, scanner_ready }`.
  - **Client Merge & Restart Rules (`wsClient.ts`, `agentStore.ts`, `ChartPane.tsx`):**
    1. On WS `connected` or when WS delivers a new `boot_id != activeBootId`, adopt the new `boot_id` and reset `lastStatusSeq = msg.status_seq` (immediately accepting `status_seq = 1` after server restart from `914`).
    2. Discard any delayed REST `/api/status` response whose `boot_id !== activeBootId` when WS is connected on `activeBootId`; for same `boot_id`, apply iff `status_seq > lastStatusSeq`.
    3. Partial/missing messages never clear or weaken `global_recovery_active` or `!hub_connected`; browser WS disconnect immediately enforces `"DISCONNECTED"`.
    4. Effective contract health precedence: `!wsConnected || !hub_connected` → `"DISCONNECTED"`; else `global_recovery_active` → `"RECOVERING"`; else missing/mode-mismatch contract → `"DISCONNECTED"`; else `contracts[cid].state`.
- **Two-Layer Backend Routing (`live_feed_service.py`):**
  - SignalR tick dispatcher (`1832-1850`): global queue iff `self._global_recovery_active`; per-contract bounded `c_state.recovery_queue` (with isolated `c_state.local_overflowed`) iff `c_state.state == "RECOVERING"`; otherwise live ingest for `LIVE`/`DEGRADED` contracts.
  - `is_contract_live_alerts_enabled` (`593-599`), proactive auth/token (`5125-5154`), Scanner refresh (`5199-5225`), and `DEGRADED` watchdog retry (`5186-5197`) all gate on `(hub.is_connected, not global_recovery_active)` + per-contract state (preserving shared `429` REST cooldown).
- **Complete Classification of Drained / Canceled / Partially Committed Work:**
  - Per-contract `c_state.persist_queue` + `c_state.persist_worker_task` carry `(expected_global_gen, expected_contract_gen)`.
  - On targeted recovery for `cid` (or global takeover on hub disconnect / auth refresh / manual resume / stop; ordinary contract removal/mode-switch scopes only to that contract unless hub transport changes):
    1. **Bump Generation First:** Increment `c_state.generation` (or global `self._generation`). New ticks arriving during drain route immediately into `c_state.recovery_queue` (or global `_recovery_queue`).
    2. **Classify & Preserve Queued Closes:** Before clearing `c_state.persist_queue`, record every queued `(tf, bar.time)` into `c_state.unhealed_gap_starts[tf] = min(...)` so REST reconcile covers every dropped queued close.
    3. **Cancel & Bounded Drain Active Persist / Quarantine Workers (`timeout = 5.0s`):** Never infer "no write" from cancellation (since `ParquetStore._run_locked` shields its inner write, `parquet_store.py:219-241`). Record every in-flight `(tf, bar.time)` into `c_state.unhealed_gap_starts[tf]` **before** awaiting drain. During REST reconcile, authoritative REST bars overwrite/confirm any committed-without-watermark bar and heal the interval.
    4. **Drain Timeout:** If drain exceeds `5.0s`, transition affected contract (or global feed) to `DEGRADED` (`last_error="persist_drain_timeout"`) and refuse overlapping recovery writes until drained.

---

## 3. Single Authoritative Gate, Evidence & Rollback Matrix (`R2-E`: `DR-003`, `DR-006`)

All candidate benchmarks and runtime assertions remain **NOT_RUN**; diagnostic numbers (`4.3s` p95, `~955ms` read wait) remain unverified baseline estimates until measured on pinned fixtures.

| Gate / Checkpoint | Type & Owner | Baseline vs Candidate | Cohort & Denominator | Authoritative Pass Criteria | Tie / Failure Rule, Rollback & Advancement Receipt |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Packet 1A** · Seam, Arbiter, MTF Route & Admission | Mandatory Impl Gate · `Packet 1 Peer + Coordinator` | `1a74f21` (`f4a09d8` prod) vs 1A | 4-pane fixture: (a) 4 no-intrabar warm hydrated live, (b) mixed (1 intrabar + 3 no-intrabar), (c) cold/replay/boundary + degraded replay, (d) barrier-held worker + disconnect/503/409 faults. | `DR-001` & core `DR-003` pass; `0` full `/indicators` GET from steady no-intrabar forming ticks; ceiling `<= 24 req/pane/min` at `2.5s`; mixed intrabar pane `<= 24 full GET/min` (0 regression vs baseline); Lane 1 Interactive/Close `p95 < 150 ms` under forming burst + barrier-held forming worker; warm hydrated valid-cache hit `p95 < 30 ms` & `0` Parquet/SQLite reads (cold/replay/boundary reported separately); `0` series/primitive re-apply on table-only patch; disconnect releases waiters & cancels queued work; `0` leaked tasks on shutdown drain. | **Fail:** blocks 1A. **Rollback:** route `forming_tick` to legacy `/indicators` while keeping `DEGRADED` guards & two-lane admission. **Receipt:** exact commit SHA + fixture cohort log + `build_verifier.py` + 2-pass Codex Room + `receipt.py`. |
| **Packet 1B (Core)** · Scoped Cache & Fail-Closed Publication *(toggles OFF)* | Mandatory Impl Gate · `Packet 1 Peer + Coordinator` | 1A vs 1B Core (`lock_free_reads=false`, `dedicated_executor=false`) | Same 4-pane fixture over `:00..:05` minute-close cohort + two-store failure/restart, warm-hit interleave, unrelated-write cohort. | `DR-002` passes; `100%` BT7H hit rate on eligible stable-minute cohort (excl. cold, true mutations, `405m` rollover, replay); `> 99%` eligible warm MTF hits; `0` spurious retries on unrelated writes; 1A warm metrics remain true; `:00..:05` event-loop lag `p95 < 25 ms, max < 80 ms` and SQLite write `max < 20 ms`. | Core 1B **must pass with both optional toggles OFF**. **Fail:** profile & fix Core 1B before Packet 2 (do not mask with unvalidated toggles). **Rollback:** `AGENT_CACHE_STRICT_STAT_BYPASS=true`. **Receipt:** exact SHA + cohort log + repo release gates. |
| **`VAL-WIN-PARQUET`** · `PARQUET_LOCK_FREE_READS` Toggle | Optional Enablement Gate · `Packet 1 Peer + Coordinator` | 1B Core (`false`) vs `true` | Windows NTFS, ~193k-row disposable `1m` Parquet, 200 concurrent writes + 4 continuous readers + barrier-held reader + injected retry exhaustion. | `0` corrupt snapshots, `0` retry-exhaustion failures under normal load, intact last-good file + typed error on injected exhaustion, AND writer `p95` improves `>= 30%` OR stays `< 50 ms` with `0` tail regression. | **Authoritative Tie/Fail Rule:** neutral or failed stays `false`. **Rollback:** set `PARQUET_LOCK_FREE_READS=false`. **Receipt:** Windows spike log attached to Packet 1 evidence. |
| **`VAL-EXEC-POOL`** · `AGENT_DEDICATED_COMPUTE_EXECUTOR` Toggle | Optional Enablement Gate · `Packet 1 Peer + Coordinator` | 1B Core (`false`) vs `true` (`max_workers=2`) | 4-pane `:00..:05` burst + cold burst + dropped HTTP disconnects. | `0` leaked tasks on shutdown drain, bounded queue respected, AND `>= 15%` improvement in `:00..:05` event-loop lag `p95` or SQLite write `max` with `0` regression. | **Authoritative Tie/Fail Rule:** neutral or failed stays `false`. **Rollback:** set `AGENT_DEDICATED_COMPUTE_EXECUTOR=false`. **Receipt:** spike log attached to Packet 1 evidence. |
| **Packet 2A** · Deadline-Safe Close & Durable Outward Hold | Mandatory Impl Gate · `Packet 2 Peer + Coordinator` | 1B vs 2A | Fake-clock real `BarAggregator` + synthetic `LiveFeedService` + real `ChartPane`/WS path, incl. positive-skew `wall=61, ts=120`, held/failed persist, coincident `1m/15m` closes. | `DR-004` passes; `0` early force-closes before deadline; strictly ordered `[B_prev(closed), B_next(open)]` delivered to `ChartPane` only after durable persist ack (`0` dropped closes); persist failure quarantines & recovers cleanly; `0` false `stale_local_bucket` on healthy 4-pane burst; exact live-to-replay parity. | **Fail:** blocks 2A. **Rollback:** set `late_tick_grace_sec=0` after draining staged bars (keeps legacy watchdog grace). **Receipt:** exact SHA + cohort log + repo release gates. |
| **Packet 2B** · Cross-Channel Epoch & Per-Contract Recovery | Mandatory Impl Gate · `Packet 2 Peer + Coordinator` | 2A vs 2B (with 1A/1B enabled) | 4-pane integrated fixture: `MES` stale while `MNQ/MYM/MGC` live; restart `914→1` + delayed old REST; takeover with committed-without-watermark bar, dropped queued close, in-flight quarantine; global connected-recovering; `429` & local overflow. | `DR-005` passes; healthy symbols continue ingest, persistence, Scanner alerts, and chart/MTF refresh; restart `914→1` accepted & stale-boot REST discarded; `0` lost intervals or late post-takeover writes/broadcasts; genuine global outage preserved. | **Fail:** blocks 2B. **Rollback:** feature-flag back to global recovery coordinator via tested cancel/drain path. **Receipt:** exact SHA + cohort log + repo release gates. |
| **Repo Release & Post-Landing Gates** | Mandatory Per Packet · `Coordinator` | Candidate SHA | Full repo (`backend/`, `frontend/`, `harness/`). | RED→GREEN tests, `build_verifier.py` exit `0`, exact-SHA 2-pass Codex Room review (`0` blocking), `receipt.py` exit `0`, `docs/features/README.md` & `docs/statecharts.md` updated, plus `AGENTS.md` post-landing `npm run build` & clean local backend restart (authorized at landing). Original Trend Magic `VAL-001` & MTF integration gates remain tracked in their own evidence record. | Blocks merge/push (`safety_hook.py` enforced). |
| **30-Min Live Soak** | Optional Post-Merge Observation · `Owner-Authorized` | Pre-change vs post-merge SHA | Live 4-pane `TM Table: On` (`MES/MNQ/MYM/MGC @ 135m`) with external outages attributed separately. | `0` unexpected `DEGRADED/RECOVERING` or `stale_local_bucket`; `:00..:05` lag & warm MTF targets met; capture `:59` jitter distribution to confirm `2s` vs `3s` grace. | Requires separate Owner authorization; non-blocking for fixture gates; stop & roll back on any `R04/F08/SEC` or stability regression. |
