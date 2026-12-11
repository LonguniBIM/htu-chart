# Technical Spec & Implementation Plan (CANDIDATE v3): `TM Table: On` Live Feed Stability

> **Status:** `CANDIDATE v3 — READY FOR FINAL DESIGN REVIEW ROUND 2 (TP-20261210-04)`
> **Baseline Commit SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (`main`)
> **Supersedes (Upon Approval):** `docs/features/09-tm-table-feed-stability-plan.candidate-v2.md` (`a9178426d78740d67559f671dfca9d509ff27e487038382ea6d322c0f7800841`) and original `docs/features/09-tm-table-feed-stability-plan.md` (`14749a614fdd1f8717f97580ddfe1b8d8fcdbbe0046e8641053ce80924f0c742`) — both preserved untouched.
> **Round 1 Response & Sequence Traces:** [09-tm-table-feed-stability-round-1-response.md](./09-tm-table-feed-stability-round-1-response.md) (Corrections A–E closing `DR-001` through `DR-006`)
> **Authority Boundary:** Read-only design candidate only. Zero production code, database, or runtime changes performed.

---

## 1. Confirmed Directions, Scope & Invariants

### 1.1 Owner-Confirmed Directions (Recorded 2026-12-10 in `TP-20261210-04`)
1. **`DR-003` Conditional Toggles:** Keep lock-free Parquet reads (`lock_free_reads`) and the dedicated two-worker compute pool (`dedicated_executor`) **disabled by default** behind mandatory pre-enablement validation spikes (`VAL-WIN-PARQUET` and `VAL-EXEC-POOL`). Core Packet 1B qualifies independently with both toggles off.
2. **`DR-005` Two-Layer Health Model:** Gate healthy Scanner alerts, SignalR tick ingest, watchdog tasks, and `ChartPane` rendering on **per-contract health combined with global hub/transport health**, with global transport/fencing always taking precedence.
3. **Retained Design Choices:** Dedicated `GET /api/agent/indicators/mtf-table` route; nominal `2.5s` starting cadence (`24 req/pane/min` ceiling for no-intrabar panes); two external S-L-P packets with 4 reversible internal checkpoints (`1A / 1B / 2A / 2B`); defer WebSocket push `mtf_table_update`.

### 1.2 Non-Negotiable Invariants
`SEC-001` (Hard Read-Only Prop Firm), `SEC-002` (Zero-Secret-in-Browser), `F08` (Replay Cursor Isolation), `R04` (Fail-Closed Corrupted Coverage), `R05` (CME Globex 18:00 `America/New_York` Calendar), `ARCH-001..006` (layer boundaries, timeframe-agnostic `storage/`, pure `engine/`, untouched `../lightweight-charts/`).

---

## 2. Detailed Specification (Candidate v3)

### 2.1 Pillar 1 — Lightweight MTF Endpoint, Data-Freshness Ordering & Unified Arbiter (`DR-001`, `DR-003` — Correction A)

#### Backend Contract (`routes_agent.py`, `context_service.py`)
- **Route:** `GET /api/agent/indicators/mtf-table?workspace_id=default&pane_id=<id>`
  - Reuses `require_session`, `_require_agent_enabled(settings)`, `_translate_agent_error` (`routes_agent.py:390-410`), and optimistic workspace validation (`context_service.py:4961-5054`).
  - **Response Schema:**
    ```json
    {
      "workspace_id": "default",
      "pane_id": "pane-1",
      "context_revision": 42,
      "table_snapshot_token": {
        "storage_pub_epoch": 11,
        "forming_rev": 6,
        "commit_seq": 2
      },
      "replay_cursor_time": null,
      "replay_cutoff_utc": null,
      "tables_by_indicator_id": {
        "agent-trend-magic-20-5": [ /* AgentTableOutput[] */ ]
      },
      "indicator_digests": {
        "agent-trend-magic-20-5": "<spec_digest>"
      },
      "status_by_indicator_id": {
        "agent-trend-magic-20-5": "ok"
      }
    }
    ```
- **Comparable Cross-Route Freshness Token (`table_snapshot_token`):**
  - Both `GET /api/agent/indicators` and `GET /api/agent/indicators/mtf-table` attach `table_snapshot_token = (storage_pub_epoch, forming_rev, commit_seq)` captured **after** the coherent storage + forming snapshot is validated (never before storage evaluation).
  - `storage_pub_epoch` comes from `_StoragePublicationCoordinator` (§2.2); `forming_rev` is a monotonic per-contract counter incremented on every open-bar mutation in `open_bar_provider`; `commit_seq` is a monotonic tie-breaker assigned when snapshot validation succeeds.
  - Lexicographic comparison `(context_revision, storage_pub_epoch, forming_rev, commit_seq)` guarantees a slower earlier-snapshot response (`G0`) can **never** overwrite a newer-snapshot response (`G1`), regardless of HTTP arrival order.
- **Explicit Status & Error Distinction:**
  - `status = "ok"` with `[]`: legitimate empty table.
  - `status = "corrupted" | "unavailable"`: confirmed `R04` quality refusal — client must display explicit stale/unavailable state (never silently show old table as current or clear without status).
  - HTTP `503 Service Unavailable`: transient forming-lane capacity overload — client retains last rendered table **with explicit `capacity_stale` badge/flag** (never presented as current).
  - HTTP `409 Conflict`: `RevisionConflictError` — invalidated mid-evaluation; arbiter schedules at most one bounded fallback.
- **Two-Lane Admission, Priority & True ASGI Disconnect Cleanup (`DR-003`):**
  - **Lane 1 (Interactive / Bar-Close / Replay):** Dedicated concurrency slots (`AGENT_INTERACTIVE_MAX_CONCURRENT`, e.g. `4`), never starved by forming bursts.
  - **Lane 2 (Forming MTF):** Strictly bounded concurrent + queue cap (`AGENT_FORMING_MAX_CONCURRENT = 2`, `AGENT_FORMING_MAX_QUEUED = 4`), with per-key single-flight waiter sets. Overflow fails fast with HTTP `503`.
  - **Active ASGI Disconnect Handling:** Handlers run compute under `asyncio.wait` / task-group paired with a disconnect watcher on `request.receive()` (monitoring `http.disconnect`). On client disconnect or deadline:
    1. Immediately unregister the request's waiter.
    2. If the work item is still queued and `waiter_count == 0`, cancel it immediately before dispatch.
    3. If already running in a worker thread, mark abandoned, allow bounded drain to completion, and track `initiated / completed / canceled / abandoned / rejected_503` metrics. Shutdown in `main.py` performs bounded drain of all tracked tasks.

#### Frontend Unified Per-Pane Arbiter (`client.ts`, `agentStore.ts`, `ChartPane.tsx`)
- One per-pane arbiter in `agentStore.ts` owns:
  - Single trailing timer (`MTF_FORMING_TICK_MIN_INTERVAL_MS = 2500` ms starting value), single-flight coalescing (`forming_tick` coalesces with `forming_tick`; `bar_close`/`mtf_boundary`/interactive preempts and cancels pending `forming_tick`), and `AbortController` cancellation on superseded/hidden/unmounted/logout/scope-change events.
  - **Scoped Visibility & Health Guards (Preserving Full-Load Compatibility):**
    - Visibility (`trendMagicTableVisible`) and live-health (`effectiveContractState === "LIVE"`) guards apply **strictly to `forming_tick` scheduling, dispatch, and table-field application**.
    - Normal full `GET /api/agent/indicators`, interactive reloads, and replay hydration remain fully usable when `TM Table` is hidden or when a contract is `DEGRADED`, under their existing `agentStore.ts:3423-3699` rules.
  - **Independent Full-Payload vs Table-Field Arbitration:**
    - Full payloads always update series/zones/primitives when `(sessionEpoch, scopeKey, context_revision)` is valid.
    - Table fields (`outputs.tables`) from **either** route are applied only if `table_snapshot_token >= lastAppliedTableToken[paneId]` (reset on scope change, pane reopen, reconnect, or `context_revision` bump) and pane is visible + eligible.
    - Table-only patches mutate only `outputs.tables` (preserving existing series/zones/primitives object identity so `ChartPane` does not re-apply series or primitives).
  - **Bounded Single Hydration Fallback:** On `res.context_revision > appliedRev`, digest mismatch, or unhydrated pane, dispatch at most 1 full `loadPaneIndicators` per `(scopeKey, targetRevision)` after re-checking eligibility immediately before dispatch.
  - **Mixed-Pane Support:** Panes with `intrabar` indicators retain full `loadPaneIndicators` on `forming_tick` under a separate measured budget; no-intrabar panes route steady `forming_tick` exclusively to `/api/agent/indicators/mtf-table`.

---

### 2.2 Pillar 2 — Observable Publication Coordinator & Coherent Cache Protocol (`DR-002` — Correction B)

#### Dependency & Horizon Contract
| Consumer | Datasets | Exact Live Read & Quality Horizon | Calendar Boundary | Invalidating Mutations | Safely Ignored |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **BT7H Live (`_prepare_bt7h_eval_inputs`)** | `{1m, 5m, 15m, 405m}` | Half-open `[0, q_end)` where `q_end = latest_closed_bucket_end_utc(now_utc, "405m", root_symbol=root_symbol)`. **Loader fix:** bound `_read_bars_paginated_bounded` with `end_ts = q_end - 1` when `effective_cursor is None` so `hit_ceiling` never depends on rows `>= q_end`. | `q_end` + retained `next_corrupted_start_ts` clock check (`context_service.py:3324-3332`). | Any `upsert_bars`/delete with `min_touched_ts < q_end`; any `record_coverage`, `quarantine_bar`, `clear_provider_gap_intervals`, or coverage split touching `[0, q_end)`; `q_end` rollover (incl. short session/DST). | `upsert_feed_watermark`, `upsert_dataset_metadata`, `hub_restriction_state`, and appends with `min_touched_ts >= q_end`. |
| **MTF Closed-Bar Cache** | `target_key`, `source_key`, `live_source_key` (`15m/45m/135m/405m`) | Closed bars up to `expected_closed_end_utc` + finalized source legs in active bucket. Replay bypasses this cache (`3981-3982`). | `expected_closed_end_utc`, `source_bucket_open_utc`, `live_source_bucket_open_utc`, `active_bucket_open_utc`. | Any Parquet write/delete or SQLite coverage/quarantine/clear mutation on `{target_key, source_key, live_source_key}`; source disappearance/fallback; bucket rollover. | `upsert_feed_watermark` and `1m` writes when `1m` is not in the key set. |

#### Seqlock Publication Coordinator (`_StoragePublicationCoordinator`)
- Shared by `ParquetStore` and `SqliteStore` (timeframe-agnostic, `ARCH-002` compliant), guarded by a single lightweight `threading.RLock()` covering only O(1) counters:
  - Per dataset `(provider, live_mode, contract_id, tf)`: `in_flight_writes: int` + `_DatasetVersionTracker` (`version`, bounded monotonic stack `envelope`, `max_entries=256`).
  - Global monotonic `storage_pub_epoch: int`.
- **Writer Protocol (Closes the `stamp=7 / replace / stamp=7` Interleave):**
  - **`ParquetStore.upsert_bars` / delete:**
    1. `coordinator.begin_write(key)` **before** `_atomic_replace_with_retry(tmp, target)` (`in_flight_writes[key] += 1`).
    2. Execute `_atomic_replace_with_retry(tmp, target)`.
    3. Immediately in `finally` (**before** `sqlite_store.upsert_dataset_metadata`): `coordinator.end_write(key, committed=replace_succeeded, min_touched_ts=min_bar_time)`. If `replace_succeeded`, atomically decrements `in_flight_writes`, bumps dataset `version` & `envelope`, and increments `storage_pub_epoch`. A subsequent SQLite metadata failure can never hide a committed Parquet file.
  - **`SqliteStore` Coverage/Quarantine Writers (`record_coverage`, `quarantine_bar`, `clear_provider_gap_intervals`, coverage splits/deletes):**
    1. `coordinator.begin_write(key)` before SQLite `COMMIT` (for splits, `min_touched_ts` = earliest affected interval start, including split-left boundary).
    2. Execute SQLite `COMMIT` under `self._lock`.
    3. Immediately in `finally`: `coordinator.end_write(key, committed=commit_succeeded, min_touched_ts=earliest_touched_ts)`.
  - **Multi-Store Quarantine/Repair Pairs:** Operations spanning both Parquet and SQLite wrap the pair in a coordinator `begin_multi_write(keys)` / `end_multi_write(keys)` window (or hold per-key `in_flight_writes` across both commits) so readers never observe a half-repaired/half-quarantined pair.
- **Reader Protocol (Cache Hits, Misses & Final Response):**
  1. `pre = coordinator.capture_read_stamp(keys, cutoffs)` — returns `None` if *any* key has `in_flight_writes > 0`, else returns `(storage_pub_epoch, per_key_versions)`.
  2. **Cache Hit:** Valid iff `pre is not None`, `pre.per_key_versions` matches cached key, and `next_corrupted_start_ts` check passes. Returns cached result with `storage_pub_epoch = pre.storage_pub_epoch`.
  3. **Cache Miss:** Perform Parquet + SQLite reads, then `post = coordinator.capture_read_stamp(keys, cutoffs)`.
  4. Snapshot is **proven coherent** iff `pre is not None and post is not None and pre == post`. Only a proven coherent snapshot may be inserted into cache or returned.
  5. If unstable (`pre is None` or `post != pre`), retry up to `max_attempts = 3` with short async yield; if still unstable after final retry, **fail closed** (raise transient `ServiceUnavailable` / `DataQualityError` — never return an unproven uncached snapshot).
- **Single-Writer Topology & Maintenance Boundary:** Production runs as a single managed writer process. Any external file restore or maintenance utility must either run while backend is stopped or enable `AGENT_CACHE_STRICT_STAT_BYPASS=true` (which bypasses the in-memory versioned cache and falls back to conservative stat/uncached reads). Production semantics never depend on test-mock fallbacks.

---

### 2.3 Pillar 3 — Conditional Storage & Executor Optimizations (`DR-003` — Correction E)

- **Mandatory in Core Packet 1B:** Serialized `ParquetStore` reads + `asyncio` default executor + bounded two-lane admission + per-key single-flight + active ASGI disconnect cleanup.
- **Optional Toggle 1 (`PARQUET_LOCK_FREE_READS=false` default):** Enabled **only** if `VAL-WIN-PARQUET` passes on Windows (0 corrupt snapshots, 0 retry exhaustion under normal 4-reader load, typed temporary unavailability on injected exhaustion with last good file intact, and ≥ 30% writer p95 improvement or writer lock-wait reduction below threshold). Existing `_atomic_replace_with_retry` (`parquet_store.py:132-141`) is retained.
- **Optional Toggle 2 (`AGENT_DEDICATED_COMPUTE_EXECUTOR=false` default):** Enabled **only** if `VAL-EXEC-POOL` shows ≥ 15% improvement on `:00..:05` event-loop lag p95 or SQLite write max with 0 regression and clean shutdown drain. Neutral or tied results stay `false` to avoid unnecessary complexity.

---

### 2.4 Pillar 4 — Ordered Close Delivery & Two-Layer Per-Contract Recovery (`DR-004`, `DR-005`)

#### 2.4.1 Unified Ordered Close & Successor Coalescing (`bar_aggregator.py`, `live_feed_service.py` — Correction C)
- **Single Raw-Wall-Clock Contract (Eliminating the `t=62` vs `t=64` Double-Shift):**
  - When `late_tick_grace_sec > 0`, `LiveFeedService` passes **unshifted `now_utc = now_ts`** to both `process_tick(..., now_utc=now_ts)` and `flush_closed_bars(now_utc=now_ts)`.
  - `BarAggregator` owns the single deadline calculation: `deadline(bar, tf, root) = bucket_end_utc(bar.time, tf, root_symbol=root) + self._late_tick_grace_sec` (using `session_calendar.py` root-aware boundaries; strict `>=` closes at exact deadline `t=62`).
  - When `late_tick_grace_sec == 0` (rollback mode), `LiveFeedService` preserves its existing `now_ts - bar_close_flush_grace_sec` watchdog path.
- **Unified Per-Bucket State & Single Finalization Rule:**
  - Store `_PendingBarState(bar, first_ts, last_ts, is_incomplete)` in `_open_bars[stream_key]` and `_grace_open_bars[stream_key]`.
  - `_drain_due_grace_bars(stream_key, now_utc, *, force_before_bucket_ts=None)`:
    - Finalizes and emits `_grace_open_bars[stream_key]` whenever `now_utc >= deadline(grace)` **OR** `force_before_bucket_ts is not None` (e.g., when a third bucket `t=180` arrives before watchdog runs — guaranteeing close order `[0, 60]` and strictly increasing `_last_closed_times`, eliminating the `[60, 0]` counterexample).
  - Preflight finite-volume & `validate_ohlcv_bar` across all affected TFs before mutating any state.
- **Ordered Outward Delivery (Closing the `ChartPane.tsx:2285-2288` Drop):**
  - While `_grace_open_bars[stream_key]` holds predecessor `B_prev` (e.g., bucket `0` during `t=60..61`), ticks for successor `B_next` (bucket `60`) accumulate inside `_open_bars[stream_key]` **without emitting outward WS `bar_update` events** for `B_next`.
  - Late `:59` ticks arriving within `eff_now < deadline(B_prev)` merge into `B_prev` using `(first_ts, last_ts)` ordering **internally** (no backward provisional WS event).
  - At `eff_now >= deadline(B_prev)` (at `t=62`, via tick or watchdog):
    1. `BarAggregator` finalizes `B_prev` (`is_closed=True`), advances `_last_closed_times[stream_key] = B_prev.time`, and clears `_grace_open_bars[stream_key]`.
    2. `LiveFeedService` **persists `B_prev` durably** (Parquet + SQLite watermark, handling REST supersession / failure-to-quarantine) **before** publishing `B_prev` close to WS, Scanner, and MTF boundary listeners.
    3. Immediately after `B_prev` close is published (or explicitly discarded if `is_incomplete`), emit the coalesced open snapshot of `B_next` (`is_closed=False`).
  - **Result:** Outward WS stream per `(contract, tf)` is strictly chronological (`[B_prev(closed), B_next(open)]`); `ChartPane.applyLiveBarUpdate` (`2285-2288`) incorporates `B_prev` cleanly with zero dropped closes, zero duplicate Scanner/MTF triggers, and exact live-to-replay parity. Recovery replay never re-opens historical bars into grace.

#### 2.4.2 Two-Layer Health Routing & Atomic Takeover (`live_feed_service.py`, `ChartPane.tsx`, `agentStore.ts` — Correction D)
- **Authoritative Versioned Status Snapshot (`/api/status` & WS `feed_status`):**
  ```json
  {
    "status_seq": 914,
    "hub_connected": true,
    "global_recovery_active": false,
    "feed_state": "RECOVERING",
    "contracts": {
      "CON.F.US.MES.Z26": { "state": "RECOVERING", "live_mode": true, "generation": 3, "local_overflowed": false, "scanner_ready": false },
      "CON.F.US.MNQ.Z26": { "state": "LIVE", "live_mode": true, "generation": 1, "local_overflowed": false, "scanner_ready": true }
    }
  }
  ```
- **Explicit Health Precedence Rule (Shared by Backend & Frontend):**
  1. Discard any WS `feed_status` with `status_seq < lastAppliedStatusSeq`.
  2. If `!hub_connected` → effective contract state is `"DISCONNECTED"` (global transport wins).
  3. Else if `global_recovery_active` → effective contract state is `"RECOVERING"` (global fence wins over any cached contract state).
  4. Else if `contractId` is missing/removed or `live_mode` mismatches → `"DISCONNECTED"`.
  5. Else → `contracts[contractId].state`.
- **Complete Consumer Re-Routing (`live_feed_service.py`):**
  - **SignalR Tick Dispatcher (`1832-1850`):** Buffer into global `_recovery_queue` iff `self._global_recovery_active`; buffer into **per-contract bounded `c_state.recovery_queue`** iff `c_state.state == "RECOVERING"` (with isolated `c_state.local_overflowed` flag so 1 saturated contract never sets `_recovery_overflowed` for healthy contracts); otherwise dispatch directly to `_ingest_live_tick_sync(event)` for healthy `LIVE`/`DEGRADED` contracts!
  - **Live Alerts (`is_contract_live_alerts_enabled`, `593-599`, `main.py:246`):** Returns `True` iff `self._hub.is_connected and not self._global_recovery_active and not self._recovery_overflowed and c_state.state == "LIVE" and not c_state.local_overflowed`.
  - **Watchdog Proactive Auth/Token (`5125-5154`) & Scanner Refresh (`5199-5225`):** Gate on `self._hub.is_connected and not self._global_recovery_active` (not aggregate `self._feed_state != "RECOVERING"`).
  - **Watchdog `DEGRADED` Retry (`5186-5197`):** When `self._hub.is_connected and not self._global_recovery_active`, retry only individual `DEGRADED` contracts via per-contract recovery (coalesced per contract; never triggers global `_transition_all_contracts`).
- **Per-Contract Persistence & Atomic Drain-Before-Takeover (`4829-4920`):**
  - Replace shared `_live_persist_queue` / `_live_persist_worker_task` with **per-contract `c_state.persist_queue` + `c_state.persist_worker_task`** carrying `(expected_global_gen, expected_contract_gen)`.
  - **Ordered Drain Fence:** Before a targeted contract recovery (or global takeover on hub disconnect / auth refresh / manual resume / stop / mode change) performs any REST reconcile or Parquet write:
    1. Increment `c_state.generation` (or `self._generation` for global takeover) to block new admissions.
    2. Cancel pending queued items for the affected contract(s) and **`await` completion/drain** of any in-flight `persist_worker_task` (and in-flight targeted recovery tasks during global takeover).
    3. Only after drain completes does the new generation begin REST reconcile and storage writes — guaranteeing **zero** barrier-held old-generation commits can land after takeover.

---

## 3. Unified Gate, Evidence & Rollback Matrix (`DR-003`, `DR-006` — Correction E)

All candidate measurements are currently **NOT_RUN**; runtime numbers from initial diagnosis (`4.3s` p95, `~955ms` read wait) remain unverified baseline estimates until measured on pinned fixtures.

| Gate / Checkpoint | Type | Baseline vs Candidate | Cohort & Denominator | Observable Pass Criteria | Tie / Failure Rule & Rollback |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Packet 1A** · Trigger, Arbiter & MTF Endpoint | Mandatory Impl Gate | `f4a09d8` vs 1A | 4-pane fixture (`MES/MNQ/MYM/MGC @ 135m`): (a) no-intrabar warm hydrated live, (b) mixed-intrabar, (c) cold/replay/boundary, (d) disconnect & overload faults. | All `DR-001` & 1A `DR-003` tests pass; `0` full `/indicators` GET from steady no-intrabar forming ticks; ceiling `<= 24 req/pane/min` at `2.5s`; warm hydrated valid-cache hit `p95 < 30 ms` & `0` Parquet/SQLite reads (cold/replay/boundary & mixed-intrabar reported separately); zero series/primitive re-apply on table-only patch; disconnect releases waiters & cancels unstarted work. | Any `F08` leak, stale overwrite, full-load regression, or unbounded queue blocks 1A. Rollback: route `forming_tick` to legacy `/indicators` while retaining `DEGRADED` guards & admission caps. |
| **Packet 1B (Core)** · Seqlock Publication & Versioned Cache *(both optional toggles OFF)* | Mandatory Impl Gate | 1A vs 1B Core (`lock_free_reads=false`, `dedicated_executor=false`) | Same 4-pane fixture over `:00..:05` minute-close cohort + fault-injected publication interleave / metadata failure / quarantine. | All `DR-002` tests pass; `100%` BT7H hit rate on eligible stable-minute cohort (excl. cold, true mutations, `405m` rollover, replay); `> 99%` eligible warm MTF hits; 1A warm metrics remain true; `:00..:05` event-loop lag `p95 < 25 ms, max < 80 ms` and SQLite write `max < 20 ms`. | Core 1B **must pass independently** with both toggles OFF. If Core 1B misses latency gates, profile & fix before Packet 2 (do not mask with unvalidated toggles). Rollback: `AGENT_CACHE_STRICT_STAT_BYPASS=true`. |
| **`VAL-WIN-PARQUET`** · Lock-Free Parquet Reads Toggle | Optional Enablement Gate | 1B Core (`lock_free_reads=false`) vs `true` | Windows NTFS, ~193k-row disposable `1m` Parquet, 200 concurrent writes + 4 continuous readers + barrier-held reader + injected retry exhaustion. | `0` corrupt snapshots, `0` retry-exhaustion failures under normal load, intact last-good file + typed error on injected exhaustion, AND writer `p95` improves `>= 30%` (or `< 50 ms`) with no tail regression. | **Tie/Fail Rule:** If neutral or failed, `PARQUET_LOCK_FREE_READS` stays `false`. Rollback: flip toggle to `false`. |
| **`VAL-EXEC-POOL`** · Dedicated Compute Executor Toggle | Optional Enablement Gate | 1B Core (`dedicated_executor=false`) vs `true` (`max_workers=2`) | 4-pane `:00..:05` burst + cold burst + dropped HTTP disconnects. | `0` leaked tasks on shutdown drain, bounded queue respected, AND `>= 15%` improvement in `:00..:05` event-loop lag `p95` or SQLite write `max` with `0` regression. | **Tie/Fail Rule:** Neutral or failed stays `false` (avoids added complexity). Rollback: flip toggle to `false`. |
| **Packet 2A** · Unified Ordered Close & Coalescing | Mandatory Impl Gate | 1B vs 2A | Fake-clock real `BarAggregator` + synthetic `LiveFeedService` + real `ChartPane`/WS path. | All `DR-004` tests pass (`:59`→`:00`→late `:59` inside/at/after deadline, delayed watchdog + `t=180` skipped bucket, reversed/equal timestamps, incomplete/REST-confirmed, persist failure/retry, replay parity); strictly ordered `[B_prev(closed), B_next(open)]` delivered to `ChartPane` with `0` dropped closes; `0` false `stale_local_bucket` on healthy 4-pane burst. | Any duplicate close, out-of-order close, dropped close, or replay mismatch blocks 2A. Rollback: set `late_tick_grace_sec=0` after draining staged bars (keeps legacy watchdog grace). |
| **Packet 2B** · Two-Layer Per-Contract Recovery | Mandatory Impl Gate | 2A vs 2B (with 1A/1B enabled) | 4-pane integrated fixture: `MES` stale while `MNQ/MYM/MGC` live; simultaneous faults; `429`; local overflow; global connected-recovering; barrier-held commit during takeover. | All `DR-005` tests pass: healthy symbols continue ingest, persistence, Scanner alerts, and chart/MTF refresh; `0` global generation bumps on local stale; `0` late writes/broadcasts after takeover drain; genuine global disconnect/recovery preserved. | Any cross-contract starvation, post-takeover write, lost tick, or unsafe alert blocks 2B. Rollback: feature-flag to global recovery coordinator via tested cancel/drain path. |
| **Repository Release Gates** | Mandatory Per Packet | Candidate SHA | Full repo (`backend/`, `frontend/`, `harness/`). | RED→GREEN tests, `build_verifier.py` exit `0`, exact-SHA 2-pass Codex Room review (`0` blocking), `receipt.py` exit `0`, `docs/features/README.md` & `docs/statecharts.md` updated. Original Trend Magic `VAL-001` & integration gates remain tracked separately. | Blocks merge/push (`safety_hook.py` enforced). |
| **30-Min Live Soak** | Optional Post-Merge Observation *(Owner-Authorized)* | Pre-change vs post-merge SHA | Live 4-pane `TM Table: On` (`MES/MNQ/MYM/MGC @ 135m`) during active session, external outages attributed separately. | `0` unexpected `DEGRADED/RECOVERING` or `stale_local_bucket`; `:00..:05` lag & warm MTF targets met; capture `:59` jitter distribution to confirm `2s` vs `3s` grace. | Separate Owner authorization required; non-blocking for fixture gates; stop & apply packet rollback on any `R04/F08/SEC` or stability regression. |
