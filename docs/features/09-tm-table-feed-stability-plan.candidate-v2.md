# Technical Spec & Implementation Plan (CANDIDATE v2): `TM Table: On` Live Feed Stability

> **Status:** `CANDIDATE v2 — PENDING FINAL DESIGN REVIEW (TP-20261210-04) & OWNER APPROVAL`
> **Baseline Commit SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (`main`)
> **Supersedes (Upon Approval):** `docs/features/09-tm-table-feed-stability-plan.md` (original kept untouched for comparison/rollback)
> **Counter-Review Traceability:** [09-tm-table-feed-stability-counter-review.md](./09-tm-table-feed-stability-counter-review.md) (`DR-001` through `DR-006`)
> **Authority Boundary:** Documentation candidate only. Zero production code modified.

---

## 1. Problem Summary, Decisions & Invariants

### 1.1 Root-Cause Mechanisms Verified in `f4a09d8a99b9`
1. **Frontend Request Amplification & Unchecked `DEGRADED` Paths (`DR-001`):** `ChartPane.tsx:2348-2361` and `5883-5906` fire `forming_tick` refreshes into full `GET /api/agent/indicators` (arithmetic ceiling `160 req/min` across 4 continuously eligible panes at `1.5s`), omit `DEGRADED` suppression, and `agentStore.ts:3745-3772` fires delayed `setTimeout` callbacks without re-checking feed health.
2. **Minute-Boundary Cache Invalidation (`DR-002`):** `_build_bt7h_eval_inputs_cache_key` (`context_service.py:3215-3238`) includes `bucket_open_utc(now_utc, "1m")`, four `os.stat` fingerprints, and global `metadata_db_fp` (`metadata.db-wal`); `_build_mtf_closed_bar_cache_key` (`3814-3856`) also includes global `metadata_db_fp`. Every `:00..:02` minute close writes `feed_watermarks` and `1m.parquet`, invalidating all 4 panes' caches simultaneously.
3. **Shared Storage Locks & Unbounded Compute Contention (`DR-003`):** `ParquetStore.read_bars` and `resample_with_issues`/`resample` take the same per-dataset locks and share `asyncio`'s default executor with `LiveFeedService.upsert_bars` (`parquet_store.py:219-241, 488-530, 650-684`). *(Note: Runtime latency figures from diagnosis—e.g. `4.3s` p95, `~955ms` read wait—are treated as unverified baseline estimates until measured on pinned fixtures.)*
4. **Zero-Grace `process_tick` Close & Global Recovery Blast Radius (`DR-004`, `DR-005`):** `BarAggregator.process_tick` (`bar_aggregator.py:480-505`) hard-closes `1m` bars immediately on the first `:00/:01` tick (bypassing `bar_close_flush_grace_sec`), and `_handle_stale_local_buckets` (`live_feed_service.py:4281-4318`) calls `_transition_all_contracts("RECOVERING")`, tearing down all 4 contracts, Scanner alerts (`593-598`, `main.py:246`), and chart panes (`ChartPane.tsx:4299-4314`).

### 1.2 Decisions Requiring Owner Confirmation vs Preserved Approvals
- **Preserved Approvals:** Dedicated `GET /api/agent/indicators/mtf-table` route; `2500ms` initial forming-tick cadence (nominal ceiling `24 req/pane/min`, `96 req/min` across 4 no-intrabar panes); 2 external S-L-P packets; reusing `bar_close_flush_grace_sec` (`2s`, tunable `2–3s`) for tick grace; deferring WebSocket push `mtf_table_update`.
- **Reconsidered Decisions (Owner Confirmation Requested):**
  1. **`DR-003` Conditional Optimization Gates:** Unconditional lock-free Parquet reads and fixed `ThreadPoolExecutor(max_workers=2)` are moved behind mandatory pre-enablement validation spikes (`VAL-WIN-PARQUET` and `VAL-EXEC-POOL`). Bounded compute admission, single-flight, and ASGI disconnect cancellation ship unconditionally in Packet 1.
  2. **`DR-005` Per-Contract Health Decoupling:** `is_contract_live_alerts_enabled`, `ChartPane` forming-tick guards, and `watchdog_loop` DEGRADED retries will consume per-contract state (coupled with global transport state) rather than collapsing on aggregate `_feed_state == "RECOVERING"`.

### 1.3 Non-Negotiable Invariants
`SEC-001` (Hard Read-Only Prop Firm), `SEC-002` (Zero-Secret-in-Browser), `F08` (Replay Cursor Isolation), `R04` (Fail-Closed Corrupted Coverage), `R05` (CME Globex 18:00 `America/New_York` Calendar), `ARCH-001..006` (layer boundaries, timeframe-agnostic `storage/`, pure `engine/`, untouched `../lightweight-charts/`).

---

## 2. Detailed Specification (Revised)

### 2.1 Pillar 1 — Lightweight MTF Endpoint & Unified Per-Pane Refresh Arbiter (`DR-001`)

#### Backend Contract (`routes_agent.py`, `context_service.py`)
- **Route:** `GET /api/agent/indicators/mtf-table?workspace_id=default&pane_id=<id>`
  - Reuses `require_session`, `_require_agent_enabled(settings)`, and `_translate_agent_error` (`routes_agent.py:390-410`).
  - **Response Schema:**
    ```json
    {
      "workspace_id": "default",
      "pane_id": "pane-1",
      "context_revision": 42,
      "evaluation_seq": 108,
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
  - **Cross-Route Ordering (`evaluation_seq`):** Both `list_indicators` and `get_pane_mtf_tables` stamp a monotonic per-workspace/pane `evaluation_seq` captured at snapshot acquisition under `_workspace_lock`, enabling the frontend arbiter to order same-`context_revision` full vs table-only responses deterministically.
  - **Explicit Result Semantics:** Distinguish:
    - `tables_by_indicator_id[id] = []` with `status = "ok"` (legitimate empty table),
    - `status = "unavailable" | "corrupted"` (R04 quality refusal — never silently overwrites with empty),
    - HTTP `503` (transient admission-queue capacity overflow — client retains last good table without clearing),
    - HTTP `409` (`RevisionConflictError` — invalidated mid-evaluation).
  - **Execution Path:** Snapshots pane scope, definitions/digests, playback mode, and cursor under `_workspace_lock`; computes outside lock using `_mtf_closed_bar_cache` + `open_bar_provider` (skipping BT7H, Session Breaks, `_resolve_pane_right_edge_anchor`, and pane-TF bar loads); revalidates scope/revision/digests under lock before returning.
  - **Replay Isolation (`F08`):** Direct calls in replay mode evaluate strictly against `replay_cutoff_utc` (including rewind during evaluation, caught by revalidation under lock). Background forming-tick refreshes remain live-only.
  - **ASGI Disconnect Handling:** Check `request.is_disconnected()` / cancel handler waiter on client disconnect; cancel queued compute when waiter count drops to 0 and track running compute to completion.

#### Frontend Unified Per-Pane Arbiter (`client.ts`, `agentStore.ts`, `ChartPane.tsx`)
- Replace split full-load vs forming-timer logic with **one per-pane refresh arbiter** in `agentStore.ts` owning:
  1. A single trailing timer (`MTF_FORMING_TICK_MIN_INTERVAL_MS = 2500` ms initial starting value).
  2. Priority queue semantics: `bar_close` / `mtf_boundary` / interactive reload preempts and supersedes pending `forming_tick` work.
  3. Monotonic applied-result guard: tracks `(context_revision, evaluation_seq, scopeKey, mtfDemandGen, sessionEpoch)`. Rejects any full or table-only response that is older than the last applied response at the same or higher revision, or whose pane is hidden/unmounted, scope changed, logged out, or target contract unhealthy.
  4. **Health Eligibility Re-check at Every Stage:** Re-check target health (`"LIVE"` only; block `"DEGRADED" | "RECOVERING" | "DISCONNECTED"`) when scheduling (`ChartPane.tsx:2349, 5899`), when `setTimeout` fires (`agentStore.ts:3745-3772`), immediately before dispatch, and before applying.
  5. **Routing & Bounded Fallback:**
     - If pane has **no** `intrabar` indicator and `hasVisibleMtf` is true, `forming_tick` dispatches `fetchAgentMtfTables`. Mixed panes with `intrabar` indicators continue using full `loadPaneIndicators` under a separate measured budget.
     - Table-only patch merges `outputs.tables` into `indicatorsByPane[paneId]` **without** recreating series/zones/primitives arrays (preserving chart render stability).
     - If `res.context_revision > appliedRev`, `indicator_digests` mismatch, or pane is unhydrated, trigger **at most 1 bounded full-hydration fallback** tied to `(scopeKey, context_revision)` (re-checking eligibility before dispatch).

---

### 2.2 Pillar 2 — Coherent Per-Dataset Cache Invalidation Protocol (`DR-002`)

#### Dependency Table
| Consumer | Datasets Read | Quality & Read Horizon (Live Mode) | Calendar Boundary Key | Mutating Events That MUST Invalidate | Events Safely Ignored |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **BT7H Live (`_prepare_bt7h_eval_inputs`)** | `(provider, live_mode, contract_id, tf)` for `tf ∈ {1m, 5m, 15m, 405m}` | Half-open `[0, q_end)` where `q_end = latest_closed_bucket_end_utc(now_utc, "405m", root_symbol=root_symbol)`. **Loader change:** pass `end_ts = q_end - 1` when `effective_cursor is None` so pagination (`hit_ceiling`) cannot depend on bars `>= q_end`. | `q_end` (`latest_closed_bucket_end_utc` for `405m`) + retained `next_corrupted_start_ts` clock check. | Any `upsert_bars` / delete on `{1m,5m,15m,405m}` with `min_touched_ts < q_end`; any `record_coverage` / `quarantine_bar` / `clear_provider_gaps` / coverage split overlapping `[0, q_end)`; `q_end` advancing across `405m` close (incl. short session/DST). | `upsert_feed_watermark`, `upsert_dataset_metadata`, `hub_restriction_state`, and ordinary `1m/5m/15m` appends with `min_touched_ts >= q_end`. |
| **MTF Closed-Bar Cache (`_load_trend_magic_mtf_bars_for_tf`)** | `target_key`, `source_key`, `live_source_key` for `tf ∈ {15m, 45m, 135m, 405m}` | Closed bars up to `expected_closed_end_utc` + finalized source legs in active bucket (`source_bucket_open_utc`, `live_source_bucket_open_utc`). Replay bypasses this cache (`context_service.py:3981-3982`). | `expected_closed_end_utc`, `source_bucket_open_utc`, `live_source_bucket_open_utc`, `active_bucket_open_utc`. | Any `upsert_bars`, delete, `record_coverage`, `quarantine_bar`, or `clear_provider_gaps` on `target_key`, `source_key`, or `live_source_key`; source disappearance/fallback; bucket rollover. | `upsert_feed_watermark` and `1m` mutations when `1m` is not in `{target_key, source_key, live_source_key}`. |

#### Publication & Coherence Protocol
- **Single-Writer Topology:** `topstep-chart-app` backend is a single-process managed writer for `data/parquet/` and `data/metadata.db`. If an external maintenance script or file restore mutates storage out-of-band, either restart the backend (resetting in-memory caches) or set `AGENT_CACHE_STRICT_STAT_BYPASS=true` to fall back to conservative uncached/stat reads. Production semantics never rely on test-mock fallbacks.
- **`_DatasetVersionTracker` (`storage/` utility, timeframe-agnostic `ARCH-002`):**
  - Per dataset `(provider, live_mode, contract_id, timeframe)`: monotonic `version` + bounded monotonic stack `envelope: list[tuple[int, int]]` (`max_entries=256`, conservative oldest-pair compaction verified across 5,038,848 assertions).
  - **`ParquetStore` Publication Order:** Bump `_write_versions.record_mutation(min_touched_ts)` **immediately after `_atomic_replace_with_retry(tmp, target)` succeeds** and **before** `sqlite_store.upsert_dataset_metadata(...)`, ensuring a subsequent metadata error can never hide a committed Parquet change.
  - **`SqliteStore` Coverage Mutations:** Bump `_coverage_versions.record_mutation(min_touched_ts)` inside the same `_lock` transaction on every coverage/quarantine/provider-gap-clear mutation (`record_coverage`, `quarantine_bar`, `clear_provider_gaps`, `delete_coverage` — passing `min_touched_ts = interval_start_utc` or `None` on full clear). Exclude `upsert_feed_watermark` and `upsert_dataset_metadata`.
- **Pre/Post-Load Revalidation:** Both BT7H and MTF capture the full version tuple **before** async reads and **after** async reads; if versions changed in flight, do **not** insert into cache—retry within bounded budget (`max_attempts=3`), then return uncached or fail-closed (`DataQualityError` if quality is uncertain).

---

### 2.3 Pillar 3 — Bounded Compute Admission & Validated Storage/Executor Isolation (`DR-003`)

#### Unconditional in Packet 1 (Bounded Lifecycle)
- **Compute Admission Control & Single-Flight:** Add a bounded admission semaphore + max-queue cap (`AGENT_COMPUTE_MAX_CONCURRENT`, `AGENT_COMPUTE_MAX_QUEUED`) and per-key single-flight deduplication across both BT7H and MTF evaluation paths.
- **Overload & Disconnect Semantics:** Requests exceeding queue cap fail fast with typed `503 Service Unavailable` (client preserves last good table). Disconnected HTTP clients release their waiter immediately; queued work with zero waiters is cancelled; running work is drained and accounted for via metrics (`initiated`, `completed`, `canceled`, `rejected_overload`, `queue_wait_ms`, `service_ms`).

#### Conditional on Validation Spikes (Packet 1B Toggle-Gated)
- **Lock-Free Parquet Reads (`VAL-WIN-PARQUET`):** Keep existing serialized `ParquetStore.read_bars` / `resample_with_issues` / `resample` until `VAL-WIN-PARQUET` passes on Windows (zero corrupt snapshots, zero retry exhaustion under normal 4-reader load, ≥ 30% writer p95 improvement or `< 50 ms`, clean typed unavailability on injected exhaustion). Existing `_atomic_replace_with_retry` (`parquet_store.py:132-141`) is retained.
- **Dedicated Compute Executor (`VAL-EXEC-POOL`):** Route CPU-bound indicator work to a dedicated bounded `ThreadPoolExecutor` (with lifespan shutdown drain in `main.py`) only if `VAL-EXEC-POOL` demonstrates improvement or zero regression on `:00..:05` event-loop lag and `SqliteStore` write latency over Packet 1A + cache isolation alone.

---

### 2.4 Pillar 4 — Unified Ordered Close & Per-Contract Scoped Recovery (`DR-004`, `DR-005`)

#### 2.4.1 Unified Ordered Close Primitive (`bar_aggregator.py`, `DR-004`)
- Add optional `late_tick_grace_sec: int = 0` to `BarAggregator.__init__` (default `0` preserves existing tests; `LiveFeedService` passes `bar_close_flush_grace_sec`, default `2s`).
- Replace ad-hoc open-bar state with a single per-bucket record `_PendingBarState(bar: OHLCVBar, first_ts: float, last_ts: float, is_incomplete: bool)` stored in `_open_bars[stream_key]` and `_grace_open_bars[stream_key]`.
- **Single Finalization Rule (`_drain_due_grace_bars`):**
  - Close deadline for any bucket `b` is `deadline(b) = bucket_end_utc(b.time, tf) + late_tick_grace_sec`.
  - Both `process_tick` and `flush_closed_bars` call `_drain_due_grace_bars(stream_key, now_utc)` **first**.
  - In `process_tick`, when `bucket_ts > existing.time`:
    1. Always drain any existing `_grace_open_bars[stream_key]` first (regardless of whether `existing` will enter grace or close immediately — **eliminating the `[60, 0]` counterexample**).
    2. If `late_tick_grace_sec > 0` and `eff_now < deadline(existing)`: move `existing` (with `first_ts`, `last_ts`, `is_incomplete`) into `_grace_open_bars[stream_key]` and open the new bucket in `_open_bars[stream_key]`.
    3. Else: finalize and emit `existing` immediately, advancing `_last_closed_times[stream_key] = existing.time`.
  - When a late tick arrives with `bucket_ts < existing.time`:
    - Check `_grace_open_bars[stream_key]`: if `bucket_ts == grace.bar.time` and `eff_now < deadline(grace.bar)`:
      - Preflight finite-volume & `validate_ohlcv_bar` across affected TFs before mutating.
      - Update `grace.bar` using `first_ts`/`last_ts` ordering (`bar_aggregator.py:536-572`).
      - **Keep update internal** (do **not** emit a backward-in-time provisional bar event to chart consumers); the finalized OHLCV is persisted before being published once on close.
    - Else (at or past deadline `eff_now >= deadline`, or `bucket_ts <= _last_closed_times`): classify as `stale_local_bucket` as today.
  - All reset/seed/incomplete/REST-authoritative methods clear or supersede `_grace_open_bars` atomically; recovery replay never re-opens historical bars into grace.

#### 2.4.2 Per-Contract Scoped Recovery & Consumer Decoupling (`live_feed_service.py`, `ChartPane.tsx`, `DR-005`)
- **Two-Layer Health Model:**
  - **Global Transport State:** `hub_connected`, `global_recovery_active`, `global_generation`.
  - **Per-Contract State:** `c_state.state` (`LIVE | RECOVERING | DEGRADED | DISCONNECTED`), `c_state.generation`, `c_state.recovery_task`, `c_state.pending_ticks` (bounded per-contract backlog & overflow flag).
  - Aggregate `_feed_state` remains truthful for top-level telemetry badge, while `/api/status` and WS `feed_status` expose per-contract states (`contracts[cid].state`, `scanner_ready_by_contract`).
- **Consumer Decoupling:**
  - `is_contract_live_alerts_enabled(contract_id)` (`live_feed_service.py:593-599`): returns `True` iff `self._hub.is_connected` and `not self._global_recovery_active` and `not self._recovery_overflowed` and `c_state is not None` and `c_state.state == "LIVE"` and `not c_state.local_overflowed`. Healthy contracts continue emitting Scanner alerts while 1 contract runs targeted recovery.
  - `ChartPane.tsx` & `agentStore.ts`: read `msg.contracts?.[contractId]?.state ?? msg.feed_state` (falling back to global `DISCONNECTED` when hub is down) so unaffected panes keep rendering and refreshing MTF tables without `Loading` flashes.
  - `watchdog_loop` (`live_feed_service.py:5186-5197`): when hub is connected and only specific contracts are `DEGRADED`, schedule per-contract recovery for those contracts only—do not call `_transition_all_contracts("RECOVERING")`.
- **Targeted Recovery Lifecycle & Global Takeover:**
  - `_handle_stale_local_buckets` bumps `c_state.generation`, transitions only `c_state.state = "RECOVERING"`, and launches `_run_contract_recovery(cid, c_state.generation)` sharing the global REST rate-limit cooldown / `429` circuit breaker.
  - Every post-await persistence, quarantine, status broadcast, and `resync_required(contract_id=cid)` checks `(self._generation, c_state.generation)`.
  - Global events (hub disconnect, auth refresh, manual resume, stop, mode change, contract removal) cancel and drain all `_contract_recovery_tasks` under a bumped global generation before starting global `_recovery_task`.

---

## 3. File Impact Matrix

| Checkpoint | Files |
| :--- | :--- |
| **Packet 1A** | `backend/app/api/routes_agent.py`, `backend/app/agent/context_service.py`, `frontend/src/api/client.ts`, `frontend/src/agent/agentStore.ts`, `frontend/src/chart/ChartPane.tsx`, `docs/features/README.md` + unit/UI tests |
| **Packet 1B** | `backend/app/storage/sqlite_store.py`, `backend/app/storage/parquet_store.py`, `backend/app/agent/context_service.py`, `backend/app/main.py` + `VAL-WIN-PARQUET` / `VAL-EXEC-POOL` spikes + tests |
| **Packet 2A** | `backend/app/engine/bar_aggregator.py`, `backend/app/services/live_feed_service.py` (grace wiring) + fake-clock ordered-close tests |
| **Packet 2B** | `backend/app/services/live_feed_service.py`, `frontend/src/chart/ChartPane.tsx`, `frontend/src/agent/agentStore.ts`, `docs/statecharts.md`, `docs/features/README.md` + scoped-recovery & takeover tests |

---

## 4. Implementation Sequence, Checkpoints & Rollback Matrix (`DR-006`)

Two external S-L-P Task Packets, executed through 4 independently measurable, reversible internal checkpoints:

| Checkpoint | Scope | Observable Pass Criteria (Fixture-Based) | Independent Rollback Trigger & Action |
| :--- | :--- | :--- | :--- |
| **Packet 1A** · Trigger, Arbiter & MTF Endpoint | Dedicated `/indicators/mtf-table`, unified frontend arbiter, `DEGRADED` guards, cross-route `evaluation_seq`, bounded admission & disconnect cancellation. | All `DR-001` tests pass; `0` full `/indicators` GET from steady no-intrabar forming ticks; nominal ceiling `<= 24 req/pane/min` at `2.5s`; mixed intrabar panes retain separate measured budget; warm live table `p95 < 30 ms` and `0` Parquet/SQLite reads (cold/replay/boundary reported separately); series/primitives untouched on table-only patch. | Route `forming_tick` back to legacy `/indicators` while keeping `DEGRADED` guards & admission controls. Any `F08` leakage, stale overwrite, or unbounded admission blocks Packet 1A. |
| **Packet 1B** · Cache Publication & Validated Storage/Compute | Per-dataset version trackers, BT7H `end_ts = q_end - 1` alignment, pre/post-load revalidation; conditional `VAL-WIN-PARQUET` & `VAL-EXEC-POOL` toggles. | All `DR-002`/`DR-003` tests pass; `100%` BT7H hit rate on eligible stable-minute cohort (excluding cold, true mutations, `405m` boundary, replay); `> 99%` eligible warm MTF hits; `:00..:05` event-loop lag `p95 < 25 ms, max < 80 ms`, SQLite write `max < 20 ms`; `VAL-WIN-PARQUET` & `VAL-EXEC-POOL` pass before enabling toggles. | Disable optimized cache (`AGENT_CACHE_STRICT_STAT_BYPASS=true`) on any invalidation mismatch; revert lock-free reads or separate executor independently if either spike or gate fails. |
| **Packet 2A** · Unified Ordered Close & Grace | `BarAggregator` `_grace_open_bars`, `_drain_due_grace_bars`, `_open_bar_ts_bounds`, internal-only late `:59` merge. | All `DR-004` fake-clock tests pass (incl. `t=:59` → `t=:00` → late `:59` inside/at/after deadline, delayed watchdog + `t=180` skipped bucket, reversed/equal timestamps, incomplete/REST-confirmed, replay parity, persist failure/retry); strictly monotonic `_last_closed_times`; `0` false `stale_local_bucket` on healthy 4-pane burst. | Set `late_tick_grace_sec=0` (keeps proven watchdog grace) after draining staged bars. Any duplicate close, out-of-order close, or replay mismatch blocks Packet 2A. |
| **Packet 2B** · Per-Contract Scoped Recovery | Two-layer health model, per-contract recovery tasks, decoupled `is_contract_live_alerts_enabled` / `ChartPane` / `watchdog_loop`, fenced global takeover. | All `DR-005` fault-injection tests pass: `MES` stale keeps `MNQ/MYM/MGC` `LIVE` (continuous ticks, Scanner alerts enabled, no pane `Loading`/suppression); simultaneous faults, `429`, local overflow, quarantine→heal, and global disconnect/auth-refresh takeover leave `0` late writes/broadcasts. | Feature-flag back to global recovery coordinator through tested cancel/drain path. Any post-takeover write, lost tick, or unsafe alert blocks Packet 2B. |

---

## 5. Regression & Verification Coverage
- **Backend:** `test_trend_magic_indicator.py` (DR-001/002), `test_parquet_store.py` (`VAL-WIN-PARQUET` & post-replace version bump), `test_bar_aggregator.py` (DR-004 counterexamples & invariants), `test_signalr_recovery_f03.py` (DR-005 scoped recovery & global takeover).
- **Frontend:** `agentUi.test.tsx` (DR-001 arbiter ordering, `DEGRADED` timer suppression, bounded fallback, per-contract status in `ChartPane`).
- **Release Gates (Per Packet):** `build_verifier.py` exit `0`, 2-pass `codex_room_review.py` on exact candidate SHA with `0` blocking findings, `receipt.py` exit `0`, frontend rebuild (`npm run build`), and clean server restart.

---

## 6. Owner-Authorized Live Acceptance (Post-Merge)
Only after both packets pass all repository gates and receive explicit Owner authorization for live-market observation:
- Record exact candidate SHA, hardware/OS stack, market window, and stdout/stderr log capture.
- Run **30-minute 4-pane live soak** (`MES/MNQ/MYM/MGC @ 135m` + BT7H + Session Breaks + Trend Magic, `TM Table: On`), attributing any genuine external TopstepX outage separately from unexpected local recoveries:
  - `0` unexpected `Feed: DEGRADED/RECOVERING` or `Scanner: DEGRADED` transitions.
  - `0` unexpected `stale_local_bucket` rows (and measure raw `:59` upstream jitter to confirm `2s` vs `3s` grace).
  - `:00..:05` event-loop lag `p95 < 25 ms, max < 80 ms`, SQLite write `max < 20 ms`, warm MTF `p95 < 30 ms`.
