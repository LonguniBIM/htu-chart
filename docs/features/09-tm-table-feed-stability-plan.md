# Technical Spec & Implementation Plan: `TM Table: On` Live Feed Stability (4-Pillar Fix)

> **Status:** Approved by Project Owner (documentation finalized; no production code modified yet).
> **Root-Cause Reference:** `TM Table: On` (`405m/135m/45m/15m` Trend Magic MTF Table across 4 live panes) → `LIVE → RECOVERING → DEGRADED → RECOVERING` loop, `Scanner: DEGRADED`, and chart `Loading`.
> **Rollout Strategy:** 2 sequential S-L-P Task Packets (`Packet 1`: Pillars 1 + 2 + 3; `Packet 2`: Pillar 4).

---

## 1. Problem Summary & Finalized Decisions

### Root-Cause Causal Chain
1. **Frontend Request Storm & Backend Over-Evaluation:** `forming_tick` fires 160 full `GET /api/agent/indicators` requests/min across 4 panes (re-evaluating BT7H, Session Breaks, and pane right-edge anchors every 1.5s), and does not suppress `forming_tick` during `DEGRADED` or inside pending `setTimeout` callbacks.
2. **Global Cache Thrashing Every Minute:** Both BT7H and MTF closed-bar caches include `_resolve_sqlite_metadata_fp()` (`os.stat` on `metadata.db-wal`), and BT7H includes `bucket_open_utc(now_utc, "1m")` + `fp_1m`. Every `:00..:02` minute close updates `feed_watermarks` and `1m.parquet`, invalidating 100% of caches across all 4 panes simultaneously and triggering BT7H retry churn (`p95 ≈ 4.3s`, `max ≈ 4.8s`).
3. **Storage Lock & Executor Contention:** `ParquetStore.read_bars` acquires the same exclusive per-dataset `asyncio.Lock` + `threading.Lock` as `upsert_bars` (blocking `LiveFeedService` `1m` writes for up to ~955ms), while indicator compute shares `asyncio`'s `default_executor` with `LiveFeedService` and `SqliteStore`.
4. **Zero-Grace `process_tick` Close + Global Blast Radius:** `BarAggregator.process_tick` hard-closes the `1m` bar immediately on the first `:00/:01` tick (ignoring `bar_close_flush_grace_sec`), and a single `stale_local_bucket` calls `_transition_all_contracts("RECOVERING")`, tearing down all 4 contracts, Scanner, and chart panes.

### Finalized Decisions (Approved)
| Decision Area | Approved Choice |
| :--- | :--- |
| **MTF Refresh Endpoint (Pillar 1)** | Dedicated `GET /api/agent/indicators/mtf-table` returning `tables_by_indicator_id` (`0` Parquet/SQLite reads in steady state), `MTF_FORMING_TICK_MIN_INTERVAL_MS = 2500`, and `DEGRADED` suppression in both `ChartPane.tsx` and `agentStore.ts` `setTimeout`. |
| **Cache Invalidation (Pillar 2)** | Replace global `metadata_db_fp` & `1m` bucket with per-dataset monotonic cutoff-aware version counters in `SqliteStore` and `ParquetStore` (strictly fail-closed for `R04`/`F08`, timeframe-agnostic in `storage/`). |
| **Storage & Compute Isolation (Pillar 3)** | Lock-free atomic Parquet reads with bounded Windows `PermissionError` retry + dedicated `ThreadPoolExecutor(max_workers=2)` owned by `ChartContextService`. |
| **Grace Window & Recovery Scope (Pillar 4)** | Reuse `bar_close_flush_grace_sec` (`2s`, configurable `2–3s`) for `_grace_open_bars` in `BarAggregator.process_tick`; scope `_handle_stale_local_buckets` to per-contract recovery instead of `_transition_all_contracts("RECOVERING")`. |
| **S-L-P Rollout** | 2 sequential Task Packets: **Packet 1** (Pillars 1 + 2 + 3) followed by **Packet 2** (Pillar 4). |

### Non-Negotiable Invariants
- **Hard Read-Only Prop Firm (`SEC-001`):** Zero order/position/account endpoints or user hub subscriptions.
- **Zero-Secret-in-Browser (`SEC-002`):** No tokens/keys leaked in responses or frontend state.
- **Replay Cursor Isolation (`F08`):** MTF table refresh and cache keys must never leak post-cursor bars in replay mode.
- **Fail-Closed Corrupted Coverage (`R04`):** Any historical backfill or `CORRUPTED` quarantine touching a closed bar must invalidate affected BT7H/MTF caches immediately.
- **CME Globex Session Calendar (`R05`):** All bucket boundaries remain `America/New_York` 18:00-aligned via `session_calendar.py`.
- **Layer Boundaries (`ARCH-001..004`):** `storage/` remains timeframe-agnostic (no `405m` hardcoding in `SqliteStore`/`ParquetStore`); `engine/` remains pure.
- **Upstream Fork (`ARCH-006`):** Zero edits to `../lightweight-charts/`.

---

## 2. Detailed Specification by Pillar

### Pillar 1 — Lightweight MTF Table Refresh Path & Frontend `DEGRADED` Guard

#### 1.1 Backend Endpoint & Service Method
- **New Endpoint** in `backend/app/api/routes_agent.py`:
  - `GET /api/agent/indicators/mtf-table?workspace_id=default&pane_id=<id>`
  - Protected by `require_session` + `_require_agent_enabled(settings)` (identical auth/security posture to `GET /api/agent/indicators`).
  - **Response Schema:**
    ```json
    {
      "workspace_id": "default",
      "pane_id": "pane-1",
      "context_revision": 42,
      "replay_cursor_time": null,
      "replay_cutoff_utc": null,
      "tables_by_indicator_id": {
        "agent-trend-magic-20-5": [ /* AgentTableOutput[] */ ]
      }
    }
    ```
- **New Service Method** `ChartContextService.get_pane_mtf_tables(workspace_id, pane_id)` in `backend/app/agent/context_service.py`:
  - Snapshots pane scope, `context_revision`, `replay_cursor_time`, and only active indicators that produce a Trend Magic MTF table.
  - Evaluates **only** the MTF table (`405m, 135m, 45m, 15m`) using `_mtf_closed_bar_cache` + `open_bar_provider` (in-memory).
  - **Explicitly skips:** BT7H evaluation, Session Breaks evaluation, non-MTF custom indicators, `_resolve_pane_right_edge_anchor` Parquet scans, and full pane-TF bar loads.
  - Steady-state I/O cost: **0 Parquet reads, 0 SQLite queries**.
  - Respects F08: if `replay_cursor_time` is active, evaluates strictly against `replay_cutoff_utc` (identical causal rules to `list_indicators`).

#### 1.2 Frontend Refresh Routing & `DEGRADED` Suppression
- `frontend/src/api/client.ts`:
  - Add `fetchAgentMtfTables({ workspaceId, paneId, signal })` calling `GET /api/agent/indicators/mtf-table`.
- `frontend/src/agent/agentStore.ts`:
  - Raise `MTF_FORMING_TICK_MIN_INTERVAL_MS` from `1500` to `2500` ms.
  - Add `refreshPaneMtfTables(paneId)` with single-flight coalescing (`paneMtfRefreshInFlight`), stale-epoch/scope guards, and replay-cursor validation (`filterAgentOutputsByReplayCursor`).
  - On response:
    - If `res.context_revision > prevRev` or pane indicators are not yet hydrated, fall back once to `loadPaneIndicators(paneId, { forceReload: true })` to sync full indicator state.
    - Otherwise, patch only `outputs.tables` on matching indicators in `indicatorsByPane[paneId]` (preserving existing series/zones/primitives without triggering chart redraws).
  - Route `requestPaneIndicatorsRefresh(paneId, { reason: "forming_tick" })`:
    - If pane has **no** `intrabar` indicator and only needs MTF table updates (`hasVisibleMtf`), call `refreshPaneMtfTables(paneId)` instead of `loadPaneIndicators`.
  - **Fix `DEGRADED` leak in both trigger and timer:**
    - Check current `feedState` in `requestPaneIndicatorsRefresh` and inside the `setTimeout` callback (`agentStore.ts:3745-3772`). Abort `forming_tick` refresh whenever `feedState` is `"RECOVERING" | "DISCONNECTED" | "DEGRADED"`.
- `frontend/src/chart/ChartPane.tsx`:
  - Update both `forming_tick` guards (`ChartPane.tsx:2349` and `ChartPane.tsx:5899`) to block `"RECOVERING" | "DISCONNECTED" | "DEGRADED"`.

---

### Pillar 2 — Per-Dataset Version Counters (Eliminating Cache Thrashing Safely)

#### 2.1 Monotonic Cutoff-Aware Version Envelope (Storage-Layer Utility)
To keep `SqliteStore` and `ParquetStore` timeframe-agnostic (`ARCH-002`) while proving **zero stale reads** for both MTF and BT7H:
- Maintain a thread-safe helper `_DatasetVersionTracker` per dataset key `(provider, live_mode, contract_id, timeframe)`:
  - `version: int` — incremented monotonically on every mutation to this dataset.
  - `envelope: list[tuple[int, int]]` — monotonic stack of `(min_touched_ts_utc, version)` where both `min_touched_ts_utc` and `version` are strictly increasing.
  - On `record_mutation(min_touched_ts_utc: int | None) -> int`:
    - `version += 1`
    - If `min_touched_ts_utc is None` (full dataset reset/clear): clear envelope and push `(0, version)`.
    - Else: pop all entries with `entry_ts >= min_touched_ts_utc`, then push `(min_touched_ts_utc, version)`.
    - Memory bound (`max_entries = 256`): if `len(envelope) > 256`, collapse oldest two entries `(ts0, v0), (ts1, v1)` into `(ts0, v1)` (conservatively safe: can never under-invalidate or serve stale data).
  - Queries:
    - `latest_version(key) -> int`: returns current `version`.
    - `version_touching_before(key, cutoff_utc: int) -> int`: returns the `version` of the rightmost entry with `entry_ts < cutoff_utc` (or `0` if none).
- **Wiring in `backend/app/storage/sqlite_store.py`:**
  - Bump `_coverage_versions` **only** on coverage/quarantine mutations (`record_coverage`, `quarantine_bar`, `clear_coverage` / `delete_coverage` — passing `min_touched_ts = interval_start_utc` or `bar_time_utc`).
  - **Do NOT bump** on `upsert_feed_watermark`, `upsert_dataset_metadata`, `hub_restriction_state`, or unrelated tables.
  - Expose `get_coverage_version(key)` and `get_coverage_version_before(key, cutoff_utc)`.
- **Wiring in `backend/app/storage/parquet_store.py`:**
  - Bump `_write_versions` inside `upsert_bars` (passing `min_touched_ts = min(b.time for b in valid_bars)`) and on any delete/truncate (`min_touched_ts = None`).
  - Expose `get_dataset_version(key)` and `get_dataset_version_before(key, cutoff_utc)`.

#### 2.2 Cache Key Updates in `backend/app/agent/context_service.py`
- **BT7H Cache Key (`_build_bt7h_eval_inputs_cache_key`, `context_service.py:3215-3238`):**
  - **Remove:** `bucket_open_utc(now_utc, "1m")`, `metadata_db_fp`, and raw `os.stat` `fp_1m / fp_5m / fp_15m`.
  - **Keep:** `cutoff_405m = bucket_open_utc(now_utc, "405m")`.
  - **Add:** For each `tf in ("1m", "5m", "15m", "405m")`:
    - `parquet_store.get_dataset_version_before(ds_key, cutoff_405m)`
    - `sqlite_store.get_coverage_version_before(ds_key, cutoff_405m)`
    - *(Fallback to existing `os.stat` / `metadata_db_fp` only if a mock store in legacy unit tests does not expose the version methods.)*
  - **Effect:** Live `1m` bar closes at `:00..:02` have `min_touched_ts >= cutoff_405m`, so BT7H key is **100% invariant** across minute boundaries (0 misses, 0 retry churn). Any historical backfill or `CORRUPTED` quarantine touching `< cutoff_405m` immediately changes the key → **strictly fail-closed (R04)**.
- **MTF Closed-Bar Cache Key (`_build_mtf_closed_bar_cache_key`, `context_service.py:3814-3856`):**
  - **Remove:** global `metadata_db_fp`.
  - **Add:** `sqlite_store.get_coverage_version(k)` and `parquet_store.get_dataset_version(k)` for `target_key`, `source_key`, and `live_source_key` (none of which is `1m` for `15m/45m/135m/405m`).
  - **Effect:** `feed_watermarks` and `1m` writes never invalidate MTF closed-bar cache; cache refreshes only when a `15m/45m/135m/405m` bar closes or its dataset coverage changes.

---

### Pillar 3 — Storage Lock & Thread Executor Isolation

#### 3.1 Lock-Free Atomic Reads in `backend/app/storage/parquet_store.py`
- **Writers (`upsert_bars`):** Continue acquiring per-dataset exclusive `asyncio.Lock` + `threading.Lock` so concurrent writes serialize cleanly and commit via atomic temp-file + `os.replace(tmp, target)`.
  - Ensure atomic `os.replace` on Windows has bounded retry on transient `PermissionError` (5 retries × 10–30ms backoff) if a concurrent reader briefly holds the file handle.
- **Readers (`read_bars`, `resample_bars`):**
  - **Remove** `_run_locked(key, ...)` and `_get_thread_lock(key)` from `_read_bars_sync` / `read_bars` / `resample_bars` (`parquet_store.py:488-530`).
  - Read directly from the immutable snapshot at `target` (Polars eager read closes the handle immediately), with bounded retry (3 retries × 10–25ms) on transient Windows `PermissionError`.
- **Effect:** `LiveFeedService.upsert_bars` on `(contract, 1m)` is **never** blocked behind an indicator `read_bars`.

#### 3.2 Dedicated Compute Executor in `backend/app/agent/context_service.py`
- Instantiate a dedicated `concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="agent-compute")` in `ChartContextService.__init__` (with `close()` hooked into FastAPI lifespan shutdown in `backend/app/main.py`).
- Route indicator/BT7H/MTF CPU-bound evaluation off `asyncio.to_thread` (shared default executor) onto `loop.run_in_executor(self._compute_executor, ...)`.
- **Effect:** Indicator compute cannot saturate `default_executor` or starve `LiveFeedService` / `SqliteStore` I/O threads.

---

### Pillar 4 — `BarAggregator` Grace Window & Per-Contract `stale_local_bucket` Recovery

#### 4.1 Late-Tick Grace Window in `backend/app/engine/bar_aggregator.py`
- Add optional constructor parameter `late_tick_grace_sec: int = 0` (default `0` preserves 100% backward compatibility for existing unit tests; `LiveFeedService` passes `bar_close_flush_grace_sec`, default `2`s, configurable `2–3s`).
- Add `_grace_open_bars: dict[StreamKey, OHLCVBar]` (and `_grace_bar_incomplete: set[StreamKey]`).
- **In `process_tick` (`bar_aggregator.py:475-505`):**
  - When `existing` is open and `bucket_ts > existing.time`:
    - Compute `bar_end = bucket_end_utc(existing.time, tf)`.
    - If `self._late_tick_grace_sec > 0` and `eff_now < bar_end + self._late_tick_grace_sec`:
      - If an older bar is already in `_grace_open_bars[stream_key]`, finalize and emit that older grace bar first.
      - Move `existing` into `_grace_open_bars[stream_key]` (do **not** set `_last_closed_times[stream_key]` yet).
      - Open the new bar at `bucket_ts` in `_open_bars[stream_key]` as normal.
    - Else: close and emit `existing` immediately (existing behavior).
  - When a tick arrives with `bucket_ts < existing.time`:
    - Check `_grace_open_bars.get(stream_key)`: if `grace_bar is not None` and `bucket_ts == grace_bar.time` and `eff_now < bucket_end_utc(grace_bar.time, tf) + self._late_tick_grace_sec`:
      - Merge the late `:59` tick cleanly into `grace_bar` (OHLCV update, finite volume check) and emit an open/provisional update — **no `stale_local_bucket` triggered**.
    - Otherwise: record `stale_local_bucket` exactly as today.
- **In `flush_closed_bars`:**
  - Finalize and emit any bar in `_grace_open_bars` whose `bucket_end_utc(bar.time, tf) <= now_utc` (note `watchdog_loop` already passes `now_utc = now_ts - bar_close_flush_grace_sec`), setting `_last_closed_times[stream_key] = bar.time` and removing it from `_grace_open_bars`.
  - Invariant: each bar is closed & emitted **at most once**; reset/seed/incomplete-marking methods also clear `_grace_open_bars` cleanly.

#### 4.2 Per-Contract Scoped Recovery in `backend/app/services/live_feed_service.py`
- Refactor `_handle_stale_local_buckets` (`live_feed_service.py:4281-4318`):
  - Instead of `_bump_generation_and_cancel_live_tasks()` + `_transition_all_contracts("RECOVERING")`, transition **only `c_state`** (`contract_id`) to `"RECOVERING"`, recompute aggregate state, and schedule targeted recovery for `contract_id` only.
  - Introduce per-contract recovery task map `_contract_recovery_tasks: dict[str, asyncio.Task[None]]` (or parameterize `_recovery_loop` to accept `target_contract_ids: frozenset[str] | None = None`):
    - Buffers incoming ticks **only** for `contract_id` while the other 3 contracts remain `LIVE` (continuous ticks, Scanner stays `LIVE` for unaffected symbols, no `resync_required` / `Loading` flash on unaffected panes).
    - Runs REST reconcile + replay drain **only** for `contract_id` (1× REST cost instead of 4×), then transitions `contract_id` back to `LIVE` (or `DEGRADED` if unhealed).
    - Global recovery events (SignalR disconnect, auth refresh, manual reconnect) cancel any active per-contract recovery tasks before running the existing global `_recovery_task`.

---

## 3. File Impact Matrix

| Layer | File | Summary of Change |
| :--- | :--- | :--- |
| Storage | `backend/app/storage/sqlite_store.py` | Add `_DatasetVersionTracker` for coverage/quarantine mutations; expose `get_coverage_version` & `get_coverage_version_before`. |
| Storage | `backend/app/storage/parquet_store.py` | Add `_DatasetVersionTracker` for `upsert_bars`/delete; make `read_bars`/`resample_bars` lock-free with Windows atomic-replace retry. |
| Agent | `backend/app/agent/context_service.py` | Add `get_pane_mtf_tables`, update BT7H & MTF cache keys to per-dataset versions, add dedicated `ThreadPoolExecutor(max_workers=2)`. |
| API / App | `backend/app/api/routes_agent.py`, `backend/app/main.py` | Add `GET /api/agent/indicators/mtf-table`; close `context_service` compute executor on lifespan shutdown. |
| Engine | `backend/app/engine/bar_aggregator.py` | Add `late_tick_grace_sec` & `_grace_open_bars` so `:59` ticks arriving within grace window after `:00` merge cleanly without `stale_local_bucket`. |
| Live Feed | `backend/app/services/live_feed_service.py` | Pass `late_tick_grace_sec` to `BarAggregator`; scope `_handle_stale_local_buckets` to per-contract recovery instead of `_transition_all_contracts`. |
| Frontend | `frontend/src/api/client.ts`, `frontend/src/agent/agentStore.ts`, `frontend/src/chart/ChartPane.tsx` | Add `fetchAgentMtfTables` & `refreshPaneMtfTables`, raise throttle to `2500ms`, block `forming_tick` on `DEGRADED` in both listener and `setTimeout`. |
| Docs | `docs/features/README.md`, `docs/statecharts.md` | Updated in the respective implementation commits to reflect `GET /api/agent/indicators/mtf-table` and per-contract `stale_local_bucket` recovery. |

---

## 4. S-L-P Rollout Sequence (2 Sequential Task Packets)

1. **Packet 1 — Load, Cache & Storage Isolation (Pillars 1 + 2 + 3):**
   - Files: `sqlite_store.py`, `parquet_store.py`, `context_service.py`, `routes_agent.py`, `main.py`, `client.ts`, `agentStore.ts`, `ChartPane.tsx`, `docs/features/README.md`, and unit/integration tests.
   - *RED→GREEN proofs:*
     - `1m` write + `feed_watermarks` update does **not** invalidate BT7H or MTF cache; historical backfill / `CORRUPTED` coverage `< 405m_open` **does** invalidate BT7H (fail-closed `R04`).
     - `GET /api/agent/indicators/mtf-table` performs 0 Parquet/SQLite reads in steady state and respects `F08` replay cursor.
     - Concurrent `ParquetStore.read_bars` does not block `upsert_bars` on `(contract, 1m)`.
     - Frontend `forming_tick` calls `/indicators/mtf-table` (0 full `/indicators` calls) and is suppressed when `feedState === "DEGRADED"` (including inside `setTimeout`).
2. **Packet 2 — `BarAggregator` Grace Window & Per-Contract `stale_local_bucket` Recovery (Pillar 4):**
   - Files: `bar_aggregator.py`, `live_feed_service.py`, `docs/statecharts.md`, `docs/features/README.md`, and unit/integration tests.
   - *RED→GREEN proofs:*
     - With `late_tick_grace_sec=2`, a `:59` tick arriving 1s after a `:00` tick merges into the `:59` bar without `stale_local_bucket` and emits exactly one closed bar on flush; a `:59` tick arriving after grace expiry still triggers `stale_local_bucket`.
     - A `stale_local_bucket` on `MES` recovers **only `MES`** while `MNQ`, `MYM`, `MGC` stay `LIVE` (zero `resync_required` on unaffected contracts, zero global generation bump).

---

## 5. Risks & Mitigations

| Risk | Mitigation |
| :--- | :--- |
| **`R04` Regression (Stale BT7H after backfill/quarantine)** | Cutoff-aware monotonic envelope guarantees any write/quarantine with `min_ts < cutoff_405m` bumps `version_touching_before`; proven by dedicated fail-closed unit test. |
| **`F08` Replay Leakage in `/indicators/mtf-table`** | `get_pane_mtf_tables` reuses `_resolve_replay_cutoff_utc` and frontend passes `outputs.tables` through `filterAgentOutputsByReplayCursor`. |
| **Windows `PermissionError` on lock-free Parquet read vs `os.replace`** | Bounded retry (10–30ms backoff) on both `os.replace` and `_read_table_sync`; Polars eager read closes handle immediately; stress-tested with concurrent reader/writer threads on Windows. |
| **Duplicate `bar_close` from `_grace_open_bars`** | Single canonical close helper moves bar out of `_grace_open_bars` and records `_last_closed_times` atomically; tested across normal tick, late tick, gap-skip tick, and watchdog flush paths. |
| **Per-contract recovery racing with global disconnect** | Global disconnect/auth-refresh cancels all `_contract_recovery_tasks` under the same coordinator lifecycle before starting global `_recovery_task`. |

---

## 6. Quantitative Acceptance Criteria (End-to-End Verification)

After both packets land (plus `build_verifier.py`, 2-pass Codex Room review, frontend rebuild, and server restart with stdout/stderr logging enabled):
1. **30-Minute Live Soak (`TM Table: On`, 4 panes `MES/MNQ/MYM/MGC @ 135m` + BT7H + Session Breaks + Trend Magic):**
   - **0** transitions to `Feed: DEGRADED` or `RECOVERING`.
   - **0** transitions to `Scanner: DEGRADED`.
   - **0** new `stale_local_bucket` rows in `data_quality_issues`.
2. **Minute-Boundary Latency (`:00..:05`):**
   - Event-loop lag: **p95 < 25 ms, max < 80 ms**.
   - `SqliteStore` write latency: **max < 20 ms**.
   - `ParquetStore.upsert_bars` wait on `read_bars`: **0 ms**.
3. **Cache & Endpoint Metrics:**
   - BT7H cache hit rate across `1m` closes: **100%**.
   - MTF closed-bar cache hit rate: **> 99%**.
   - `GET /api/agent/indicators/mtf-table` latency: **p95 < 30 ms**.
   - Full `GET /api/agent/indicators` calls from `forming_tick`: **0 req/min**.
