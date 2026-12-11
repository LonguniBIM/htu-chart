# SPEC/PLAN Counter-Review Report — TM Table Live Feed Stability (`TP-20261210-04`)

> **Review Cycle:** `TP-20261210-04` (Counter-Review to Sol-Medium Independent Review `HO-20261210-04`)
> **Baseline Commit SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (`main`)
> **Original Plan Documents (Preserved Untouched):**
> - Artifact: `implementation_plan.md` (SHA-256 `e4cb00c5e4e6b8f23ea3f0d4ba20f9bf357e8776d1def0e555869b4f39309206`)
> - Repo Copy: `docs/features/09-tm-table-feed-stability-plan.md` (SHA-256 `14749a614fdd1f8717f97580ddfe1b8d8fcdbbe0046e8641053ce80924f0c742`)
> **Candidate Revised SPEC & PLAN:** [09-tm-table-feed-stability-plan.candidate-v2.md](./09-tm-table-feed-stability-plan.candidate-v2.md)
> **Authority Scope:** Read-only counter-review and candidate documentation revision only. Zero production code, database, or runtime edits performed.

---

## Baseline Classification

| Category | Items from Original Plan (`f4a09d8a99b9`) | Status After Counter-Review |
| :--- | :--- | :--- |
| **Mandatory Product & Business Requirements** | Eliminate `TM Table: On` → `DEGRADED/RECOVERING` loop across 4 live panes (`MES/MNQ/MYM/MGC @ 135m`); preserve `TrendMagicMtfTable` live updates, BT7H, Session Breaks, Scanner, and Bar Replay. | Preserved unchanged. |
| **Security, Compliance & Operational Constraints** | `SEC-001` (Hard Read-Only Prop Firm), `SEC-002` (Zero-Secret-in-Browser), `F08` (Replay Cursor Isolation), `R04` (Fail-Closed Corrupted Coverage), `R05` (CME Globex 18:00 ET Calendar), `ARCH-001..006` (layer boundaries & untouched `../lightweight-charts/`). | Preserved unchanged; strengthened by `DR-002`, `DR-004`, `DR-005`. |
| **Previously Approved Technical Decisions** | Dedicated `GET /api/agent/indicators/mtf-table`; `2500ms` forming throttle; 2 sequential S-L-P packets; reusing `bar_close_flush_grace_sec` for `BarAggregator.process_tick`; lock-free Parquet reads + `ThreadPoolExecutor(max_workers=2)`. | **Reconsidered with evidence:** Lock-free Parquet reads and fixed `max_workers=2` moved behind explicit `VALIDATE` gates (`DR-003`); other decisions retained and hardened (`DR-001`, `DR-002`, `DR-004`, `DR-005`, `DR-006`). |
| **Engineering Defaults & Preferences** | Monotonic cutoff envelope (`max_entries=256`); internal packet checkpoint structure. | Refined to exact loader horizon matching (`DR-002`) and 4 reversible internal checkpoints `1A/1B/2A/2B` (`DR-006`). |
| **Unverified Assumptions** | Claimed runtime numbers (`4.3s` p95, `4.8s` max, `~955ms` read-lock wait), lock-free Windows `PermissionError` behavior under real `pq.read_table`, and 2.5s cadence sufficiency under live traffic. | Explicitly reclassified as unverified hypotheses / draft targets requiring fixture/benchmark validation (`DR-003`, `DR-006`). |

---

## A. Executive Assessment

1. **Overall Quality & Validity of the Independent Review:** Very high. All 6 findings (`DR-001` through `DR-006`) were independently verified against `f4a09d8a99b985526488c016bbd6997acca362b2` and exposed genuine correctness bugs, architectural blind spots, and unverified performance claims in our original draft.
2. **Major Weaknesses Confirmed in the Original Design:**
   - **Close-order corruption bug (`DR-004`):** Our original `process_tick` pseudocode only drained `_grace_open_bars` in the grace-entry branch; under a delayed watchdog + skipped bucket (`t=180`), it could emit `[60, 0]` and regress `_last_closed_times` to `0`. It also omitted `_open_bar_ts_bounds` (`bar_aggregator.py:536-572`) and backward-in-time provisional emission hazards.
   - **Aggregate-state coupling negating per-contract recovery (`DR-005`):** Even with per-contract recovery tasks, `_recompute_aggregate_state()` (`live_feed_service.py:615-629`) sets `_feed_state = "RECOVERING"` whenever *any* single contract is `RECOVERING`, which blocks `is_contract_live_alerts_enabled()` (`593-598`, `main.py:246`) for all 3 healthy contracts and suppresses forming updates in `ChartPane.tsx:4299-4314`.
   - **BT7H loader horizon vs cache key mismatch (`DR-002`):** `_closed_405m_quality_bounds` (`context_service.py:3028-3038`) uses `latest_closed_bucket_end_utc` (not `bucket_open_utc`), and `_read_bars_paginated_bounded` (`3081-3085`) passes `end_ts=None` in live mode—meaning live `1m` appends could still alter pagination truncation (`hit_ceiling`) unless the loader read horizon is bounded to `q_end - 1`.
   - **Full vs table-only response race (`DR-001`):** Same-revision out-of-order responses between `GET /api/agent/indicators` and `GET /api/agent/indicators/mtf-table` had no unified arbiter or ordering token.
3. **Original Decisions Remaining Technically Justified:**
   - Keeping **2 sequential S-L-P packets** (Packet 1: load/cache/storage isolation; Packet 2: close ordering + per-contract recovery).
   - Keeping a **dedicated lightweight `GET /api/agent/indicators/mtf-table`** route (rather than WebSocket push or full-route polling).
   - Keeping the **per-dataset monotonic cutoff-aware version tracker** (confirmed mathematically sound by the reviewer's exhaustive 5,038,848-assertion check, once aligned to exact loader horizons and atomic publication order).
4. **Most Valuable Improvements Adopted:**
   - Unified per-pane frontend refresh arbiter + cross-route evaluation ordering (`DR-001`).
   - Exact BT7H live read-horizon alignment (`end_ts = q_end - 1`) + pre/post-load version publication protocol (`DR-002`).
   - Gating unconditional lock-free Parquet reads and fixed worker-pool sizing behind reproducible Windows & executor qualification spikes (`DR-003`).
   - Single ordered finalization primitive `_drain_due_grace_bars` + internal-only late `:59` merge (`DR-004`).
   - Decoupling global transport health from per-contract recovery for Scanner alerts, `ChartPane`, and `watchdog_loop` (`DR-005`).
   - Splitting verification into 4 independently measurable, reversible checkpoints `1A/1B/2A/2B` (`DR-006`).
5. **Remaining Uncertainties & Risks:**
   - Windows `pq.read_table` vs `os.replace` handle-lifetime behavior under concurrent load (`VAL-WIN-PARQUET`).
   - Whether a dedicated `ThreadPoolExecutor` provides measurable improvement once `1A` + cache isolation eliminate minute-boundary recompute storms (`VAL-EXEC-POOL`).
   - Real-market `:59` trade jitter distribution (determines whether `bar_close_flush_grace_sec = 2s` vs `3s` is optimal).
6. **Overall Design Readiness:** **`READY_FOR_FINAL_REVIEW`** (with `VAL-WIN-PARQUET` and `VAL-EXEC-POOL` explicitly gated as mandatory pre-enablement validation spikes inside Packet 1B, and Owner confirmation requested for the two reconsidered decisions from the original approval).

---

## B. Recommendation Disposition Matrix

| Finding ID | Original Decision | Reviewer Recommendation | Disposition | Technical Rationale | Evidence | Expected Benefit | Risk / Cost | Next Action |
| :--- | :--- | :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **DR-001** | Dedicated `GET /api/agent/indicators/mtf-table`, separate `refreshPaneMtfTables`, `2500ms` throttle, block `DEGRADED`. | Unify full & table-only refresh under one per-pane arbiter, add cross-route evaluation ordering, bind single hydration fallback, define ASGI disconnect/waiter cleanup & error/empty semantics. | **ACCEPT** | Verified `ChartPane.tsx:2348-2361, 5883-5906` omit `DEGRADED`, `agentStore.ts:3745-3772` lacks feed check, and two independent refresh paths at the same `context_revision` can apply out-of-order. | Verified code: `routes_agent.py:390-410`, `context_service.py:4961-5054`, `agentStore.ts:3423-3776`, `ChartPane.tsx:2345-2361, 5883-5906`, `client.ts:90-153`. | Eliminates stale/out-of-order table overwrites, prevents fallback storms, cleanly separates no-intrabar vs mixed-pane budgets. | Moderate frontend state refactor in `agentStore.ts`; low runtime overhead. | Incorporate into Candidate v2 §2.1 (Packet 1A). |
| **DR-002** | Cutoff-aware version tracker with `bucket_open_utc(now_utc, "405m")` cutoff; bump on `upsert_bars` and coverage mutations; mock fallback. | Align cutoff to exact loader horizon (`latest_closed_bucket_end_utc`), bound live loader reads to match cutoff, define pre/post-load publication protocol before metadata writes, specify single-writer topology, remove mock fallback from prod semantics. | **ACCEPT** | Verified `context_service.py:3028-3038` uses `latest_closed_bucket_end_utc` (differs from `bucket_open_utc` on short sessions/weekends) and `3081-3085` passes `end_ts=None`, which can flip `hit_ceiling` on `1m` appends. `parquet_store.py:427-465` writes Parquet and SQLite separately. | Verified code: `context_service.py:3020-3100, 3215-3238, 3282-3350, 3814-3856`; `parquet_store.py:427-465`; reviewer's 5,038,848-assertion envelope check. | Guarantees strictly fail-closed `R04`/`F08` cache semantics with 100% eligible warm hits across minute boundaries (analytically derived; hit rate to be measured in 1B). | Small refactor of BT7H live loader `end_ts` bound + explicit publication hooks in `SqliteStore`/`ParquetStore`. | Incorporate into Candidate v2 §2.2 (Packet 1B). |
| **DR-003** | Unconditionally remove locks from `ParquetStore.read_bars`/`resample` + add `ThreadPoolExecutor(max_workers=2)` in `ChartContextService`. | Keep writer serialization & existing atomic replace retry; add bounded admission queue, single-flight, and ASGI disconnect cancellation; **qualify** lock-free Windows reads and dedicated worker pool via isolated spikes before enabling. | **ADAPT** *(+ `VALIDATE` gate)* | Verified `parquet_store.py:132-141` already has 5-attempt Windows replace retry, `_read_table_sync` (`251-261`) uses `pq.read_table`, and `context_service.py:985-1000` already tracks BT7H waiters. Unconditional lock removal on Windows risks `PermissionError` exhaustion if `pq.read_table` holds handles, and a 2-thread pool alone doesn't bound queued work. | Verified code: `parquet_store.py:132-141, 219-241, 251-261, 488-530`; `context_service.py:985-1000`. Unverified: Windows handle-contention tail latency. | Immediately bounds queued compute & abandoned work; prevents speculative Windows regression while proving whether lock-free reads/separate pool are actually needed. | Adds ~2h pre-enablement validation spike (`VAL-WIN-PARQUET`, `VAL-EXEC-POOL`); avoids potential production `PermissionError` outage. | Incorporate bounded admission in 1A/1B; gate lock-free reads & pool sizing on `VAL-WIN-PARQUET` / `VAL-EXEC-POOL` (§D & Candidate v2 §2.3). |
| **DR-004** | `_grace_open_bars` in `BarAggregator.process_tick` draining older grace bar only when entering grace; emit provisional update on late `:59` tick. | Use one ordered finalization primitive shared by `process_tick` and `flush_closed_bars`; drain expired/older grace bars in ALL branches; retain `_open_bar_ts_bounds` & incomplete flags; keep late `:59` merge internal (no backward provisional chart emit); persist before publish. | **ACCEPT** | Reviewer's counterexample (`t=60` → delayed watchdog → `t=180` closes `60` before `0`) is 100% valid against our original draft. Verified `bar_aggregator.py:536-572` tracks `_open_bar_ts_bounds`. Emitting an older provisional bar after a newer open bar breaks chart time monotonicity. | Verified code: `bar_aggregator.py:420-575`; `live_feed_service.py:5106-5123`; reviewer's `t=60/t=180` counterexample. | Eliminates out-of-order close corruption, preserves exact OHLCV `first_ts/last_ts`, prevents chart crashes on late `:59` ticks. | Slightly tighter state machine in `bar_aggregator.py`; zero extra runtime cost. | Incorporate into Candidate v2 §2.4.1 (Packet 2A). |
| **DR-005** | Scope `_handle_stale_local_buckets` to per-contract recovery task without changing aggregate status or downstream consumers. | Decouple global transport/fencing from per-contract state; update `is_contract_live_alerts_enabled`, `ChartPane` status consumption, and `watchdog_loop` DEGRADED retry; serialize per-contract ticks/persist/quarantine; define global takeover cancel/drain. | **ACCEPT** | Verified `live_feed_service.py:615-629` sets global `_feed_state="RECOVERING"` on 1 recovering contract, blocking alerts at `593-598` (`main.py:246`) and forming ticks at `ChartPane.tsx:4299-4314`. Also `watchdog_loop:5186-5197` triggers global recovery on aggregate `DEGRADED`. | Verified code: `live_feed_service.py:593-599, 615-629, 4281-4343, 5186-5197`; `main.py:245-247`; `ChartPane.tsx:4298-4316`. | Actually delivers isolated per-contract recovery so unaffected contracts stay `LIVE` for Scanner alerts and chart panes. | Touches `LiveFeedService` state machine + `ChartPane` per-contract status lookup; requires thorough fault-injection tests. | Incorporate into Candidate v2 §2.4.2 (Packet 2B). |
| **DR-006** | 2 packets with most thresholds evaluated together in a final 30-minute live soak; absolute `0 full GET` / `0 RECOVERING` / `0ms lock wait` claims. | Keep 2 external packets with 4 independently measurable, reversible internal checkpoints (`1A/1B/2A/2B`), scoped denominators (no-intrabar vs mixed, warm vs cold/replay, healthy vs fault-injected), and explicit rollback triggers. | **ACCEPT** | Verified original thresholds confounded all 4 pillars and contradicted mixed-intrabar panes and intentional global-fault recovery. | Verified against original plan §§4–6 and codebase mixed-pane support (`ChartPane.tsx:2353`). | Attributes performance gains cleanly to each change, ensures every optimization is independently reversible, and avoids false PASS/FAIL gates. | Minor additional instrumentation & fixture harness effort; high long-term reliability payoff. | Incorporate into Candidate v2 §§4–6. |

---

## C. Alternative Solution Comparison

### C.1 MTF Table Refresh Architecture (`DR-001`)
| Dimension | Original Plan | Reviewer Proposal | Selected (Accepted) |
| :--- | :--- | :--- | :--- |
| **Mechanism** | Dedicated `GET /api/agent/indicators/mtf-table` + separate `refreshPaneMtfTables` in `agentStore.ts`. | Dedicated GET (or lean projection) + **one per-pane arbiter** owning timer, coalescing, cancellation, and cross-route ordering. | **Dedicated `GET /api/agent/indicators/mtf-table` + unified per-pane arbiter** with monotonic `evaluation_seq` / `context_revision`. |
| **Correctness** | Vulnerable to same-revision race between full GET and MTF-only GET. | Strictly ordered; prevents stale overwrite and runaway fallback. | Strictly ordered; preserves series/zones/primitives on table-only patch. |
| **Performance** | Avoids BT7H/Session Breaks/anchor scans on forming ticks. | Same, plus bounded server-side admission & disconnect cancellation. | Same; nominal ceiling `24 req/pane/min` at `2.5s` for no-intrabar panes (measured in 1A). |
| **Complexity / Risk** | Low–Medium; hidden race risk. | Medium; clean single-owner state machine. | Medium; eliminates race without adding WebSocket push protocol complexity. |

*Why WebSocket push was not selected:* Adding server-pushed `mtf_table_update` over `/ws/market` expands `WsBroadcaster`, replay-isolation rules, and subscription lifecycle while still requiring Pillars 2, 3, and 4. Dedicated HTTP GET with a unified arbiter solves the problem cleanly within existing REST auth/F08 boundaries.

### C.2 Cache Invalidation Protocol (`DR-002`)
| Dimension | Original Plan | Reviewer Proposal | Selected (Accepted) |
| :--- | :--- | :--- | :--- |
| **BT7H Cutoff** | `bucket_open_utc(now_utc, "405m")` with unbounded live loader read (`end_ts=None`). | Exact match to loader's `latest_closed_bucket_end_utc`, bounding live loader read to `q_end - 1`, pre/post-load version capture. | **Exact `q_end = latest_closed_bucket_end_utc`** + live loader `end_ts = q_end - 1` + pre/post-load version validation. |
| **Publication Safety** | Version bumped inside `upsert_bars` (order vs SQLite metadata unspecified). | Bump Parquet version immediately after `os.replace` before SQLite metadata upsert; bump SQLite coverage version on all coverage/quarantine/provider-gap-clear writes. | **Atomic post-`os.replace` version bump** + explicit coverage/quarantine/clear bumps; single-writer topology documented. |
| **Correctness (`R04`)** | Edge-case mismatch on short sessions / pagination ceiling. | Strictly fail-closed across all calendar edges and partial failures. | Strictly fail-closed; retains `next_corrupted_start_ts` check and bounded retry. |

### C.3 Storage Read Contention & Compute Isolation (`DR-003`)
| Dimension | Original Plan | Reviewer Proposal | Selected (Adapted + `VALIDATE`) |
| :--- | :--- | :--- | :--- |
| **Parquet Reads** | Immediately make `read_bars`/`resample` lock-free. | Qualify Windows `pq.read_table` vs `os.replace` first; keep lock if handle contention fails tail/retry gates. | **Gate behind `VAL-WIN-PARQUET`:** keep serialized reads by default until barrier-held Windows spike passes zero-exhaustion & bounded-tail thresholds. |
| **Compute Pool** | Fixed `ThreadPoolExecutor(max_workers=2)` unconditionally. | Bound admission queue + per-key single-flight + ASGI disconnect cancellation first; measure whether separate pool improves feed metrics over 1A+cache. | **Ship bounded admission + single-flight + disconnect cleanup in 1A/1B**; gate separate pool behind `VAL-EXEC-POOL`. |

### C.4 Late-Tick Grace & Per-Contract Recovery (`DR-004`, `DR-005`)
| Dimension | Original Plan | Reviewer Proposal | Selected (Accepted) |
| :--- | :--- | :--- | :--- |
| **Close Ordering** | Drain grace only when creating a new grace bar; emit backward provisional update. | One ordered finalization primitive `_drain_due_grace_bars` called by both `process_tick` and `flush_closed_bars`; retain `ts_bounds`; keep late `:59` merge internal. | **Unified `_drain_due_grace_bars`** preserving `_open_bar_ts_bounds` & incomplete flags; internal-only late `:59` merge (no backward provisional emit). |
| **Recovery Scope** | Per-contract task only (left aggregate `_feed_state` coupling intact). | Decouple global transport from per-contract state across `is_contract_live_alerts_enabled`, `ChartPane`, and `watchdog_loop`; fence global takeover. | **Full per-contract decoupling** for alerts, pane refresh, and watchdog retries, with fenced global takeover cancel/drain. |

---

## D. Validation and Benchmark Plan

All validation activities below are **NOT_RUN** and use isolated, fixture-only local tests (zero live-market or TopstepX API calls, `SEC-001` compliant).

### Mandatory Pre-Enablement Validations (Before Enabling Conditional Packet 1B Toggles)

#### `VAL-WIN-PARQUET` — Windows Concurrent `pq.read_table` vs Atomic `os.replace` Qualification (`DR-003`)
- **Hypothesis:** Removing per-dataset read locks from `ParquetStore.read_bars` / `resample_with_issues` on Windows reduces `upsert_bars` writer wait to near-zero without inducing `PermissionError` retry exhaustion or corrupt snapshots.
- **Baseline:** Current serialized `ParquetStore` (`f4a09d8a99b9`, exclusive `asyncio.Lock` + `threading.Lock` on reads and writes).
- **Candidate:** Lock-free `read_bars` / `resample_with_issues` with eager `pq.read_table` + bounded read retry (3 attempts, 10–25ms) alongside serialized writers using existing `_atomic_replace_with_retry` (5 attempts, 20ms stepped backoff).
- **Environment & Workload:** Windows 10/11 local NTFS (same Python/PyArrow/Polars stack), disposable temp Parquet file (~193k rows matching `1m.parquet`), 1 writer thread executing 200 atomic `upsert_bars` writes concurrently with 4 reader threads executing continuous `read_bars` + 1 barrier-held reader scenario.
- **Metrics:** Writer end-to-end latency (`p50/p95/max`), OS `PermissionError` retry count (writer & reader separately), retry-exhaustion failures, snapshot integrity (Arrow metadata + row coherence).
- **Acceptance Thresholds (PASS):**
  - `0` corrupt snapshots and `0` retry-exhaustion failures under normal 4-reader load.
  - Under injected retry exhaustion, last good file remains intact and typed temporary-unavailability error is raised.
  - Writer `p95` latency improves by ≥ 30% (or stays `< 50 ms`) with no tail regression over baseline.
- **Time Budget & Dependencies:** 45–60 minutes; pytest + `tmp_path` only.
- **Decision Rule:** If **PASS**, enable lock-free reads in Packet 1B behind a clean toggle. If **FAIL**, retain serialized reads (or shorten critical section to file-copy-to-memory only) and re-verify.

#### `VAL-EXEC-POOL` — Dedicated Compute Executor vs Shared Default Executor (`DR-003`)
- **Hypothesis:** After Packet 1A (MTF-only endpoint + arbiter) and Packet 1B (per-dataset cache versions) are active, isolating indicator CPU compute onto a dedicated `ThreadPoolExecutor(max_workers=2)` with bounded admission reduces minute-boundary event-loop lag and `SqliteStore` write tail latency vs `asyncio`'s default executor.
- **Baseline:** Packet 1A + Packet 1B cache isolation running on default executor (with bounded admission queue + single-flight enabled).
- **Candidate:** Same workload routed to dedicated `ThreadPoolExecutor(max_workers=2)` with bounded admission queue and clean lifespan drain.
- **Environment & Workload:** Isolated 4-pane fixture (`MES/MNQ/MYM/MGC @ 135m` + BT7H + Session Breaks + Trend Magic), simulated `:00..:05` minute-close bursts + cold-cache burst + dropped HTTP client disconnects.
- **Metrics:** Event-loop lag (`p95/max`), `SqliteStore` write latency (`max`), executor queue depth, abandoned/canceled work count after HTTP disconnect, clean shutdown drain time.
- **Acceptance Thresholds (PASS):**
  - Bounded queue never exceeds configured cap; `0` leaked/orphaned tasks after shutdown.
  - Event-loop lag `p95 < 25 ms, max < 80 ms` and `SqliteStore` write `max < 20 ms` across `:00..:05` cohort, with measurable improvement or zero regression vs baseline.
- **Time Budget & Dependencies:** 45–60 minutes; depends on Packet 1A + 1B cache code in isolated test harness.
- **Decision Rule:** If **PASS**, retain dedicated executor with validated worker count. If **FAIL** or neutral with added complexity, keep bounded admission + single-flight on default executor and disable separate pool.

### Optional Post-Implementation / Owner-Authorized Live Validation
- **30-Minute Live Soak (Owner-Authorized Only):** Run after both packets pass `build_verifier.py` + 2-pass Codex Room review + `receipt.py`, with stdout/stderr logging enabled, measuring `:00..:05` lag, cache hit rates, and `:59` upstream jitter distribution `(received_utc - trade_timestamp_utc)` to tune `bar_close_flush_grace_sec` (`2s` vs `3s`).

---

## E & F. Proposed SPEC & Implementation PLAN Revision

The complete, self-contained **Candidate v2 SPEC & Implementation PLAN** incorporating all accepted and adapted findings (`DR-001` through `DR-006`) is authored at:
- [docs/features/09-tm-table-feed-stability-plan.candidate-v2.md](./09-tm-table-feed-stability-plan.candidate-v2.md)

The original approved document (`docs/features/09-tm-table-feed-stability-plan.md`) and artifact (`implementation_plan.md`) remain completely unmodified for comparison and rollback.

---

## G. Decision Log and Change Summary

| Category | Finding / Item | Traceability (SPEC / PLAN Sections Changed in Candidate v2) |
| :--- | :--- | :--- |
| **Accepted** | `DR-001` — Unified per-pane refresh arbiter, cross-route ordering, ASGI disconnect handling, scoped fallback. | Candidate v2 §§2.1, 3, 4 (Packet 1A), 6. |
| **Accepted** | `DR-002` — Exact BT7H `latest_closed_bucket_end_utc` horizon + `end_ts = q_end - 1` loader bound + pre/post-load publication protocol + single-writer topology. | Candidate v2 §§2.2, 3, 4 (Packet 1B), 5, 6. |
| **Adapted (+ `VALIDATE`)** | `DR-003` — Immediate bounded compute admission + single-flight + disconnect cleanup; lock-free Parquet reads & dedicated worker pool gated on `VAL-WIN-PARQUET` and `VAL-EXEC-POOL`. | Candidate v2 §§2.3, 4 (Packet 1B), 5, 6. |
| **Accepted** | `DR-004` — Single ordered `_drain_due_grace_bars` primitive, `_open_bar_ts_bounds` preservation, internal-only late `:59` merge, persist-before-publish. | Candidate v2 §§2.4.1, 3, 4 (Packet 2A), 5. |
| **Accepted** | `DR-005` — Decouple global transport from per-contract state across `is_contract_live_alerts_enabled`, `ChartPane`, and `watchdog_loop`; fenced global takeover. | Candidate v2 §§2.4.2, 3, 4 (Packet 2B), 5. |
| **Accepted** | `DR-006` — 4 reversible internal checkpoints (`1A/1B/2A/2B`), denominator-scoped targets, explicit rollback triggers, honest distinction of measured vs hypothesized metrics. | Candidate v2 §§4, 6. |
| **Rejected** | *(None — all 6 findings were verified against `f4a09d8a99b9`.)* | N/A |
| **Deferred** | WebSocket push-based `mtf_table_update` protocol (deferred unless Packet 1A HTTP load proves insufficient). | Candidate v2 §1. |
| **Previously Approved Decisions Reconsidered (Owner Confirmation Requested)** | 1. Moving unconditional lock-free Parquet reads & fixed `max_workers=2` behind `VAL-WIN-PARQUET` / `VAL-EXEC-POOL` gates (`DR-003`).<br>2. Narrowing `ChartPane` and `is_contract_live_alerts_enabled` to per-contract health during targeted recovery (`DR-005`). | Highlighted in Candidate v2 §1.2. |

---

## H. Final Readiness Assessment

- **Status:** **`READY_FOR_FINAL_REVIEW`** *(with conditional `VALIDATE` gates `VAL-WIN-PARQUET` and `VAL-EXEC-POOL` required before enabling lock-free Parquet reads or a dedicated compute pool inside Packet 1B)*.
- **Exact Remaining Actions Before Implementation Approval:**
  1. **Project Owner Review:** Confirm the two reconsidered decisions in Candidate v2 (`DR-003` conditional validation gates and `DR-005` per-contract health decoupling for Scanner/ChartPane).
  2. **Final Design Review (Round 1 of 3):** Transfer this counter-review report + [09-tm-table-feed-stability-plan.candidate-v2.md](./09-tm-table-feed-stability-plan.candidate-v2.md) back to the Independent Review thread (`TP-20261210-04`) to close `DR-001` through `DR-006`.
  3. **Promote Candidate & Execute S-L-P:** Upon Final Design Review pass and Owner sign-off, promote Candidate v2 to canonical plan and execute **Packet 1 (`1A` → `1B` + `VAL-WIN-PARQUET`/`VAL-EXEC-POOL`)** then **Packet 2 (`2A` → `2B`)** through the full S-L-P harness (`build_verifier.py`, 2-pass Codex Room review, `receipt.py`).
