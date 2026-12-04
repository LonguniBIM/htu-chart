# Specification (Candidate v4): BT_7H Rollover-Safe Local Research Archive, Authoritative Execution Contract & ML Evaluation System

> **Document Role:** Deliverable **E — Proposed SPEC Revision (`Candidate v4`)**  
> **Revision Status:** **`CANDIDATE_V4 — READY FOR FINAL DESIGN REVIEW ROUND 3 OF 3`**  
> **Repository Submission Anchor:** Prepared on `ba52997fe1a70568d9cd24055110cbce525922e2` (`main`); supersedes Candidate v3, v2, and v1 **only** upon Final Design Review PASS and separate Owner implementation authorization.  
> **Companion Candidate v4 PLAN (Deliverable F):** [bt7h-local-archive-ml-implementation-plan.candidate-v4.md](./bt7h-local-archive-ml-implementation-plan.candidate-v4.md)  
> **Round 2 Counter-Review Authority:** [bt7h-counter-review-r2-2026-12-05.md](./bt7h-counter-review-r2-2026-12-05.md) (`R5-A`, `R5-B`, `R5-C`, `IG-07`, `F01–F25`, `DR-NEW-01`, `DR-NEW-02`)  
> **Authority Notice:** This draft neither constitutes Reviewer design PASS nor authorizes `WP1` implementation or live dataset mutation.

---

## 1. Purpose, Hardware Scope & Read-Only Invariants

### 1.1 Objectives
1. **Immediate Rollover-Safe Market Preservation (`WP1A` Priority 1):** Atomically commit immutable `1m`, `5m`, and `15m` OHLCV Parquet snapshots per `(provider, live_mode, contract_id, timeframe, source_kind)` ahead of CME December `Z26` quarterly roll/expiry (`2026-12-10` conservative target; `2026-12-14` CME customary roll; `2026-12-18` expiration) and COMEX `MGC.G27`. Separate raw execution bars from derived same-time Panama continuous series (`WP2B`).
2. **Self-Contained Causal Strategy & Topstep Simulator (`WP3`):** Materialize strictly causal features (`feat_v1`, zero forward-excursion leakage) over `100%` complete support buckets and simulate determinate enabled policies under `topstep_50k_combine_dll1000_v1` (`16:05 ET` operational cutoff, `$1.22/$1.92` round-turn fees, chronological open-equity DLL/MLL path), outward integer tick grids, causal sizing-vs-fill anchor tracking, and fit-before-reservation portfolio arbitration.
3. **Bootstrap-Free Evaluation Campaigns & Conditional ML (`WP5`):** Execute `WP5A-Harness` deterministic shadow collection immediately after `WP3B` (unblocked by `WP3C` historical replay or `WP5A-Decision` empirical tests), governed by an operational Option A `campaign_eligibility_policy` with explicit `IG-07` selectors, SHA-256 hash-bound human approval, and feasibility-gated `1–3`-feature logistic modeling (`WP5B`).

### 1.2 Host Hardware, Physical Disk Topology & Idle Footprint (`NEW-01`, `R9`)
- **Host Hardware:** Windows 11 laptop, Intel Core `i7-14650HX` (`16C / 24T`, `24` logical CPUs), `15.71 GiB` physical RAM.
- **Planner-Reported Disk Mapping (`NEW-01`, `PLANNER_REPORTED`):** Local host queries reported `C:` (`413.01 GB`), `D:` (`250 GB`), and `E:` (`250 GB`) on one physical NVMe SSD (`Disk 0`, `953.87 GB`), with `4,005,742` bytes (`3.82 MiB`) combined `1m/5m/15m` raw Parquet + probe cache. Regardless of independent verification, the system **shall design conservatively assuming `D:` and `E:` share a single physical failure domain** (`D: -> E:` = logical local mirror; true `3-2-1` requires remote-confirmed off-device Tier-3 storage in `§2.4`).
- **Batch Execution Model (`R9`):** Embedded DuckDB + PyArrow + narrow Polars runs **solely inside bounded batch jobs with no always-on background database daemon between batch runs** (avoiding `1.5–4 GB` idle daemon RAM without claiming zero transient job memory).

### 1.3 Canonical Configuration, Isolation & Repo Hygiene (`F02`, `F03`, `AM-01`)
- **Code vs Data Separation:** Source code, versioned DuckDB DDL migrations, scheduler scripts, and `research/tests/` (`< 500 KB`) live inside `topstep-chart-app/research/`. All binary `.parquet`, `.duckdb`, `.duckdb.wal`, `.pkl`, `.joblib`, manifests, and `BT7H_RESEARCH_VENV` reside outside the repository and are guarded by `.gitignore` plus tracked-file audits.
- **Single Canonical Env Key (`F03`):** `BT7H_WAREHOUSE_DIR` (default `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse`), `BT7H_MIRROR_DIR` (default `E:\Backups\bt7h-research-warehouse`), `BT7H_GDRIVE_BACKUP_DIR` (Google Drive Sync Folder). Deprecated `RESEARCH_WAREHOUSE_DIR` fails unless normalized identically; mismatch aborts before any write.
- **Path & Filesystem Guard:** Fail fast if any target overlaps live `data/`, tracked repository paths, or each other. Mutable DuckDB files are forbidden on UNC/SMB/cloud-sync paths.
- **Isolated Lock & Runtime Hygiene:** Never mutate `backend/.venv/` or invoke live `backend/app/main.py` startup. Record `git_sha`, Python version, and pinned lock hash in every generation manifest.

### 1.4 Security, Prop-Firm Compliance & Layer Boundaries
- **Hard Read-Only TopstepX (`SEC-001`):** Strictly passive market data via `ALLOWED_READONLY_ENDPOINTS` (`backend/app/topstep/rest_client.py`). Forbidden trading, order, position, or user-hub interfaces remain banned everywhere.
- **Zero-Secret Persistence (`SEC-002`):** Auth tokens exist transiently in memory only during authorized healing and are never persisted to DuckDB, Parquet, manifests, or receipts.
- **Layer Purity (`ARCH-001..006`):** `../lightweight-charts/` remains untouched; pure backend math/calendar helpers are accessed via thin read-only research adapters.

---

## 2. Storage Architecture, Single Commit Point & Off-Device Recovery (`R1`, `R4`, `F01–F04`, `F06`)

### 2.1 Read-Only Source Capture Contract (`F02`)
1. **Zero `SqliteStore` Instantiation:** `research/archive/source_adapter.py` **SHALL NEVER** import or instantiate `backend/app/storage/sqlite_store.py`.
2. **WAL-Respecting Read-Only SQLite Snapshot:** Copy/query live `data/metadata.db` via read-only SQLite URI / bounded `sqlite3.Connection.backup()` honoring `WAL`/`SHM` semantics (never blind `?immutable=1` against live WAL). Release all live handles before hashing, validation, healing, or feature computation.
3. **Closed-Horizon Coherence Check:** Capture only closed bars (`bar_close_utc <= capture_horizon_utc`). Re-check source file stats/metadata bounds around copy; retry boundedly on live drift or flag `coherence_status = 'INCONSISTENT_SOURCE_DRIFT'` so downstream consumers fail closed.

### 2.2 Composite Identity & Sole Commit Event (`R1`, `F01`, `F03`)
1. **Composite Dataset Identity:** Every dataset, file row, roll ledger, feature row, and outcome row is scoped by **`(provider, live_mode, contract_id, timeframe, source_kind)`** (`source_kind IN ('native', 'derived_resampled', 'healed_merged')`). All native frames (`1m`, `5m`, `15m`) are stored as separate file rows with individual `SHA-256`, byte size, row count, `[min_time, max_time]`, and `capture_horizon_utc`.
2. **OS-Enforced Writer Lock:** Single OS-enforced cross-process lock (`locks/warehouse.lock`); PID metadata is informational only (never break locks on elapsed timers). Contending writers wait boundedly or exit `BUSY`.
3. **Single Atomic Commit Authority (`R1`):**
   - **Stage 1 (`STAGING`):** Write sorted, deduplicated `zstd` Parquet files to `staging/<gen_id>/...`, verify OHLCV invariants (`ohlcv.py`), compute file `SHA-256`s, and flush files. Move/link validated files into immutable `generations/<gen_id>/raw_contracts/...` and write `generations/<gen_id>/manifest.json.tmp` + `fsync`.
   - **Stage 2 (`COMMITTED` — Sole Commit Point):** Atomically replace `generations/<gen_id>/manifest.json.tmp -> generations/<gen_id>/manifest.json` via `os.replace`. **Publishing the finalized immutable `manifest.json` alone commits the generation.**
   - **Stage 3 (`ACTIVE` Selection Pointer):** Separately maintain `CURRENT.json` referencing the active committed `gen_id`. An existing valid explicit rollback selection in `CURRENT.json` is **never** silently overridden merely because a newer committed `manifest.json` exists on disk.
   - **Stage 4 (`PROJECTED`):** Update `warehouse.duckdb` and append `manifests/snapshot_ledger.jsonl` *after* manifest commit as rebuildable projections.
   - **Crash & Recovery Matrix (`V01-WP1A`, `V01`):** Pre-manifest orphans clean up safely without touching history; crashes between `manifest.json` commit and `CURRENT.json` / projections leave the generation deterministically `COMMITTED`, recover cleanly without overwriting earlier manifests, and log any explicit `CURRENT.json` repair.

### 2.3 Two-Stage Immutability: Snapshots vs. Finalization (`F04`, `REOPEN-1`)
- Every committed generation manifest is immediately immutable. Preservation snapshots start before `2026-12-10` and append tail bars into new monotonically sequenced generations.
- `contract_finalizations` records terminal status separately (`§4.1`), explicitly supporting unavailable terminal tails (`FINALIZED_INCOMPLETE_PROVIDER_GAP`) without blocking or overwriting prior valid captures (`V01`). Historical corrections append a new committed generation linking `supersedes_generation_id`, reason, and provenance; **`--force-reverify` destructive overwrites are permanently removed** and `verify`/`reverify` are read-only.

### 2.4 Logical Mirror (`E:`) & Two-State Off-Device Google Drive Backup (`R4`, `F06`, `OWNER-4`)
- **Local Logical Mirror (`D: -> E:`):** `mirror` pins a committed `manifest.json`, stages files on `E:`, snapshots quiescent/checkpointed DuckDB (`CHECKPOINT` + closed handle) or rebuilds catalog from manifests, verifies `SHA-256` + query integrity before updating `E:` recovery pointer, retains `>= 1` prior good generation, and passes clean-directory restore (`V04`).
- **Two-State Tier-3 Off-Device Backup (`OWNER-4` — `R4`):**
  - **`LOCAL_EXPORT_READY`:** Validated non-destructive versioned archive written into local Google Drive Sync Folder (`BT7H_GDRIVE_BACKUP_DIR`; mutable `warehouse.duckdb` files strictly banned inside sync folder; zero deletion propagation from staging).
  - **`REMOTE_CONFIRMED`:** Requires explicit evidence identifying the uploaded remote Drive object/version ID and verified content integrity matching the pinned generation manifest (`pending`/`paused`/`errored` desktop sync never claims Tier-3 completion and retains the prior confirmed point).
  - **Hardware-Redundancy Acceptance (`IG-03` / `V04-REMOTE`):** Requires downloading a selected `REMOTE_CONFIRMED` generation independently and restoring it cleanly without relying on local `D:` or `E:` files.

---

## 3. Coverage Accounting, `100%` Required Support Windows & Budget Coordination (`R2`, `F05`)

1. **Global Archive Denominator:** Over declared `[requested_start_utc, capture_horizon_utc)` against root-specific CME Globex open-session buckets (`session_calendar.py`):
   $$\text{coverage\_pct} = \begin{cases} \text{NOT\_APPLICABLE}, & \text{expected\_open\_buckets} = 0 \\ 100 \times \frac{\text{valid\_observed\_expected\_buckets}}{\text{expected\_open\_buckets}}, & \text{expected\_open\_buckets} > 0 \end{cases}$$
   Classify all missing intervals explicitly (`OPEN_UNHEALED`, `CONFIRMED_EXCHANGE_CLOSURE`, `CONFIRMED_PROVIDER_UNAVAILABLE`, `HEALED_BY_BACKFILL`) and log row errors in `bar_integrity_failures`. Never use `provider_gap=false`/`truncated=false` from `_paginate_bars_loop` (`rest_client.py:202-344`) as proof of completeness. Preserve incomplete raw snapshots (`< 99.0%`) with `INCOMPLETE` flags; terminal `FINALIZED_COMPLETE` classification requires `>= 99.0%` global native `1m/15m` coverage and zero unresolved provenance conflicts.
2. **Enforceable `100%` Per-Window Feature/Label Eligibility (`R2`):** Any `causal_signal_features` row or `action_outcomes` label is **eligible iff `100%` of its required expected open-session source buckets are valid** (e.g., `134/135 = 99.26%` fails closed as `INELIGIBLE_SUPPORT_GAP` / `DATA_UNRESOLVED`), unless an explicit mathematically invariant rule is pre-declared.
3. **Coordinated Network Healing (`R2`):** `backend/app/topstep/rest_client.py:107-117` uses an instance-local `asyncio.Semaphore` rather than a cross-process ProjectX `50 req/30s` time-window coordinator. Therefore, research-local throttling (with bounded max-request/max-wall-time caps and HTTP `429` `Retry-After` jittered backoff) **SHALL NOT** be claimed as an aggregate guarantee while the chart app runs concurrently. Concurrent `--heal-gaps` execution requires an identified aggregate budget coordinator; otherwise return **`HEAL_DEFERRED_NO_SHARED_BUDGET`** cleanly or run strictly in a verified non-concurrent window. Local Parquet capture and validated staging imports always proceed unaffected.

---

## 4. Contract Lifecycle Horizon & Causal Continuous Series (`R3`, `F07`, `F08`)

### 4.1 Horizon-Driven Finalization & Dated Provider Evidence (`R3`)
- Track separate sourced fields in `contract_lifecycle`: `freeze_target_utc` (`2026-12-10` for `Z26`), `exchange_roll_date` (`2026-12-14` CME customary index roll), `expiration_date` (`2026-12-18 09:30 ET` index expiry; CME third-last business day rule for COMEX `MGC`), `first_notice_date` (`2027-01-29` for `MGC.G27`), and `provider_retirement_utc` (`UNKNOWN` until observed).
- **Terminal Finalization Rule (`R3`):** Contract finalization derives from sourced **`terminal_target_utc`** paired with explicit **`terminal_policy`** (`POST_EXPIRY_COMPLETE` vs `FND_LIMITED_RESEARCH_HORIZON`). `MGC.G27` FND (`2027-01-29`) **shall not** be hardcoded as post-expiry contract completion; eligible tail capture continues through `terminal_target_utc`. TopstepX's observed `~60-day` retrieval horizon and search retirement are documented strictly as **dated provider/account observations (`2026-12-04`)**, not universal provider guarantees.

### 4.2 Same-Time Overlap Panama Basis & Invertible Mapping (`F08`, `R5`)
- Estimate additive roll basis strictly in `WP2B` at a liquid common UTC timestamp `t*` (`basis = close_new(t*) - close_old(t*)`), requiring **both** `overlap_bar.bar_close_utc <= roll_decision_utc` AND `overlap_bar.source_available_at_utc <= roll_decision_utc`, with invertible mapping (`raw_price = adjusted_price - cumulative_offset`) verified before tick rounding and preserved invariance when later roll corrections arrive (`V05`). Replace "zero jump" with preserving genuine price moves (`10-pt` basis + `2-pt` move fixture). Missing overlap triggers `INELIGIBLE` or an explicit raw-contract reset fallback (`24h` pre-roll buffer remains a versioned research policy).

---

## 5. Compute & Resource Configuration Contract (`R9`, `F09`)

- **Columnar Engines & Effective Thread Control (`R9`):** Embedded DuckDB + PyArrow + narrow Polars reusing `bt7h_dataset_service.py` `_CausalTfSnapshotIndex` semantics via pure adapters. Enforce **`POLARS_MAX_THREADS=2`** **prior to process startup / `import polars`** (established in the reviewer's `9`-CPU Linux Polars `2.1.0` probe (`9 -> 2` threads) and consistent with the planner-reported `24`-CPU Windows host probe). Validate effective pool size via `V01-RES`.
- **Single-Node Laptop Resource Limits (`15.71 GiB` RAM):**
  - `1` active research batch writer process; `2` compute threads (`no nested unrestricted pools`),
  - `2 GiB` DuckDB `memory_limit` (bounding DuckDB buffers only, not whole-process Arrow/Python heap),
  - **`4 GiB` monitored whole-process peak RSS observation target** triggering graceful batch stop & clean telemetry receipt if breached,
  - `10 GiB` temporary disk stop threshold + `>= 2 GiB` free OS RAM reserve,
  - **No always-on background database daemon between batch runs**. Live coexistence gated by `B04 / IG-09` (`0` extra disconnects/drops, `<= 10%` p95 latency increase).

---

## 6. Authoritative Strategy Contract, Simulator Spec & Causal Features (`R5`, `DR-NEW-01`, `F10–F15`, `F24`)

### 6.0 Self-Contained Frozen Strategy & Counterfactual Action Contract (`R5-A`, `R5-B`, `DR-NEW-01`)
All enabled baseline and shadow challenger policies serialize cleanly to JSON and hash (`policy_spec_sha256`) prior to simulation; any policy missing required fields is tagged **`INCOMPLETE_POLICY_SPEC`** and excluded from simulation/comparison:

| Policy ID (Status & Scope) | Instruments & Session Scope | Signal, HTF Zone & Alignment Rules | Entry, Fallback, Stop & Bracket Anchor Rules (`R5-A` / `R5-B`) | Portfolio Rank, Exposure Cap & Targets |
| :--- | :--- | :--- | :--- | :--- |
| **`CHAMPION_PURE_135M`** (**Enabled** Frozen Baseline, `bt7h_champ_v1.0`) | Tradeable: Equity Micros (`MES`, `MYM`, `MNQ`). Informational only: `MGC` (**never executed**). Sessions (`America/New_York`): `LONDON` (`00:00–09:30 ET`) and `NY_RTH` (`09:30–16:00 ET`); exclude `ASIA`, `NY_PM`, maintenance, and holiday/macro exclusions per active calendar. | `405m` `BT_7H` (`bt7h_v2`) zones active at trigger open & not invalidated at close (`§6.3`). Trigger: closed `135m` bar classifies `CASE_1_SUPER_REVERSE`..`CASE_4_WEAK_REVERSE` (`BT7H_LOW->LONG`, `BT7H_HIGH->SHORT`; exclude `CASE_5/6`). Requires `Own TM(20,5,1)_135m == MGC TM(20,5,1)_135m == Trade Direction`. | `sizing_ref_price = bar135.close` (causal at `t135_close`). `sl_ticks = max(4, ceil(ATR(5)_135m / tick_size))` -> **`TRANSLATED_ATR_BRACKET`** (`§6.2`). `qty` frozen at `order_eligible_utc`. Fill Market at first eligible `1m` open `>= order_eligible_utc`. | Budget `$250/trade`. **Fit-before-reservation** (`qty >= 1` pre-filter). Max `1` concurrent open Equity Index trade; max `1` **filled** trade per `(symbol, zone_id)`. Simultaneous tie-break: `MES > MYM > MNQ -> lowest touch_num -> (zone_activated_at_close_utc, zone_id, event_id)`. Target: `2.0R` if `mins_to_effective_flatten >= 150`, else **`1.5R`**; hard flatten at `effective_flatten_utc`. |
| **`CHAMPION_ADAPT_TF`** (**Enabled** Shadow Variant) | Same universe & session predicates as `CHAMPION_PURE_135M`. | Activates strictly when `135m` `one_c_modeled_risk_dollars > $250` (`qty == 0` on `135m`, primarily `MNQ`). | Scan up to **`3` consecutive closed `45m` bars** strictly after `t135_close` inside active session (`< effective_flatten_utc`). Trigger = first qualifying `45m` bar closing past `zone_mid` in trade dir; cancel if `> 3` bars or deadline/zone invalidation. At qualifying `bar45_close`: **`sizing_ref_price = bar45.close`** (`causal`), **`struct_stop_price = bar45.low - tick_size` (`LONG`) or `bar45.high + tick_size` (`SHORT`)**. Compute positive distances in ticks: `struct_dist_ticks = ceil(|sizing_ref_price - struct_stop_price| / tick_size)`, `atr45_dist_ticks = ceil(ATR(5)_45m / tick_size)`, **`sl_ticks = max(struct_dist_ticks, atr45_dist_ticks, 4)`** (`R5-A`). Anchor policy = **`FIXED_OBSERVED_LEVEL`** (`sl_price = struct_stop_price`) whenever `struct_dist_ticks >= max(atr45_dist_ticks, 4)`, else **`TRANSLATED_ATR_BRACKET`** (`§6.2`). Pending does not lock Index slot prior to fill unless explicitly configured. | Same `$250` budget, `MES>MYM>MNQ` rank, `1` open Index, `1` fill/zone, `2.0R / 1.5R` branch via `mins_to_effective_flatten` at `45m` `order_eligible_utc`. |
| **`CHALLENGER_C3_BAR45_IDX`** (**Enabled** Shadow Challenger — Equity Indices Only) | Tradeable: Equity Micros (`MES`, `MYM`, `MNQ`). Informational only: `MGC` (**`DESCRIPTIVE_NON_EXECUTABLE`** confirmation signal only; never queued for Index execution or capital allocation). | `CASE_3_MEDIUM_REVERSE` on `135m` close + contemporaneous `45m` direction confirmation across all 4 active symbols (`bar45_aligned = TRUE`). | Immediate `135m` Market (`TRANSLATED_ATR_BRACKET`) when `135m` `one_c_modeled_risk <= $250`; otherwise uses identical causal post-`135m` `45m` fallback & directional stop distance rules (`§6.0` row above). | Same Equity Index portfolio caps (`MES>MYM>MNQ`, `1` open Index, `1` fill/zone), `$250` budget, `2.0R / 1.5R` flatten policy. |
| **`CHALLENGER_C3_BAR45_4ROOT`** (**`INCOMPLETE_POLICY_SPEC` — Disabled**) | Intended `4`-root execution (`MES`, `MNQ`, `MYM`, `MGC`). | Same `CASE_3 + Bar45` signal. | — | **Explicitly barred (`INCOMPLETE_POLICY_SPEC`):** Executable `MGC` slot concurrency, daily cap, and `MGC vs Index` portfolio ranking are unspecified (`R5-B`). Never included in executable comparisons unless a separate versioned `MGC` portfolio spec is authored. |

- **Counterfactual Single-Event Grid (`WP3B`):** Simulates `{135m, 45m_post135}` x `RR IN {1.0, 1.25, 1.5, 2.0, 2.5}` strictly for the complete enabled policies above (`CHAMPION_PURE_135M`, `CHAMPION_ADAPT_TF`, `CHALLENGER_C3_BAR45_IDX`). Pre-`135m` `15m` early entry remains explicitly deferred (`OPTIONAL_LATER`) and barred from `S01`.

### 6.1 Confirmed Profile `topstep_50k_combine_dll1000_v1`, Cutoff Algebra & Open-Equity Ledger (`R5-C`, `F10`, `REOPEN-2`)
- **Active Confirmed Profile (`REOPEN-2`):**
  - Program: Topstep **`$50K` Trading Combine** (`starting_balance = $50,000.00`), optional **`$1,000` Daily Loss Limit (DLL) ENABLED**, **`$2,000` EOD-trailing Maximum Loss Limit (MLL)**, `account_max_contracts = 50` Micros, `account_official_close_et = 16:10`, **`account_liquidation_start_et = 16:08`**, **`operational_buffer_sec = 180` (`3m`)**, published round-turn fees **`$1.22`** (`MES`/`MNQ`/`MYM`) & **`$1.92`** (`MGC`), `1 tick/side` modeled Market slippage.
- **Unambiguous Cutoff Formula (No Double-Buffering):**
  $$\text{effective\_flatten\_utc} = \min(\text{account\_liquidation\_start\_utc} - \text{operational\_buffer\_sec},\ \text{exchange\_early\_close\_utc} - \text{operational\_buffer\_sec},\ \text{strategy\_cutoff\_utc})$$
  - *Ordinary Day Example:* `16:08:00 ET - 180s = 16:05:00 ET` (`14:15 ET` `135m` close leaves `110m < 150m`, genuinely activating `1.5R`).
  - *Early-Close Example (e.g., Thanksgiving CME `13:00 ET` close):* `13:00:00 ET - 180s = 12:57:00 ET`. Missing flatten execution bar emits `DATA_UNRESOLVED` (`never hold across halt`).
  - *Historical Profile (`legacy_v1_1650`):* Preserved exclusively inside `V09` (`WP3C`).
- **Chronological Open-Equity `DLL` & `MLL` Account Ledger (`R5-C` — Mandatory):**
  1. Walk every `1m` bar chronologically across each Globex session (`18:00 ET -> 16:10 ET`), computing running **`intraday_session_equity_pnl = closed_session_realized_pnl + open_trade_worst_adverse_pnl_net`** (evaluated at adverse bar extreme `bar.low` for LONG / `bar.high` for SHORT, including modeled `1t` exit liquidation slippage and round-turn fee).
  2. **Intraday `$1,000` DLL Enforcement (`EXT-03`):** Whenever `intraday_session_equity_pnl <= -$1,000.00` (even if price recovers later on the same or future bars before closing), emit **`DLL_BREACH_LIQUIDATION`** immediately on that `1m` bar (valued conservatively at the limit/adverse extreme plus `1t` liquidation slip), cancel pending orders, and **block all new entries until next Globex session reopen (`18:00 ET`)**.
  3. **EOD-Trailing / Intraday-Enforced `$2,000` MLL (`EXT-02`):** Update the trailing high-water mark strictly at daily EOD settlement (`16:10 ET`: `eod_hwm_D = max(eod_hwm_{D-1}, eod_closed_balance_D)`, `mll_floor_{D+1} = min(starting_balance, eod_hwm_D - $2,000.00)`), while **enforcing `intraday_equity_balance = closed_balance + open_trade_worst_adverse_pnl_net <= mll_floor_D` intraday on every `1m` bar**. Breaching `mll_floor_D` triggers **`MLL_ACCOUNT_BLOWN`** immediately (ignoring later intraday recovery) and terminates the evaluation run.
  4. **Conservative `1m` Ambiguity Rule:** On any `1m` bar where intrabar path order is unknown and both an account limit (`DLL`/`MLL`) and a favorable `TP` touch are reachable, resolve pessimistic limit breach (`DLL_BREACH_LIQUIDATION` or `MLL_ACCOUNT_BLOWN`) **first** and flag `ambiguous_account_limit_bar = TRUE` (`V06-EQUITY`).

### 6.2 Causal Sizing-vs-Fill Anchors, Integer Ticks & Intrabar Fills (`R5-A`, `R5-B`, `F11`, `F14`)
- **Isolated Engine & Scalar Oracle (`F14`):** Keep F08 `backtester.py` untouched; cross-check `research/sim/engine.py` against a pure scalar oracle (`IG-05`).
- **Two-Step Causal Anchor & Immutable Sizing (`R5-B`):**
  1. **Step 1 — At `order_eligible_utc` (Causal Quantity Determination):** Observe `sizing_ref_price = trigger_bar.close` (`trigger_bar.bar_close_utc <= decision_time_utc <= order_eligible_utc`), compute `modeled_entry_fill = sizing_ref_price +/- entry_slip_ticks * tick_size` (`+` LONG, `-` SHORT), and determine `sl_ticks` + anchor mode (`FIXED_OBSERVED_LEVEL` or `TRANSLATED_ATR_BRACKET`):
     - Under **`FIXED_OBSERVED_LEVEL`**, `modeled_sl_price = struct_stop_price`; `modeled_fill_to_stop_ticks = round(|modeled_entry_fill - modeled_sl_price| / tick_size)`.
     - Under **`TRANSLATED_ATR_BRACKET`**, `modeled_sl_price = sizing_ref_price -/+ sl_ticks * tick_size`; `modeled_fill_to_stop_ticks = sl_ticks + entry_slip_ticks` (`reference price cancels`, causal by construction).
     - **`one_c_modeled_risk_dollars = (modeled_fill_to_stop_ticks + modeled_stop_slip_ticks) * tick_value + rt_commission`**.
     - **`qty = min(account_max_contracts, floor(250.0 / one_c_modeled_risk_dollars))`**, **`initial_modeled_risk_dollars = one_c_modeled_risk_dollars * qty`**. **`qty` is permanently frozen at `order_eligible_utc`** (`qty == 0 -> CAPITAL_REJECTED`) and **NEVER recalculated from subsequent `actual_open` fills**.
  2. **Step 2 — At First Eligible `1m` Execution Bar (`actual_open`):** Observe `actual_open`, set `actual_entry_fill = actual_open +/- entry_slip_ticks * tick_size`, and resolve the active stop/target brackets by declared anchor policy:
     - Under **`FIXED_OBSERVED_LEVEL`**, `actual_sl_price = struct_stop_price` (stays pinned to the observed structural level). If `actual_open <= actual_sl_price` (LONG) or `actual_open >= actual_sl_price` (SHORT) pre-fill, emit **`CANCELLED_PRE_FILL_GAP_INVALIDATION`** (`$0` cash). Otherwise compute `actual_fill_to_stop_ticks = round(|actual_entry_fill - actual_sl_price| / tick_size)`, **`actual_entry_to_stop_risk_dollars = ((actual_fill_to_stop_ticks + modeled_stop_slip_ticks) * tick_value + rt_commission) * qty`**, and **`entry_gap_risk_delta_dollars = actual_entry_to_stop_risk_dollars - initial_modeled_risk_dollars`**.
     - Under **`TRANSLATED_ATR_BRACKET`**, the bracket translates cleanly to the execution open: `actual_sl_price = actual_open -/+ sl_ticks * tick_size`, `actual_fill_to_stop_ticks = sl_ticks + entry_slip_ticks`, `actual_entry_to_stop_risk_dollars = initial_modeled_risk_dollars`, `entry_gap_risk_delta_dollars = $0.00`.
     - **Target Anchoring:** `tp_ticks = ceil(rr_target * actual_fill_to_stop_ticks)` and `tp_price = actual_entry_fill +/- tp_ticks * tick_size` (`V06-R5A/R5B`).
  3. **Exact Realized P&L & Overrun Metrics:**
     - `net_pnl_dollars = signed_ticks(exit_fill - actual_entry_fill) * tick_value * qty - (rt_commission * qty)` (exit slippage applied adversely once **only** on Market/Stop/Liquidation exits; resting Limit TP fills at `tp_price` or better, **never worse than limit**).
     - Record `stop_gap_overrun_dollars = max(0.0, (-net_pnl_dollars) - actual_entry_to_stop_risk_dollars)`.
     - **`net_r_deployed = net_pnl_dollars / actual_entry_to_stop_risk_dollars`** (`> 0` risk only); **`opportunity_budget_return = net_pnl_dollars / 250.0`**.
     - **Intrabar Ordering (`1m` bars):** Evaluate known `bar.open` gaps *before* `[bar.low, bar.high]` checks; both SL & TP reachable with unknown sub-minute path -> pessimistic `SL` first (`ambiguous_1m_bar = TRUE`).

### 6.3 Complete Causal Clocks & Allowlist (`R2`, `R5`, `F13`, `F24`)
- A selected observation is usable at `decision_time_utc` iff **`bar.bar_close_utc <= decision_time_utc`** **AND** **`bar.source_available_at_utc <= decision_time_utc`**, with **`100%` of required support open-session buckets valid (`R2`)**.
- **`order_eligible_utc = max(all required observations available_at) + processing_delay_sec`**, with mandatory `>= 60s` (`1m`) delay sensitivity evaluated in `S03a`.
- **Nullable Zone Invalidation (`bt7h.py:535-540`):** Match exact pure primitive: `zone.activated_at_close_utc <= bar_open_utc`, and if `zone.invalidated_at_close_utc IS NOT NULL`, require `bar_close_utc < zone.invalidated_at_close_utc`.
- **Forward-Excursion Allowlist (`F24`):** Isolate `bt7h_dataset_service.py:963-1007` excursion flags inside outcomes only; `causal_signal_features` strictly ingests fields in `feature_allowlist_v1` (`V07`). Backward `MGC` joins fail closed (`INELIGIBLE_STALE_MGC`) when stale or missing.

### 6.4 Portfolio Arbitration & Journal Identity (`F15`)
- Fit-before-reservation chronological arbitration (`qty == 0`, stale/gap, `CANCELLED_PRE_FILL_GAP_INVALIDATION`, DLL block, or expired excluded prior to ranking and slot lock), full funnel tracking, zone trade-count consumption **only on actual fill**, and unambiguous manual journal matching via `(campaign_id, opportunity_id, strategy_id, symbol, entry_bar_utc)` (`UNRESOLVED_MATCH` on ambiguity).

---

## 7. Evaluation Campaigns, Operational Option A Policy & Promotion (`R6`, `R8`, `F17–F23`)

### 7.1–7.3 Campaigns, Grouping & Historical Diagnostics
- **Frozen Campaigns (`F18`):** Immutable `evaluation_campaigns`, permanently excluded `INSPECTED_OCT_DEC_2026` window from clean OOS counts, append-only `trial_ledger`, 1 predeclared confirmatory look (`Holm alpha = 0.10` across `S01`).
- **Grouping & Purge (`F19`):** Group simultaneous indices, shared zones, and variants under `opportunity_id` / `group_id`. Report **`N_groups`** explicitly as the primary block count until an empirical autocorrelation `N_eff` estimator is validated. Full label-support grouped purging + fold-local transforms (`S02`).
- **Historical Diagnostic (`F17`, `R8`):** Dual replay `V09` (`IG-06`) preserves archived `NEW-02` inputs/scripts/row-deltas (`25 - 5 + 1 = 21`) strictly as **`PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION`**, never overriding valid simulator physics or blocking fresh collection (`NOT_REPRODUCED` allowed).

### 7.4 Operational `campaign_eligibility_policy` & Explicit `IG-07` Selectors (`R6`, `F20`, `F21`)
Every campaign freezes an immutable **`campaign_eligibility_policy`** JSON artifact **prior to viewing campaign outcomes (`IG-07`)**, containing both exact metric formulas and four explicit mandatory configuration selectors (`no empty/default fallback; missing selectors yield INSUFFICIENT_EVIDENCE`):

1. **Mandatory `IG-07` Configuration Selectors (Explicit Carry-Forward Condition):**
   - **`wr_representation`:** Enum IN `{'FRACTION_0_TO_1', 'PERCENT_0_TO_100'}` (e.g., `14/21 = 0.6667` vs `66.67%`), matched to matching `min_wr_delta` / `max_wr_giveback` units, with `net_win` (`net_pnl_dollars > 0`) and `zero_fill_policy` explicitly bound.
   - **`retention_denominator_selector`:** Enum IN `{'BASELINE_DEPLOYED_FILLS', 'COMMON_OFFERED_OPPORTUNITIES'}` — explicitly separating `challenger_fills / baseline_fills` (e.g., `60/100 = 60%`) from `challenger_fills / common_offered` (e.g., `60/1,000 = 6%`).
   - **`paired_block_unit_selector`:** Enum IN `{'GLOBEX_TRADING_DAY', 'TRADING_WEEK', 'EXPLICIT_CLUSTER_BLOCK'}` binding minimum block count, paired statistical test, and minimum precision/estimability threshold.
   - **`mandatory_completeness_check`:** Boolean/fail-closed guard rejecting campaign freeze or `STATISTICALLY_ELIGIBLE` if any threshold (`min_wr_delta`, `min_e_margin`, `min_direct_e_delta`, `max_wr_giveback`, `max_opp_val_drop_usd`, `min_retention_pct`, `max_unresolved_pct`) or selector above is null/inconsistent (`S03b`).
2. **Disentangled Metrics & Units (`R6`):**
   - Primary (`Option A`): `deployed_wr` (per `wr_representation`), `deployed_net_e_r = mean(net_r_deployed)`, `deployed_net_e_dollars = mean(net_pnl_dollars)` across `deployed_fills`.
   - Mandatory Guardrails (Distinct Units): `offered_opp_net_dollars` (`USD / offered opportunity = sum(net_pnl_dollars) / N_common_offered`, with valid abstention/`NO_FILL` = `0.00 USD`), `opportunity_budget_return = offered_opp_net_dollars / 250.0` (`dimensionless R_250`), and `opportunity_retention` (per `retention_denominator_selector`).
3. **Primary Conjunction & Pre-Campaign Owner Margins (`IG-07`):** Challenger beats Champion iff `(deployed_wr_delta >= min_wr_delta AND deployed_net_e_r >= champion_net_e_r + min_e_margin)` OR `(deployed_net_e_r_delta >= min_direct_e_delta AND deployed_wr >= champion_wr - max_wr_giveback)`, **AND BOTH** non-bypassable guardrails hold (`offered_opp_net_dollars_delta >= -max_opp_val_drop_usd` AND `opportunity_retention >= min_retention_pct`), plus `2.0x` cost-stress survival, `100%` pessimistic ambiguity survival, and zero chronological open-equity Topstep `$1,000` DLL / `$2,000` MLL breaches. Exact numeric business margins are supplied by Long Dang under **`IG-07`** before campaign evaluation (missing values prohibit activation).
4. **Single Reconciled Readiness-Floor Table (`F20`):**

| Decision Scope | Min `N_groups` (Unseen) | Min Active Calendar | Precision & Class Balance Check | Statistical & Economic Test |
| :--- | :---: | :---: | :--- | :--- |
| **Rule Challenger (`S01`)** | `>= 30` groups (`>= 30` filled trades) | `>= 8` trading weeks | Both classes `>= 8` obs; `>= 10` `paired_block_unit_selector` blocks | Paired block diff, `Holm alpha=0.10`, Option A conjunction + guardrails |
| **`WP5B` Logistic (`1–3` vars)** | `>= 60` groups feasibility review; `>= 50` eval groups | `>= 16` trading weeks | Minority outcome `>= 15`; stable grouped CV calibration | Must beat intercept-only & frozen deterministic rule (`S04`) |
| **`WP5C` Complex (`Tree/Quantile`)** | `>= 200` groups feasibility review; `>= 60` eval groups | `>= 45` trading weeks | Multi-regime / rollover span `>= 2` rolls | Learning curve & fresh campaign proof beyond `WP5B` (`S04`) |

5. **Common-Universe Missingness Rule (`R6`):** `DATA_UNRESOLVED` persists as `NULL` with `event_id`/reasons (never zeroed). Paired claims use one common pre-frozen `adequately_observed` universe with complete per-action attrition. **Policy-specific deletion of adverse unresolved bars is strictly prohibited.** Missingness above `max_unresolved_pct` or asymmetric bias yields **`INSUFFICIENT_EVIDENCE`**.

### 7.5–7.6 Single State Machine, Action EV & Conditional ML
- Transition: `Evaluating -> {INSUFFICIENT_EVIDENCE | REJECTED | STATISTICALLY_ELIGIBLE} -> PROPOSED -> APPROVED (SHA-256 bound to policy, schema, campaign, profile, data manifest) -> ACTIVE`. Verified via 8-case truth table **`S03b`**.
- Replace `P * RR - (1 - P)` with action-conditioned expected net value. `WP5A` uses descriptive rolling `20/25` warnings + nullable `PBO`/`PSI` (`NOT_ESTIMABLE`). `WP5B` enables `1–3` regularized logistic + calibrated NIST CUSUM (`S05`) only after `S04` feasibility review passes.

---

## 8. Unified Schema Phasing (`R7`, `DR-NEW-02`, `F25`)

| Work Package | DuckDB Tables Initialized / Migrated | Key Dependency & Timing Contract |
| :--- | :--- | :--- |
| **`WP1A` / `WP1B`** | `archive_datasets`, `archive_generations`, `archive_files`, `ingestion_runs`, `coverage_audits`, `coverage_holes`, `bar_integrity_failures`, `contract_lifecycle`, `contract_finalizations` | Archive-only preservation. Zero strategy/ML tables (`F25`). |
| **`WP2B`** | `calendar_events`, `contract_rollover_ledger` | Calendar & same-time Panama rollover lineage. |
| **`WP3A`** | `policy_definitions` (serialized `R5` JSON specs + `policy_spec_sha256` + `INCOMPLETE_POLICY_SPEC` flags), `causal_signal_features` (`feature_allowlist_v1`) | Allows deterministic feature & policy hashing prior to execution (`R7`). |
| **`WP3B`** | `account_cost_profiles`, `campaign_manifests`, `action_outcomes` (including `initial_modeled_risk_dollars`, `actual_entry_to_stop_risk_dollars`, `entry_gap_risk_delta_dollars`, `stop_gap_overrun_dollars`, `anchor_policy`), `portfolio_runs`, `account_equity_ledger` (`DLL`/`MLL`), `live_execution_journal` | Supplies `campaign_id` *before* journal/outcomes consume it, and records full `1m` open-equity path (`R5-C`, `R7`). |
| **`WP5A-Harness`** | `evaluation_campaigns` (`campaign_eligibility_policy` with explicit `IG-07` selectors), `trial_ledger`, `strategy_registry`, `evaluation_runs` | Starts deterministic shadow collection immediately after `WP3B` (`R7`). |

---

## 9. Recorded Owner Decisions & Provenance (`2026-12-05`)

Four policy choices were recorded from Long Dang in conversation `1476ef62-d38a-422d-b8f5-18d0118150c9` (`2026-12-05 00:51 Asia/Ho_Chi_Minh`):
1. **`REOPEN-1` (`F04`):** Immutable per-sync snapshots + separate post-expiry finalization + superseding revisions (`supersedes_generation_id`); remove `--force-reverify`.
2. **`REOPEN-2` (`F10`):** Active profile **`topstep_50k_combine_dll1000_v1`** (`$50K` Trading Combine, `$1,000` DLL enabled, `$2,000` MLL, `16:05 ET` cutoff, `$1.22/$1.92` fees).
3. **`REOPEN-3` (`F18–F23`):** **`Option A`** (WR + Net Expectancy per deployed trade primary with Net `$`/Offered Opportunity & Retention `%` guardrails), campaign freeze, unified state machine, feasibility ML.
4. **`OWNER-4` (`F06`):** Tier-3 Google Drive Sync Folder (`LOCAL_EXPORT_READY -> REMOTE_CONFIRMED` with independent remote download/restore check `IG-03`).

*Provenance Note:* Retaining these recorded owner choices does not substitute for Final Design Review Round 3 PASS, pre-campaign `IG-07` numeric threshold/selector freeze, or separate `WP1A` implementation authorization.
