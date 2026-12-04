# Specification (Candidate v3): BT_7H Rollover-Safe Local Research Archive, Authoritative Strategy Contract & ML Evaluation System

> **Document Role:** Deliverable **E — Proposed SPEC Revision (`Candidate v3`)**  
> **Revision Status:** **`CANDIDATE_V3 — READY FOR FINAL DESIGN REVIEW ROUND 2 OF 3`**  
> **Repository Submission Anchor:** Prepared on `9671ca61e4b6efb1f95ac66b8b28622ff24d408b` (`main`); supersedes Candidate v2 and v1 **only** upon Final Design Review PASS and separate Owner implementation authorization.  
> **Companion Candidate v3 PLAN (Deliverable F):** [bt7h-local-archive-ml-implementation-plan.candidate-v3.md](./bt7h-local-archive-ml-implementation-plan.candidate-v3.md)  
> **Round 1 Counter-Review & Traceability Authority:** [bt7h-counter-review-r1-2026-12-05.md](./bt7h-counter-review-r1-2026-12-05.md) (`R1–R9`, `DR-NEW-01`, `DR-NEW-02`, `F01–F25`)  
> **Authority Notice:** This draft neither constitutes Reviewer design PASS nor authorizes `WP1` implementation or live dataset mutation.

---

## 1. Purpose, Hardware Scope & Read-Only Invariants

### 1.1 Objectives
1. **Immediate Rollover-Safe Market Preservation (`WP1A` Priority 1):** Atomically commit immutable `1m`, `5m`, and `15m` OHLCV Parquet snapshots per `(provider, live_mode, contract_id, timeframe, source_kind)` ahead of CME December `Z26` quarterly roll/expiry (`2026-12-10` conservative target; `2026-12-14` CME customary roll; `2026-12-18` expiration) and COMEX `MGC.G27`. Separate raw execution bars from derived same-time Panama continuous series (`WP2B`).
2. **Self-Contained Causal Strategy & Topstep Simulator (`WP3`):** Materialize strictly causal features (`feat_v1`, zero forward-excursion leakage) over `100%` complete support buckets and simulate complete serialized policies under `topstep_50k_combine_dll1000_v1` (`16:05 ET` operational cutoff, `$1.22/$1.92` round-turn fees), outward integer tick grids, and fit-before-reservation chronological portfolio arbitration.
3. **Bootstrap-Free Evaluation Campaigns & Conditional ML (`WP5`):** Execute `WP5A-Harness` deterministic shadow collection immediately after `WP3B` (unblocked by `WP3C` historical replay or `WP5A-Decision` empirical tests), governed by an operational Option A `campaign_eligibility_policy`, SHA-256 hash-bound human approval, and feasibility-gated `1–3`-feature logistic modeling (`WP5B`).

### 1.2 Host Hardware, Physical Disk Topology & Idle Footprint (`NEW-01`, `R9`)
- **Host Hardware:** Windows 11 laptop, Intel Core `i7-14650HX` (`16C / 24T`), `15.71 GiB` physical RAM.
- **Planner-Reported Disk Mapping (`NEW-01`, `PLANNER_REPORTED`):** On `2026-12-05`, local host queries reported `C:` (`413.01 GB`), `D:` (`250 GB`), and `E:` (`250 GB`) as logical partitions on one physical NVMe SSD (`Disk 0`, `953.87 GB`), with `4,005,742` bytes (`3.82 MiB`) combined `1m/5m/15m` raw Parquet + probe cache. Regardless of independent verification status, the system **shall design conservatively assuming `D:` and `E:` share a single physical failure domain** (`D: -> E:` = logical local mirror; true `3-2-1` requires remote-confirmed off-device Tier-3 storage in `§2.4`).
- **Batch Execution Model (`R9`):** Embedded DuckDB + PyArrow + narrow Polars runs **solely inside bounded batch jobs with no always-on background database daemon between batch runs** (eliminating `1.5–4 GB` persistent Postgres/ClickHouse overhead without asserting zero transient job memory).

### 1.3 Canonical Configuration, Isolation & Repo Hygiene (`F02`, `F03`, `AM-01`)
- **Code vs Data Separation:** Source code, versioned DuckDB DDL migrations, scheduler scripts, and `research/tests/` (`< 500 KB`) live inside `topstep-chart-app/research/`. All binary `.parquet`, `.duckdb`, `.duckdb.wal`, `.pkl`, `.joblib`, manifests, and `BT7H_RESEARCH_VENV` reside outside the repository and are guarded by `.gitignore` plus tracked-file audits.
- **Single Canonical Env Key (`F03`):** `BT7H_WAREHOUSE_DIR` (default `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse`), `BT7H_MIRROR_DIR` (default `E:\Backups\bt7h-research-warehouse`), `BT7H_GDRIVE_BACKUP_DIR` (Google Drive Sync Folder). Deprecated `RESEARCH_WAREHOUSE_DIR` is rejected unless normalized identically; mismatch fails before any write.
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
- `contract_finalizations` records terminal status separately (`§4.1`). Historical corrections append a new committed generation linking `supersedes_generation_id`, reason, and provenance; **`--force-reverify` destructive overwrites are permanently removed** and `verify`/`reverify` are read-only.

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
2. **Enforceable `100%` Per-Window Feature/Label Eligibility (`R2`):** A global `>= 99%` snapshot never licenses a missing minute inside a feature warmup or trade outcome interval. Any `causal_signal_features` row or `action_outcomes` label is **eligible iff `100%` of its required expected open-session source buckets are valid** (e.g., `134/135 = 99.26%` fails closed as `INELIGIBLE_SUPPORT_GAP` / `DATA_UNRESOLVED`), unless an explicit mathematically invariant rule is pre-declared.
3. **Coordinated Network Healing (`R2`):** `backend/app/topstep/rest_client.py:107-117` uses an instance-local `asyncio.Semaphore` rather than a cross-process ProjectX `50 req/30s` time-window coordinator. Therefore, research-local throttling (`<= 40 req/30s` + HTTP `429` `Retry-After` backoff) **SHALL NOT** be claimed as an aggregate guarantee while the chart app runs concurrently. Concurrent `--heal-gaps` execution requires an identified aggregate budget coordinator; otherwise return **`HEAL_DEFERRED_NO_SHARED_BUDGET`** cleanly or run strictly in a verified non-concurrent window. Local Parquet capture and validated staging imports always proceed unaffected.

---

## 4. Contract Lifecycle Horizon & Causal Continuous Series (`R3`, `F07`, `F08`)

### 4.1 Horizon-Driven Finalization & Dated Provider Evidence (`R3`)
- Track separate sourced fields in `contract_lifecycle`: `freeze_target_utc` (`2026-12-10` for `Z26`), `exchange_roll_date` (`2026-12-14` CME customary index roll), `expiration_date` (`2026-12-18 09:30 ET` index expiry; CME third-last business day rule for COMEX `MGC`), `first_notice_date` (`2027-01-29` for `MGC.G27`), and `provider_retirement_utc` (`UNKNOWN` until observed).
- **Terminal Finalization Rule (`R3`):** Contract finalization derives from sourced **`terminal_target_utc`** paired with explicit **`terminal_policy`** (`POST_EXPIRY_COMPLETE` vs `FND_LIMITED_RESEARCH_HORIZON`). `MGC.G27` FND (`2027-01-29`) **shall not** be hardcoded as post-expiry contract completion; eligible tail capture continues through `terminal_target_utc`. TopstepX's observed `~60-day` retrieval horizon and search retirement are documented strictly as **dated provider/account observations (`2026-12-04`)**, not universal provider guarantees.

### 4.2 Same-Time Overlap Panama Basis & Invertible Mapping (`F08`, `R5`)
- Estimate additive roll basis strictly in `WP2B` at a liquid common UTC timestamp `t*` (`basis = close_new(t*) - close_old(t*)`), requiring **both** `overlap_bar.bar_close_utc <= roll_decision_utc` AND `overlap_bar.source_available_at_utc <= roll_decision_utc` (`R5`), with invertible mapping (`raw_price = adjusted_price - cumulative_offset`) verified before tick rounding (`V05`). Replace "zero jump" with preserving genuine price moves (`10-pt` basis + `2-pt` move fixture). Missing overlap triggers `INELIGIBLE` or an explicit raw-contract reset fallback (`24h` pre-roll buffer remains a versioned research policy).

---

## 5. Compute & Resource Configuration Contract (`R9`, `F09`)

- **Columnar Engines & Effective Thread Control (`R9`):** Embedded DuckDB + PyArrow + narrow Polars reusing `bt7h_dataset_service.py` `_CausalTfSnapshotIndex` semantics via pure adapters. Enforce **`POLARS_MAX_THREADS=2`** **prior to process startup / `import polars`** (host verification on Polars `2.1.0` confirmed `POLARS_MAX_THREADS=2` caps the thread pool to `2` threads out of `24` logical CPUs). Validate effective pool size via `V01-RES`.
- **Single-Node Laptop Resource Limits (`15.71 GiB` RAM):**
  - `1` active research batch writer process; `2` compute threads (`no nested unrestricted pools`),
  - `2 GiB` DuckDB `memory_limit` (explicitly noting this bounds DuckDB buffers only, not whole-process Arrow/Python heap),
  - **`4 GiB` monitored whole-process peak RSS observation target** triggering explicit batch abort & clean telemetry receipt if breached,
  - `10 GiB` temporary disk stop threshold + `>= 2 GiB` free OS RAM reserve,
  - **No always-on background database daemon between batch runs** (replaced ambiguous `"0 MB"` prose). Live coexistence gated by `B04 / IG-09` (`0` extra disconnects/drops, `<= 10%` p95 latency increase).

---

## 6. Authoritative Strategy Contract, Simulator Spec & Causal Features (`R5`, `DR-NEW-01`, `F10–F15`, `F24`)

### 6.0 Self-Contained Frozen Strategy & Counterfactual Action Contract (`DR-NEW-01` / `R5`)
All enabled baseline and shadow challenger policies serialize cleanly to JSON and hash (`policy_spec_sha256`) prior to simulation; any policy missing required fields is tagged **`INCOMPLETE_POLICY_SPEC`** and barred from evaluation:

| Policy ID (Role) | Instruments & Session Scope | Signal,HTF Zone & Cross-Market Alignment Rules | Entry, Fallback & Stop Rules | Portfolio Rank, Exposure Cap & Targets |
| :--- | :--- | :--- | :--- | :--- |
| **`CHAMPION_PURE_135M`** (Frozen Baseline, `bt7h_champ_v1.0`) | Tradeable: Equity Micros (`MES`, `MYM`, `MNQ`). Informational only: `MGC` (**never executed**). Sessions (`America/New_York`): `LONDON` (`00:00–09:30 ET`) and `NY_RTH` (`09:30–16:00 ET`); exclude `ASIA` (`18:00–00:00 ET`), `NY_PM` (`16:00–18:00 ET`), maintenance, and US half-day/Tier-1 macro exclusions per active calendar. | `405m` `BT_7H` (`bt7h_v2`) zones active at trigger open & not invalidated at close (`§6.3`). Trigger: closed `135m` bar classifies `CASE_1_SUPER_REVERSE`, `CASE_2_STRONG_REVERSE`, `CASE_3_MEDIUM_REVERSE`, or `CASE_4_WEAK_REVERSE` (`BT7H_LOW->LONG`, `BT7H_HIGH->SHORT`; exclude `CASE_5/6`). Requires `Own TM(20,5,1)_135m == MGC TM(20,5,1)_135m == Trade Direction`. | Market entry at first eligible `1m` open `>= order_eligible_utc` (`§6.3`). `SL = 1.0 * ATR(5)_135m` rounded outward to integer ticks (`min 4 ticks`). | Budget `$250/trade`. **Fit-before-reservation** (`qty >= 1` pre-filter). Max `1` concurrent open Equity Index trade; max `1` **filled** trade per `(symbol, zone_id)`. Simultaneous tie-break: `MES > MYM > MNQ -> lowest touch_num -> (zone_activated_at_close_utc, zone_id, event_id)`. Target: `2.0R` if `mins_to_effective_flatten >= 150`, else **`1.5R`**; hard flatten at `effective_flatten_utc`. |
| **`CHAMPION_ADAPT_TF`** (Shadow Variant) | Same universe & signal predicates as `CHAMPION_PURE_135M`. | Trigger on `135m` close only when `135m` `one_c_all_in_risk_dollars > $250` (`qty == 0` on `135m`, primarily `MNQ`). | Wait up to **`3` consecutive closed `45m` bars** strictly after `t135_close` inside active session (`< effective_flatten_utc`). Revalidate zone remains un-invalidated & Index slot flat; fill Market after first qualifying `45m` bar closing past `zone_mid` in trade dir; cancel/expire if `> 3` bars or deadline hit; pending does not block other fills unless explicitly flagged; `SL = max(bar45_extreme+1t, 1.0*ATR(5)_45m, 4t)`. | Same `$250` budget, `MES>MYM>MNQ`, `1` open Index, `1` fill/zone, `2.0R / 1.5R` branch via `mins_to_effective_flatten` at `45m` `order_eligible_utc`. |
| **`CHALLENGER_C3_BAR45`** (Shadow Challenger) | `4`-root descriptive challenger (`MES`, `MNQ`, `MYM`, `MGC`). | `CASE_3_MEDIUM_REVERSE` on `135m` close + contemporaneous `45m` direction confirmation across all 4 active symbols (`bar45_aligned = TRUE`). | Post-`135m` `45m` fallback rules matching `CHAMPION_ADAPT_TF` when `135m` `one_c_risk > $250`; otherwise immediate `135m` Market. | Same portfolio caps, integer ticks, `$250` budget, `2.0R / 1.5R` flatten policy. |

- **Counterfactual Single-Event Grid (`WP3B`):** Simulates `{135m, 45m_post135}` x `RR IN {1.0, 1.25, 1.5, 2.0, 2.5}` (retaining all original `FR-B3` `R:R` horizons on fully specified causal triggers). Earlier `15m` pre-`135m`-confirmation entry is **explicitly deferred** (`OPTIONAL_LATER`) and barred from `S01` (`AM-20`).

### 6.1 Confirmed Profile `topstep_50k_combine_dll1000_v1` & Cutoff Algebra (`R5`, `REOPEN-2`)
- **Active Confirmed Profile (`REOPEN-2`):**
  - Program: Topstep **`$50K` Trading Combine**, optional **`$1,000` Daily Loss Limit (DLL) ENABLED**, `$2,000` trailing/EOD MLL, `account_max_contracts = 50` Micros, `account_official_close_et = 16:10`, **`account_liquidation_start_et = 16:08`**, **`operational_buffer_sec = 180` (`3m`)**, published round-turn fees **`$1.22`** (`MES`/`MNQ`/`MYM`) & **`$1.92`** (`MGC`), `1 tick/side` modeled Market slippage.
- **Unambiguous Cutoff Formula (No Double-Buffering):**
  $$\text{account\_effective\_utc} = \min(\text{account\_liquidation\_start\_utc} - \text{operational\_buffer\_sec},\ \text{exchange\_early\_close\_utc} - \text{operational\_buffer\_sec},\ \text{strategy\_cutoff\_utc})$$
  - *Ordinary Day Example:* `16:08:00 ET - 180s = 16:05:00 ET` (**not** subtracted twice from `16:10 ET`). Last normal `135m` close (`14:15 ET`) leaves `110m < 150m`, genuinely activating `1.5R`.
  - *Early-Close Example (e.g., Thanksgiving CME `13:00 ET` close):* `13:00:00 ET - 180s = 12:57:00 ET`. If an executable exit bar at cutoff is absent, emit `DATA_UNRESOLVED` (`never hold across halt or substitute later prices`).
  - *Historical Profile (`legacy_v1_1650`):* Retains `16:50 ET` & `$1.24/$1.64` exclusively inside `V09` diagnostics (`WP3C`).

### 6.2 Integer Tick Quantization, Sizing & Intrabar Fill Rules (`R5`, `F11`, `F14`)
- **Isolated Engine & Scalar Oracle (`F14`):** Live F08 `backtester.py` stays untouched; `research/sim/engine.py` is cross-checked against a pure scalar oracle (`IG-05`).
- **Exact Quantization & Cash Formulas:**
  - `sl_ticks = max(4, ceil(raw_atr_points / tick_size))`. For `LONG`, `sl_price = ref_entry - sl_ticks * tick_size` (`+` for `SHORT`).
  - Let `entry_fill` already include adverse `entry_slip_ticks` (`ref_entry +/- entry_slip_ticks * tick_size`). Modeled `fill_to_stop_ticks = round(|entry_fill - sl_price| / tick_size)`.
  - **`one_c_all_in_risk_dollars = (fill_to_stop_ticks + modeled_stop_slip_ticks) * tick_value + rt_commission`** (modeled stop slippage included once here; fees deducted once).
  - **`qty = min(account_max_contracts, floor(250.0 / one_c_all_in_risk_dollars))`**, fixed strictly at `order_eligible_utc` (zero retroactive resizing). `qty == 0` emits `CAPITAL_REJECTED`.
  - **`tp_ticks = ceil(rr_target * fill_to_stop_ticks)`**, `tp_price = entry_fill +/- tp_ticks * tick_size`.
  - **`net_pnl_dollars = signed_ticks(exit_fill - entry_fill) * tick_value * qty - (rt_commission * qty)`** (where `exit_fill` applies adverse exit slippage **only** if exit order is Market/Stop; resting passive Limit TP fills at `tp_price` or better, **never worse than limit price**; stress adjustments added as separately labeled runs). Record `stop_gap_overrun_dollars` when gap-through realizes worse than `-1.0 * initial_deployed_risk_dollars`.
  - **`net_r_deployed = net_pnl_dollars / (one_c_all_in_risk_dollars * qty)`** (`> 0` risk only); **`opportunity_budget_return = net_pnl_dollars / 250.0`**.
  - **Intrabar Ordering (`1m` bars):** Evaluate known `bar.open` gaps *before* `[bar.low, bar.high]` range checks. If `bar.open` breaches `sl_price` (or `tp_price`), fill at `bar.open` (with adverse stop slippage on stop gaps). Only when neither breached at open and **both** SL & TP lie inside `[low, high]` with unknown sub-minute order: fill pessimistic `SL` first and set `ambiguous_1m_bar = TRUE`.

### 6.3 Complete Causal Clocks & Allowlist (`R2`, `R5`, `F13`, `F24`)
- A selected observation is usable at `decision_time_utc` iff **`bar.bar_close_utc <= decision_time_utc`** **AND** **`bar.source_available_at_utc <= decision_time_utc`**, with **`100%` of required support open-session buckets valid (`R2`)**.
- **`order_eligible_utc = max(all required observations available_at) + processing_delay_sec`**, with mandatory `>= 60s` (`1m`) delay sensitivity evaluated in `S03a`.
- **Nullable Zone Invalidation (`bt7h.py:535-540`):** Match exact pure primitive: `zone.activated_at_close_utc <= bar_open_utc`, and if `zone.invalidated_at_close_utc IS NOT NULL`, require `bar_close_utc < zone.invalidated_at_close_utc`.
- **Forward-Excursion Allowlist (`F24`):** Isolate `bt7h_dataset_service.py:963-1007` excursion flags inside outcomes only; `causal_signal_features` strictly ingests fields in `feature_allowlist_v1` (`V07`). Backward `MGC` joins fail closed (`INELIGIBLE_STALE_MGC`) when stale or missing.

### 6.4 Portfolio Arbitration & Journal Identity (`F15`)
- Fit-before-reservation chronological arbitration (`qty == 0`, stale/gap, or expired excluded prior to ranking and slot lock), full funnel tracking, zone trade-count consumption **only on actual fill**, and unambiguous manual journal matching via `(campaign_id, opportunity_id, strategy_id, symbol, entry_bar_utc)` (`UNRESOLVED_MATCH` on ambiguity).

---

## 7. Evaluation Campaigns, Operational Option A Policy & Promotion (`R6`, `R8`, `F17–F23`)

### 7.1–7.3 Campaigns, Grouping & Historical Diagnostics
- **Frozen Campaigns (`F18`):** Immutable `evaluation_campaigns`, permanently excluded `INSPECTED_OCT_DEC_2026` window from clean OOS counts, append-only `trial_ledger`, 1 predeclared confirmatory look (`Holm alpha = 0.10` across `S01`).
- **Grouping & Purge (`F19`):** Group simultaneous indices, shared zones, and variants under `opportunity_id` / `group_id`. Report **`N_groups`** explicitly as the primary block count until an empirical autocorrelation `N_eff` estimator is validated. Full label-support grouped purging + fold-local transforms (`S02`).
- **Historical Diagnostic (`F17`, `R8`):** Dual replay `V09` (`IG-06`) preserves archived `NEW-02` inputs/scripts/row-deltas (`25 - 5 + 1 = 21`) strictly as **`PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION`**, never overriding valid simulator physics or blocking fresh collection (`NOT_REPRODUCED` allowed).

### 7.4 Operational `campaign_eligibility_policy` & Common-Universe Missingness (`R6`, `F20`, `F21`)
Every campaign freezes an immutable **`campaign_eligibility_policy`** JSON artifact **prior to viewing campaign outcomes (`IG-07`)**, specifying:
1. **Explicit Metrics & Disentangled Units (`R6`):**
   - **Primary Objective (`Option A`):**
     - `deployed_wr` (`%`): `wins / deployed_fills`
     - `deployed_net_e_r` (`R`): `mean(net_r_deployed)` across `deployed_fills`
     - `deployed_net_e_dollars` (`USD`): `mean(net_pnl_dollars)` across `deployed_fills`
   - **Mandatory Guardrails (Separate Units — Zero Conflation!):**
     - `offered_opp_net_dollars` (`USD / offered opportunity`): `sum(net_pnl_dollars) / N_common_offered` (`NO_FILL` / valid abstention = `0.00 USD`)
     - `opportunity_budget_return` (`dimensionless R_250`): `offered_opp_net_dollars / 250.0` (note explicit `1/250` normalization)
     - `opportunity_retention_pct` (`%`): `100 * deployed_fills / baseline_deployed_fills` (or common-universe fill ratio)
2. **Primary Conjunction & Pre-Campaign Owner Margins (`IG-07`):** A Challenger beats Champion iff `(deployed_wr_delta >= min_wr_delta AND deployed_net_e_r >= champion_net_e_r + min_e_margin)` OR `(deployed_net_e_r_delta >= min_direct_e_delta AND deployed_wr >= champion_wr - max_wr_giveback)`, **AND BOTH** non-bypassable guardrails hold (`offered_opp_net_dollars_delta >= -max_opp_val_drop_usd` AND `opportunity_retention_pct >= min_retention_pct`), plus `2.0x` cost-stress survival, `100%` pessimistic ambiguity survival, and zero Topstep `$1,000` DLL / `$2,000` MLL breaches. Exact numeric margins (`min_wr_delta`, `min_retention_pct`, `max_unresolved_pct`, etc.) are frozen by Long Dang under **`IG-07` before campaign evaluation**; missing fields forbid `STATISTICALLY_ELIGIBLE`.
3. **Single Reconciled Readiness-Floor Table (`F20`, `R6`):**

| Decision Scope | Min `N_groups` (Unseen) | Min Active Calendar | Precision & Class Balance Check | Statistical & Economic Test |
| :--- | :---: | :---: | :--- | :--- |
| **Rule Challenger (`S01`)** | `>= 30` groups (`>= 30` filled trades) | `>= 8` trading weeks | Both classes `>= 8` obs; `>= 10` active weeks/days blocks | Paired block diff, `Holm alpha=0.10`, Option A conjunction + guardrails |
| **`WP5B` Logistic (`1–3` vars)** | `>= 60` groups feasibility review; `>= 50` eval groups | `>= 16` trading weeks | Minority outcome `>= 15`; stable grouped CV calibration | Must beat intercept-only & frozen deterministic rule (`S04`) |
| **`WP5C` Complex (`Tree/Quantile`)** | `>= 200` groups feasibility review; `>= 60` eval groups | `>= 45` trading weeks | Multi-regime / rollover span `>= 2` rolls | Learning curve & fresh campaign proof beyond `WP5B` (`S04`) |

4. **Common-Universe Missingness Rule (`R6`):** `DATA_UNRESOLVED` outcomes persist as `NULL` with `event_id`/reasons (never zeroed). Paired Champion vs Challenger claims evaluate on one common pre-frozen `adequately_observed` universe, publishing complete per-action attrition. **Policy-specific deletion of adverse unresolved bars is strictly prohibited.** If overall `unresolved_pct > max_unresolved_pct` or differential unresolved bias exceeds bound, emit **`INSUFFICIENT_EVIDENCE`**.

### 7.5–7.6 Single State Machine, Action EV & Conditional ML
- Transition: `Evaluating -> {INSUFFICIENT_EVIDENCE | REJECTED | STATISTICALLY_ELIGIBLE} -> PROPOSED -> APPROVED (SHA-256 bound to policy, schema, campaign, profile, data manifest) -> ACTIVE`. Verified via 8-case truth table **`S03b`** (`WR+/E-`, `E+/OppVal-`, `retention collapse`, `0 trades`, `sparse N`, `NULL metric`, `stress/risk fail`, `asymmetric missing adverse labels`).
- Replace `P * RR - (1 - P)` with action-conditioned expected net value. `WP5A` uses descriptive rolling `20/25` warnings + nullable `PBO`/`PSI` (`NOT_ESTIMABLE`). `WP5B` enables `1–3` regularized logistic + calibrated NIST CUSUM (`S05`) only after `S04` feasibility review passes.

---

## 8. Unified Schema Phasing (`R7`, `DR-NEW-02`, `F25`)

| Work Package | DuckDB Tables Initialized / Migrated | Key Dependency & Timing Contract |
| :--- | :--- | :--- |
| **`WP1A` / `WP1B`** | `archive_datasets`, `archive_generations`, `archive_files`, `ingestion_runs`, `coverage_audits`, `coverage_holes`, `bar_integrity_failures`, `contract_lifecycle`, `contract_finalizations` | Archive-only preservation. Zero strategy/ML tables (`F25`). |
| **`WP2B`** | `calendar_events`, `contract_rollover_ledger` | Calendar & same-time Panama rollover lineage. |
| **`WP3A`** | `policy_definitions` (serialized `R5` policies + `policy_spec_sha256`), `causal_signal_features` (`feature_allowlist_v1`) | Allows deterministic feature & policy hashing prior to execution (`R7`). |
| **`WP3B`** | `account_cost_profiles`, `campaign_manifests` (minimal campaign/shadow run scope ID), `action_outcomes`, `portfolio_runs`, `live_execution_journal` | Supplies `campaign_id` *before* `live_execution_journal` & shadow outputs consume it (`R7`). |
| **`WP5A-Harness`** | `evaluation_campaigns` (`campaign_eligibility_policy`), `trial_ledger`, `strategy_registry`, `evaluation_runs` (nullable `PBO`/`PSI`) | Operationalizes weekly descriptive collection immediately after `WP3B` (`R7`). |

---

## 9. Recorded Owner Decisions & Provenance (`2026-12-05`)

Four policy choices were recorded from Long Dang in conversation `1476ef62-d38a-422d-b8f5-18d0118150c9` (`2026-12-05 00:51 Asia/Ho_Chi_Minh`):
1. **`REOPEN-1` (`F04`):** Immutable per-sync snapshots + separate post-expiry finalization + superseding revisions (`supersedes_generation_id`); remove `--force-reverify`.
2. **`REOPEN-2` (`F10`):** Active profile **`topstep_50k_combine_dll1000_v1`** (`$50K` Trading Combine, `$1,000` DLL enabled, `$2,000` MLL, `16:05 ET` cutoff, `$1.22/$1.92` fees).
3. **`REOPEN-3` (`F18–F23`):** **`Option A`** (WR + Net Expectancy per deployed trade primary with Net `$`/Offered Opportunity & Retention `%` guardrails), campaign freeze, unified state machine, feasibility ML.
4. **`OWNER-4` (`F06`):** Tier-3 Google Drive Sync Folder (`LOCAL_EXPORT_READY -> REMOTE_CONFIRMED` with independent remote download/restore check `IG-03`).

*Provenance Note:* Retaining these recorded owner choices does not substitute for Final Design Review Round 2 technical PASS, pre-campaign numeric threshold approval (`IG-07`), or separate `WP1A` implementation authorization.
