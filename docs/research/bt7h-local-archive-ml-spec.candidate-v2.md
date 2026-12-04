# Specification (Candidate v2): BT_7H Rollover-Safe Local Research Archive, Causal Research Simulator & ML Self-Improvement System

> **Document Role:** Deliverable **E — Proposed SPEC Revision (`Candidate v2`)**  
> **Revision Status:** **APPROVED GOVERNING SPEC (`v2`) — Owner Sign-Off Recorded (`2026-12-05`)**  
> **Pinned Baseline Commit SHA:** `110f47f64c0508034eb4ef53c675112daf69e146` (`main`)  
> **Original Committed v1 Spec (Preserved Unchanged):** [bt7h-local-archive-ml-spec.md](./bt7h-local-archive-ml-spec.md)  
> **Counter-Review & Disposition Authority:** [bt7h-counter-review-2026-12-04.md](./bt7h-counter-review-2026-12-04.md) (`F01–F25`, `AM-01–AM-20`, `NEW-01`, `NEW-02`)  
> **Candidate v2 Implementation Plan:** [bt7h-local-archive-ml-implementation-plan.candidate-v2.md](./bt7h-local-archive-ml-implementation-plan.candidate-v2.md)  
> **Adoption Rule:** Approved by Long Dang on `2026-12-05` (`REOPEN-1..3`, `OWNER-4` recorded in Section 9). Ready for authorized `WP1A` implementation.

---

## 1. Purpose, Hardware Scope & Read-Only Invariants

### 1.1 Objectives
1. **Immediate Rollover-Safe Market Preservation (`WP1A` Priority 1):** Capture and preserve immutable `1m`, `5m`, and `15m` OHLCV Parquet snapshots per `(provider, live_mode, contract_id, timeframe, source_kind)` ahead of CME December `Z26` quarterly roll/expiry (`2026-12-10` conservative target; `2026-12-14` CME customary roll; `2026-12-18` expiration) and COMEX `MGC.G27` (`2027-01-29` FND). Separate raw execution bars from derived same-time Panama continuous series (`WP2B`).
2. **Causal Research Feature Store & Versioned Topstep Simulator (`WP3`):** Materialize decision-time causal features (`feat_v1`, zero forward-excursion leakage) and execute isolated `1m`-resolved simulations under effective-dated Topstep account profiles (`16:05 ET` operational flatten ahead of `16:08 ET` liquidation / `16:10 ET` close, `$1.22/$1.92` round-turn fees), outward integer tick grids, and fit-before-reservation chronological portfolio arbitration.
3. **Disciplined Evaluation Campaigns & Feasibility-Gated ML (`WP5`):** Operate deterministic shadow collection and frozen evaluation campaigns first; enforce one non-circular promotion state machine with SHA-256 hash-bound human approval; unlock regularized `1–3`-feature logistic modeling only after feasibility checkpoints pass.

### 1.2 Verified Host Hardware & Physical Disk Topology (`NEW-01`)
Verified on the Windows 11 laptop (`2026-12-04` / `2026-12-05`):

| Component | Verified Host Fact | Candidate v2 Engineering Rule |
| :--- | :--- | :--- |
| **OS & CPU** | Windows 11 · Intel Core `i7-14650HX` (`16C / 24T`) | Use single writer + `2` initial compute threads; no unrestricted nested thread pools (`F09`). |
| **Memory** | `15.71 GiB` physical RAM | Zero always-on DB server (`Postgres`/`ClickHouse` excluded at current scale); embedded DuckDB (`0 MB` idle RSS) with `2 GiB` buffer target and `4 GiB` whole-process RSS cap (`F09`). |
| **Physical Disk (`NEW-01`)** | `Get-Disk 0`: **Single `953.87 GB` NVMe SSD (`UMIS RPJYJ1T24RLS1QWY`)** holding `C:` (`413.01 GB`), `D:` (`250 GB`), `E:` (`250 GB`). | **Reclassification:** `D: -> E:` is a **logical local mirror** protecting against accidental deletion/partition errors, **NOT** physical drive redundancy. True `3-2-1` protection requires an off-device Tier-3 target (`OWNER-4`). |
| **Measured Raw Footprint** | Existing `data/parquet/topstepx/sim/`: `3,019,195` bytes (`1m+5m+15m` = `2,852,490` bytes = `2.72 MiB`) + recovered `MNQ.Z26` `1m` (`1,153,252` bytes = `1.10 MiB`) = **`4,005,742` bytes (`3.82 MiB`)**. | Multi-year disk projections must include immutable generation history, staging copies, features, multi-scenario outcomes, and DuckDB temp spill — not raw Parquet row counts alone (`F09`). |

### 1.3 Canonical Configuration, Isolation & Repo Hygiene (`F02`, `F03`, `AM-01`)
- **Code vs Data Separation:**
  - **Inside Repo (`research/`):** Source code, versioned DuckDB migrations, scheduler templates, and tests (`< 500 KB`) reside under `topstep-chart-app/research/`.
  - **Outside Repo (`D:` & `E:`):** All Parquet snapshots, manifests, DuckDB files, artifacts, and the dedicated pinned virtual environment (`BT7H_RESEARCH_VENV`) reside outside the repository. Update `.gitignore` to guard `*.duckdb`, `*.duckdb.wal`, `*.pkl`, `*.joblib`, and `research/.venv/` alongside tracked-file checks (noting `.gitignore` does not block forced `git add -f`).
- **Single Canonical Env Key (`F03`):** `BT7H_WAREHOUSE_DIR` (default `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse`) and `BT7H_MIRROR_DIR` (default `E:\Backups\bt7h-research-warehouse`). Remove `RESEARCH_WAREHOUSE_DIR` (or treat as deprecated alias only when normalized paths match identically; mismatch fails before any write).
- **Path Overlap & Filesystem Guard:** Canonicalize source (`data/`), repo tree, warehouse (`D:`), and mirror (`E:`); fail fast if any write path overlaps live `data/`, tracked repo files, or each other. Mutable DuckDB files are forbidden on SMB/UNC/Wi-Fi paths (cold backup targets only).
- **Isolated Environment & Provenance:** Never modify `backend/.venv/` dependencies or invoke live `backend/app/main.py` startup for research init. Every manifest records `git_sha`, Python version, and pinned dependency lock hash.

### 1.4 Security, Prop-Firm Compliance & Layer Boundaries
- **Hard Read-Only TopstepX (`SEC-001`):** Only passive read-only endpoints defined in `ALLOWED_READONLY_ENDPOINTS` (`backend/app/topstep/rest_client.py`) are permitted. Forbidden trading, order, position, or user-hub interfaces remain strictly banned across all research modules and specs.
- **Zero-Secret Persistence (`SEC-002`):** Runtime authentication tokens are consumed transiently in memory when backfill healing is authorized and are never written to DuckDB, Parquet, JSONL manifests, or receipts.
- **Layer Purity (`ARCH-001..006`):** `../lightweight-charts/` remains untouched; pure helpers (`ohlcv.py`, `instruments.py`, `session_calendar.py`, `bt7h.py`, `bt7h_signals.py`, `indicators.py`) are consumed through thin research adapters.

---

## 2. Storage Architecture & Transactional Commit Model (`F01`, `F02`, `F03`, `F04`, `F06`, `NEW-01`)

### 2.1 Read-Only Source Capture Contract (`F02`, `AM-03`)
1. **Zero `SqliteStore` Instantiation:** `research/archive/source_adapter.py` **SHALL NEVER** instantiate `backend/app/storage/sqlite_store.py` (`SqliteStore._ensure_conn_locked()` executes `mkdir`, `PRAGMA journal_mode=WAL`, and `CREATE TABLE IF NOT EXISTS`).
2. **WAL-Respecting Read-Only SQLite Snapshot:** Read live `data/metadata.db` via a bounded read-only URI connection or `sqlite3.Connection.backup()` snapshot into staging (honoring `WAL`/`SHM` semantics; never use blind `?immutable=1` against an actively written WAL DB). Release live SQLite handles before checksum hashing, validation, network healing, or feature extraction.
3. **Closed-Horizon Coherence Check:** Because live `ParquetBarStore` (`parquet_store.py:349-370`) and `SqliteStore` do not share an atomic joint transaction, capture only bars with `bar_close_utc <= capture_horizon_utc`. Re-verify source file stats/metadata bounds around copy; retry boundedly on source change or stamp explicit `coherence_status = 'INCONSISTENT_SOURCE_DRIFT'` so downstream research consumers fail closed.

### 2.2 Composite Dataset Identity & Manifest-as-Commit-Point (`F01`, `F03`, `AM-02`)
1. **Composite Dataset Primary Key:** Every dataset, file manifest, rollover ledger, feature row, and outcome row scopes identity by **`(provider, live_mode, contract_id, timeframe, source_kind)`** (`source_kind IN ('native', 'derived_resampled', 'healed_merged')`). Both `sim` (`live_mode=FALSE`) and `live` (`live_mode=TRUE`) coexist cleanly for the same `contract_id`, and all three native timeframes (`1m`, `5m`, `15m`) are stored as normalized file rows with individual `SHA-256`, byte count, row count, `[min_time, max_time]`, and `capture_horizon_utc`.
2. **OS-Enforced Cross-Process Writer Lock:** Exactly one writer process may mutate a warehouse at a time via an OS-enforced lock file under `locks/warehouse.lock` (PID/timestamp metadata is diagnostic only; never break a lock solely on timer expiry). Contending jobs either wait up to a bounded timeout or exit with `BUSY`.
3. **Atomic Publication Protocol:**
   - Stage validated `zstd`-compressed Parquet files on the target `D:` volume (`staging/<gen_id>/...`), sort ascending by `time`, deduplicate timestamps, verify OHLCV invariants (`ohlcv.py`), and compute `SHA-256`.
   - Move staged files into immutable generation path `generations/<gen_id>/raw_contracts/...` (`gen_id` monotonically assigned under the writer lock).
   - Write complete generation manifest JSON (`generations/<gen_id>/manifest.json`) to `.tmp`, flush (`fsync`), and atomically swap `CURRENT.json` pointer (`os.replace`). **Publishing the immutable generation manifest + `CURRENT.json` swap is the sole commit point.**
   - Append to `manifests/snapshot_ledger.jsonl` and update `warehouse.duckdb` **after** manifest commit as deterministic rebuildable projections. Crash recovery (`WP1B`) reconciles incomplete projections from `CURRENT.json` + committed manifests and quarantines broken generations without mutating prior valid generations.

### 2.3 Two-Stage Immutability: Snapshots vs. Finalization (`F04`, `REOPEN-1`, `AM-04`)
- **Immediate Snapshot Immutability:** Every committed generation is immutable upon publication. Preservation runs begin immediately (`Z26` before `2026-12-10`) and continue capturing subsequent closed tail bars into new additive generations.
- **Separate Contract Finalization:** `contract_finalizations` records terminal completeness (`FINALIZED_COMPLETE`, `FINALIZED_INCOMPLETE_PROVIDER_GAP`) only after `capture_horizon_utc >= terminal_target_utc` and explicit completeness checks pass.
- **No Destructive Overwrites (`REOPEN-1`):** Remove `--force-reverify` permission to overwrite existing archived bytes. `verify` / `reverify` are strictly read-only. Late historical corrections or gap heals append a new immutable generation with `supersedes_generation_id`, reason code, and provenance while keeping earlier revisions intact for audit and rollback.

### 2.4 Recoverable Logical Mirror & Tier-3 Off-Device Backup (`F06`, `NEW-01`, `OWNER-4`, `AM-06`)
- **Pinned-Generation Mirror (`D: -> E:`):** `mirror` pins a committed `gen_id`, copies referenced immutable generation files into `E:\Backups\bt7h-research-warehouse\staging\`, exports a quiescent/checkpointed DuckDB snapshot (`CHECKPOINT` + closed handle) or rebuilds the catalog cleanly from committed manifests, verifies every `SHA-256` + representative DuckDB query before swapping `E:` active pointer, and retains at least `N >= 1` previous verified recovery generation (`no delete-propagation before verification`).
- **Clean-Directory Restore Gate (`V04`):** Backup acceptance requires restoring a pinned generation into a clean temporary directory and verifying full file parity and query results.
- **Mandatory Tier-3 Off-Device Copy (`OWNER-4` — Google Drive Sync Folder):** Because `D:` and `E:` both sit on `Disk 0` NVMe, hardware redundancy exports verified pinned `E:` recovery snapshots (`~3.82 MiB` raw currently) as non-destructive, versioned archives into the local **Google Drive Sync Folder** (`BT7H_GDRIVE_BACKUP_DIR`). Opening or writing mutable `warehouse.duckdb` directly inside the Google Drive sync folder is **strictly forbidden** (preventing sync-client lock corruption), and mirroring must never propagate deletions from temporary staging into Google Drive.

---

## 3. Coverage Accounting, Hole Taxonomy & Bounded Backfill (`F05`, `AM-05`)

1. **Fixed Requested-Interval Denominator:** Coverage is computed over the declared `[requested_start_utc, capture_horizon_utc)` interval against the root-specific CME Globex schedule (`session_calendar.py`):
   $$\text{coverage\_pct} = \begin{cases} \text{NOT\_APPLICABLE}, & \text{expected\_open\_buckets} = 0 \\ 100 \times \frac{\text{valid\_observed\_expected\_buckets}}{\text{expected\_open\_buckets}}, & \text{expected\_open\_buckets} > 0 \end{cases}$$
   The expected denominator **SHALL NOT** shrink to `[min_observed_bar, max_observed_bar]`.
2. **Explicit Hole & Integrity Taxonomy:** Persist expected counts, observed valid unique counts, excluded provisional bars, duplicates/quarantined rows (`bar_integrity_failures`), and classify missing ranges explicitly as: `OPEN_UNHEALED`, `CONFIRMED_EXCHANGE_CLOSURE`, `CONFIRMED_PROVIDER_UNAVAILABLE`, or `HEALED_BY_BACKFILL`. Never use `provider_gap=false` or `truncated=false` from `_paginate_bars_loop` (`rest_client.py:202-344`) as proof of completeness.
3. **Preserve Incomplete Data & Per-Window Eligibility:** Snapshots `< 99.0%` are still persisted immediately (marked `INCOMPLETE`) rather than discarded. Downstream feature/outcome consumers check support-window completeness (`>= 99%` global pass never excuses holes inside a signal or label span). Preserve native `1m`/`5m`/`15m` separately from derived resampled series and cross-audit native vs derived `15m` OHLCV diffs.
4. **Opt-In Bounded `429`-Safe Healing:** Because `TopstepRestClient._execute_with_retries` (`rest_client.py:393-408`) raises immediately on HTTP `429`, `--heal-gaps` uses a dedicated research rate-limiter wrapper (`Retry-After` + jittered exponential backoff, capped at `<= 40 requests / 30s` shared with live app headroom, explicit request/time cap). Incomplete heals emit `PARTIAL_HEAL` cleanly.

---

## 4. Contract Calendar & Causal Continuous Series (`F07`, `F08`, `AM-04`, `AM-07`)

### 4.1 Disentangled Lifecycle Dates (`F07`)
`contract_lifecycle` stores distinct sourced fields (leaving unverified dates explicitly `UNKNOWN` rather than guessed):
- `freeze_target_utc`: Owner conservative operational preservation target (`2026-12-10` for `Z26`).
- `exchange_roll_date`: CME official customary roll (`2026-12-14` for `Z26` equity indices).
- `expiration_date`: CME contract trading termination (`2026-12-18 09:30 ET` for `Z26` indices; CME third-last business day rule for `MGC`).
- `first_notice_date`: Exchange FND (`2027-01-29` for `MGC.G27`, distinct from expiration).
- `provider_retirement_utc`: Observed TopstepX active-contract drop timestamp (never assumed equal to FND without evidence).

### 4.2 Same-Time Overlap Panama Basis & Invertible Mapping (`F08`)
- **Same-Time Basis Calculation:** Continuous `15m`/`405m` series are derived strictly in `WP2B` for HTF indicator warmup (`405m BT_7H`, `Trend Magic`, `ATR`). Estimate additive roll basis at a liquid common UTC timestamp `t*` using overlapping old and new closed `15m` bars (`basis = close_new(t*) - close_old(t*)`), logging both bars, spread staleness, and `roll_applied_as_of_utc`. Never compute basis across different timestamps (`to_open - from_close`).
- **Invertibility & Validation:** Older bars shift by `+cumulative_offset` while exact round-trip inverse mapping returns execution coordinates (`raw_price = adjusted_price - cumulative_offset`) verified before tick quantization (`V05`). Replace the broken "zero jump" test with *"remove artificial roll basis while preserving genuine price movement"*.
- **Missing-Overlap Fail-Closed Fallback:** If reliable overlap bars are unavailable, mark continuous derivation `INELIGIBLE` or apply an explicitly flagged raw-contract warmup/reset (`24h` pre-roll entry pause remains a versioned research policy, not an exchange rule).

---

## 5. Compute & Memory Budgets (`F09`, `AM-19`)

- **Columnar Engine Stack:** Embedded DuckDB (catalog SQL + cross-file analytics), PyArrow (strict Parquet schema/metadata I/O), and Polars (`PL_MAX_THREADS` set prior to process startup) strictly where existing indexed/columnar primitives benefit, reusing `backend/app/services/bt7h_dataset_service.py` `_CausalTfSnapshotIndex` semantics through pure research adapters (never importing live service lifecycle).
- **Provisional Laptop Budgets (`15.71 GiB` Host RAM):**
  - `1` active research batch writer,
  - `2` initial compute threads (benchmarked up to `4` only if `B04` passes),
  - `2 GiB` DuckDB `memory_limit` (explicitly noting this does not cap whole-process Python/Arrow RSS),
  - `4 GiB` whole-process peak RSS observation target,
  - `10 GiB` temporary staging disk abort threshold + minimum `2 GiB` available OS RAM headroom.
- **No Unmeasured SLAs:** Replace v1's unmeasured `~3 MB`, `5–15 s`, and `0 MB` promises with measured timings across unchanged sync, incremental sync, network healing, and live-app contention (`B04`: `0` extra disconnects, `<= 10%` p95 lag increase).

---

## 6. Research Execution Simulator, Account Profiles & Portfolio Arbitration (`F10–F15`, `F24`, `NEW-02`)

### 6.1 Versioned Effective-Dated Account & Cost Profiles (`F10`, `F12`, `REOPEN-2`, `AM-08`)
Every outcome binds immutable `(account_profile_id, execution_model_id, cost_model_id, calendar_version)` with sourced effective dates:
- **Confirmed Active Topstep Rules Profile (`topstep_50k_combine_dll1000_v1` — Signed Off `REOPEN-2`, `2026-12-05`):**
  - Program & risk bounds: **`$50K` Trading Combine**, optional **`$1,000` Daily Loss Limit (DLL) ENABLED**, and `$2,000` trailing/EOD Maximum Loss Limit (MLL).
  - General daily close: `15:10 CT` (`16:10 ET`), auto-liquidation begins around `15:08 CT` (`16:08 ET`); earlier root/holiday closes take precedence.
  - Confirmed operational research cutoff: **`16:05 ET`** (`3m` safety buffer before `16:08 ET` liquidation; `effective_flatten_utc = min(account_deadline - operational_buffer, exchange_early_close, strategy_cutoff)`). Never hold across halt or manufacture future prices if flatten bar is absent (`DATA_UNRESOLVED`).
  - Confirmed current TopstepX round-turn fees: **`$1.22`** (`MES`/`MNQ`/`MYM`), **`$1.92`** (`MGC`), plus explicit `1 tick/side` modeled Market slippage (applied adversely once).
  - Chronological open-equity path simulation checking `$2,000` MLL and enabled `$1,000` DLL limits separately from research closed-trade `R` drawdown.
- **Adaptive Target Branch Reachability (`F12`):** Compute `mins_to_effective_flatten = (effective_flatten_utc - entry_eligible_utc) / 60.0` against the bound profile (not hardcoded `16:50 ET`). Report exact trade counts in `RR=2.0` (`>= 150m`) vs `RR=1.5` (`< 150m`) branches.
- **Historical Legacy Reconstruction Profile (`legacy_v1_1650`):** Preserves `16:50 ET` / `$1.24/$1.64` exclusively for `V09` legacy diagnostic reconciliation (`NEW-02`), never for live compliance claims.

### 6.2 Integer Tick Grid, Size-After-Rounding & Dual `R` Accounting (`F11`, `AM-09`)
- **Isolated Engine & Scalar Oracle (`F14`):** Keep production F08 `backend/app/engine/backtester.py` (`1`-contract gross P&L) unmodified; implement an isolated research execution simulator verified against a clean scalar reference oracle (`V06`, `V08`).
- **Tick Quantization & Sizing Order:** Quantize causal stop distances outward (`ceil(atr_ticks)`) and compute valid fill-anchored integer target ticks before computing `one_c_risk_dollars` and `qty = floor(risk_budget / one_c_risk_dollars)`. `qty == 0` is a `CAPITAL_REJECTED` outcome, never a filled position.
- **Exact Outcome Fields:** Fix `qty` at order eligibility (zero retroactive resizing post-fill). Record `initial_deployed_risk_dollars`, `net_pnl_dollars`, **`net_r_deployed = net_pnl_dollars / initial_deployed_risk_dollars`**, and **`opportunity_budget_return = net_pnl_dollars / 250.0`**. Distinguish `TP`, `SL`, `BE`, `FLATTEN`, `EARLY_CLOSE_FLATTEN`, `NO_FILL`, `EXPIRED`, `CAPITAL_REJECTED`, `PORTFOLIO_SUPPRESSED`, and `DATA_UNRESOLVED` cleanly. Unknown `1m` intrabar TP/SL ties default pessimistic SL-first (`ambiguous_1m_bar = TRUE`).

### 6.3 Causal Feature Clocks & Allowlist (`F13`, `F24`, `AM-10`)
- Track `bar_open_utc`, `bar_close_utc`, `source_available_at_utc`, `decision_time_utc`, `order_eligible_utc`, and `execution_latency_model` (testing `>= 1m` latency sensitivity in `S03`).
- Backward cross-market joins (`MGC` `135m` TM) match strictly within the same `(provider, live_mode, snapshot_set)` with bounded staleness; missing/stale `MGC` yields `INELIGIBLE_STALE_MGC` (`fail closed`).
- Enforce `zone.activated_at_close_utc <= trigger_bar.open_utc` and `trigger_bar.close_utc < zone.invalidated_at_close_utc`.
- **Forward-Excursion Allowlist (`F24`):** Isolate forward-excursion quality flags produced in `bt7h_dataset_service.py:963-1007` inside outcome/diagnostics tables; `causal_signal_features` only reads fields enumerated in `feature_allowlist_v1` (`V07` verifies invariance to future excursion changes).
- **Post-Confirmation Lower-TF Rule:** Challengers using `45m`/`15m` entries begin scanning bars strictly **after** `135m` confirmation (`bar_open >= t135_close`). Any pre-`135m` entry is a distinct strategy, excluded from baseline `S01` (`AM-20`).

### 6.4 Fit-Before-Reservation Portfolio Arbitration & Journal Identity (`F15`, `AM-11`)
- Evaluate candidate opportunities **chronologically**: reject invalid/stale data, expired windows, and `qty == 0` (`one_c_risk_dollars > $250`) **before** symbol ranking (`MES > MYM > MNQ`, tie-break `touch_num`) and before occupying the single-Index position lock (`unaffordable MNQ` never blocks an affordable `MES`/`MYM`).
- Persist the full funnel (`N_events -> N_filter_eligible -> N_clusters -> N_cap_fit -> N_portfolio_admitted -> N_filled / terminal_reason`) and counterfactual single-trade outcomes separately (`AM-11`). Consume the `1 trade per (symbol, zone_id)` allowance strictly upon an actual **fill** (recording pending reservations explicitly).
- Key manual execution journal imports unambiguously via **`(campaign_id, opportunity_id, strategy_id, symbol, entry_bar_utc)`** plus actual fill timestamps and partial quantities; mark ambiguous rows `UNRESOLVED_MATCH` rather than silently pairing on `(symbol, bar_135m_close_utc)`.

---

## 7. Evaluation Campaigns, Statistical Discipline & Promotion State Machine (`F17–F23`)

### 7.1 Frozen Campaigns & Trial Ledger (`F18`, `AM-14`)
- Replace passive `data_partition_tag` OOS filtering with immutable **`evaluation_campaigns`** (`model_frozen_at_utc`, candidate family, primary objective, thresholds, inspected-window exclusions, and `manifest_sha256`). Once any window (including `INSPECTED_OCT_DEC_2026`) is viewed for tuning/selection, it is permanently tagged inspected for future campaigns.
- Log every attempted, rejected, and informal rule/parameter search into an append-only **`trial_ledger`**. Weekly shadow reports track execution telemetry and drift **only**; hypothesis testing runs strictly at predeclared campaign looks (default: `1` confirmatory look with Holm multiplicity adjustment at `familywise alpha = 0.10` across `S01`).

### 7.2 Grouped Label-Support Purging (`F19`, `AM-15`)
- Group simultaneous Index setups, shared-zone triggers, and multi-action/TF counterfactuals under `opportunity_id` and `group_id`. Report raw signals, independent groups (`N_eff`), traded days/weeks, and portfolio fills separately.
- Compute `[label_support_start_utc, label_support_end_utc]` spanning earliest pending eligibility through latest possible exit/expiry across the candidate family; purge overlapping training samples and keep linked groups together across CV folds. Treat `24h` embargo as a baseline parameter verified empirically in `S02`; fit all scalers/imputers strictly inside training folds.

### 7.3 Legacy-vs-Corrected Historical Reconciliation (`F17`, `NEW-02`, `AM-13`)
- Replace rigid `<= 0.01R` aggregate parity against legacy `+17.81R` with diagnostic gate **`V09`**: reproduce both `legacy_v1_1650` and `topstep_50k_combine_dll1000_v1` profiles on immutable archived scratch inputs (`NEW-02`: `25 / 64.0% WR / +0.712R / +17.81R / +$2,676.13` -> **`21 / 66.67% WR / +0.586R / +12.31R / +$2,458.63`**) and classify every row-level delta (`qty=0` drop, newly admitted trade, tick quantization, `16:05 ET` cutoff).

### 7.4 Action-Specific EV & Objective Alignment (`F21`, `REOPEN-3`, `AM-14/17`)
- **Action-Specific Outcome Modeling:** Replace shared-`P` binary `EV = P * RR - (1 - P)` with direct action-conditioned expected net value modeled over full realized outcomes (`TP`, `SL`, `BE`, `FLATTEN`, `NO_FILL = $0`, `DATA_UNRESOLVED = excluded`) including costs and integer sizing.
- **Confirmed Primary Objective & Mandatory Guardrails (`REOPEN-3` Option A — Signed Off `2026-12-05`):**
  - **Adopted Primary Objective (`Option A`):** Preserve Long Dang's Q3/Q8 mandate: evaluate primary superiority on **Net Win Rate + Net Expectancy per deployed trade (`net_r_deployed` & `$`)**, while enforcing mandatory non-bypassable guardrails on **Net Dollars per Offered Opportunity (`opportunity_budget_return`)** and **Opportunity Retention `%`** (preventing cherry-picked tiny subsets that destroy total cash expectancy).

### 7.5 Single Non-Circular Promotion State Machine (`F20`, `REOPEN-3`, `AM-16`)
Unify the contradictory SPEC/ARCH gate lists into **one authoritative transition sequence**:
$$\text{Evaluating} \rightarrow \{\text{INSUFFICIENT\_EVIDENCE} \mid \text{REJECTED} \mid \text{STATISTICALLY\_ELIGIBLE}\} \xrightarrow{\text{create proposal}} \text{PROPOSED} \xrightarrow{\text{human approval}} \text{APPROVED} \xrightarrow{\text{deploy}} \text{ACTIVE}$$
- **Hard Rules:** Human approval (`APPROVED`) **never** appears inside statistical eligibility calculation and **cannot** bypass missing/failed mandatory checks; approval cryptographically binds `(campaign_id, run_id, artifact_sha256, feature_schema_sha256, profile_id, data_manifest_sha256)` — any hash drift invalidates approval. Activation retires the prior `CHAMPION` non-destructively.
- **Reconciled Thresholds:** Sample counts (`30` clusters / `50` ML clusters / `60` / `200`) are necessary floors only where adopted — never sufficient without block precision, cost stress (`2.0x` + pessimistic ambiguity), and account-risk survival.

### 7.6 Feasibility-Gated ML & Conditional Drift Monitoring (`F22`, `F23`, `AM-17/18`)
- **`60` / `200` as Feasibility Checkpoints (`F22`):** Phase 0 operates deterministic rules (`CHAMPION_PURE_135M`, shadow `CHALLENGER_C3_BAR45`, `CHAMPION_ADAPT_TF`). Reaching `60` or `200` unseen clusters triggers an offline **Feasibility Review (`S04`)** inspecting `N_eff`, class balance, label completeness, and calibration — not automatic ML enablement. When feasible, test **`1–3` prespecified causal features with L2 Logistic Regression** against intercept-only and deterministic baselines first; keep GBDT/quantile excursion models deferred (`WP5C`).
- **Conditional Diagnostics & Descriptive Alerts (`F23`):**
  - `WP5A` enforces nullable metric columns (`PBO`, `PSI`) emitting **`NULL` + `NOT_ESTIMABLE` + reason** when `T x K` synchronous return matrices or weekly bin counts are sparse; weekly rolling `20`/`25`-trade WR/expectancy warnings are explicitly labeled **Descriptive Alerts** (never `CUSUM`).
  - Calibrated NIST `CUSUM (k, h, ARL)` simulation (`S05`) is introduced in **`WP5B`** (`N >= 60`); drift alerts recommend human review and never auto-resize or auto-switch strategies.

---

## 8. Schema Phasing (`F25`, `AM-12`, `AM-20`)

| Work Package | DuckDB Schema Tables Created / Migrated | Explicitly Excluded |
| :--- | :--- | :--- |
| **`WP1A` / `WP1B`** | `archive_datasets`, `archive_generations`, `archive_files`, `ingestion_runs`, `coverage_audits`, `coverage_holes`, `bar_integrity_failures`, `contract_lifecycle`, `contract_finalizations` | **Zero** strategy registry, feature, outcome, campaign, or ML tables; zero Champion seeding. |
| **`WP2B`** | `calendar_events`, `contract_rollover_ledger` (same-time overlap & `roll_applied_as_of_utc`) | Execution/ML tables. |
| **`WP3A–3C`** | `causal_signal_features` (`feature_allowlist_v1` enforced), `account_cost_profiles`, `action_outcomes`, `portfolio_runs`, `live_execution_journal` | Auto-ML weights. |
| **`WP5A–5C`** | `evaluation_campaigns`, `trial_ledger`, `strategy_registry` (hash-bound), `evaluation_runs` (nullable `PBO`/`PSI` + `estimability_status`) | Production `backend/` edits (`WP4` separate). |

---

## 9. Adopted Owner Decisions & Sign-Off Record (`APPROVED 2026-12-05`)

All four owner items reopened during Counter-Review were explicitly decided and approved by Long Dang on `2026-12-05 00:51 Asia/Ho_Chi_Minh`:

1. **`REOPEN-1` (`F04`) — APPROVED:** Immediate immutable per-sync snapshots + separate post-expiry `contract_finalizations` + additive `supersedes_generation_id` revisions; permanently remove `--force-reverify` in-place overwrite.
2. **`REOPEN-2` (`F10`) — APPROVED (`topstep_50k_combine_dll1000_v1`):** Confirmed **`$50K` Trading Combine**, optional **`$1,000` DLL ENABLED**, `$2,000` MLL, operational flatten cutoff **`16:05 ET`** (`3m` buffer ahead of `16:08 ET` liquidation / `16:10 ET` close), and current TopstepX round-turn fees **`$1.22`** (`MES`/`MNQ`/`MYM`) / **`$1.92`** (`MGC`).
3. **`REOPEN-3` (`F18–F23`) — APPROVED (`Option A`):** Approved frozen evaluation campaigns, unified non-circular promotion state machine, feasibility-gated ML (`1–3`-feature logistic first), and **Option A** Primary Objective (**Win Rate + Net Expectancy per deployed trade** primary, guarded by mandatory **Net Dollars per Offered Opportunity** & **Opportunity Retention `%`**).
4. **`OWNER-4` (`NEW-01` / `F06`) — APPROVED (`Google Drive Sync Folder`):** Tier-3 off-device backup targets the **Google Drive Sync Folder** via non-destructive versioned export of verified pinned `E:` snapshots (`no live DuckDB opens/writes in sync folder`; `no delete-propagation`).
