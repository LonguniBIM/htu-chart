# Specification: BT_7H Rollover-Safe Local Research Archive, Champion Strategy & Champion–Challenger ML Self-Improvement System

> **Status:** Approved Decisions Recorded — Final Review Before `WP1` Coding (no implementation code written yet)  
> **Companion Documents:**  
> - Strategy Research Evidence & Backtest Report: [bt7h-strategy-research-report.md](./bt7h-strategy-research-report.md)  
> - Reference Architecture & SQL/Parquet Schemas: [bt7h-ml-archive-architecture.md](./bt7h-ml-archive-architecture.md)  
> - Existing `BT_7H` Milestone 1 Spec: [07-bt7h-indicator-alerts-dataset.md](../features/07-bt7h-indicator-alerts-dataset.md)  
> **Immediate Rollover Urgency (`2026-12-04`):**  
> TopstepX `/api/Contract/search` returns active contracts only, and `/api/History/retrieveBars` enforces a `~60-day` rolling history cap (`0` bars returned prior to `2026-10-05`). CME December `Z26` equity-index contracts (`MES.Z26`, `MNQ.Z26`, `MYM.Z26`) enter their quarterly roll window on **`2026-12-10` (Thursday)** and expire **`2026-12-18` (Friday, `09:30 ET`)**; COMEX Gold `MGC.G27` reaches First Notice Day on **`2027-01-29` (Friday)**. Locking an immutable local archive before `2026-12-10` is **Priority 1**.

---

## 1. System Purpose & Hardware/Platform Envelope

### 1.1 Objectives
1. **Preserve Multi-Year Futures History Across Rollovers:** Capture and freeze immutable `1m`, `5m`, and `15m` OHLCV Parquet partitions per TopstepX `contract_id` (`MES`, `MNQ`, `MYM`, `MGC`), paired with Panama back-adjusted continuous `15m`/`405m` series for cross-rollover indicator warmup.
2. **Automate Causal Research & Shadow Telemetry:** Materialize strictly zero-lookahead signal features (`BT_7H`, 4-timeframe `Trend Magic`, `CCI`, `ATR`, `Session VWAP`, `MGC TM_135m` cross-market filter, index concurrence, SMT metrics) and `1m`-resolved trade/shadow outcomes (`MFE_R`, `MAE_R`, TopstepX `50K` net `R` and `$`).
3. **Operate a Safe Closed-Loop ML Self-Improvement System:** As new out-of-sample data accumulates over future quarters, evaluate `Champion` vs `Challenger` policies using Purged & Embargoed Walk-Forward CV and automated statistical promotion gates, surfacing upgrade proposals for **explicit human approval** without silently mutating live rules.

### 1.2 Verified Personal PC Hardware & Platform Selection
Hardware verified on `2026-12-04`:

| Component | Verified Specification | Architectural Constraint / Decision |
| :--- | :--- | :--- |
| **OS & CPU** | Windows 11 Home · Intel Core `i7-14650HX` (`16C / 24T`) | Exploit multi-threaded columnar vectorization (**DuckDB** + **Polars** / **PyArrow**). |
| **Memory** | `15.7 GB` (`~16 GB`) Physical RAM | **Zero always-on DB server.** Avoid Docker Desktop / PostgreSQL / ClickHouse daemons (`1.5–4 GB` idle RAM). Use **Embedded DuckDB (`0 MB` idle RAM)** invoked only during sync/evaluation jobs. |
| **Local Storage** | `C:` `43.7 GB` free · **`D:` `91.0 GB` free** · **`E:` `88.1 GB` free** | Never store warehouse on `C:`. Primary warehouse on internal SSD **`D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse\`**; verified mirror on **`E:\Backups\bt7h-research-warehouse\`**. |
| **Python Ecosystem** | System Python (`duckdb`, `pyarrow`, `pandas`, `scikit-learn`) + `backend/.venv` (`polars`, `pyarrow`, `pydantic`, `httpx`) | Dedicated isolated research venv or explicit environment check; never modify `backend/.venv` dependencies for research/ML unless approved. |
| **Projected Data Size** | 2 months of `1m/5m/15m` (`4` symbols) = `~3 MB` Parquet → `5–10` years = `~100–300 MB` | Entire multi-year dataset fits comfortably in RAM during batch ML runs and syncs to Cloud in seconds. |

### 1.3 Future Hardware, NAS (Wi-Fi Drive) & Cloud Upgrade Policy
- **RAM Upgrade (`16 GB -> 32/64 GB`):** Zero code changes required; DuckDB and `scikit-learn`/`Polars` automatically scale working memory and thread cache.
- **Cloud Expansion (`Google Drive` / `OneDrive` / `S3` / `Cloudflare R2` / `MotherDuck`):** Supported natively via `rclone` 1-way sync of `raw_contracts/` + `warehouse.duckdb` backups, or remote Parquet reads via DuckDB `httpfs`.
- **Wi-Fi Drive / NAS Hard Invariant:** A Wi-Fi/SMB NAS drive **SHALL ONLY** serve as a **1-way cold backup destination** (`3-2-1` rule: `D:` SSD primary, `E:` + NAS local copies, Cloud off-site copy). Opening or writing `warehouse.duckdb` directly over Wi-Fi/SMB **SHALL BE FORBIDDEN** to prevent file-lock corruption and `20–50x` random-I/O degradation.

### 1.4 GitHub Repository Hygiene & Size Guardrails (Verified)
- **Current Repo Footprint:** `git count-objects -vH` measured `26.26 MiB` (`3,882` loose objects), well under GitHub limits (`100 MB` hard cap per file, `50 MB` warning per file, `< 1 GB` recommended repo size, `5 GB` soft limit).
- **Source vs. Data Separation:**
  - **Inside GitHub Repo (`research/`):** Python source code, SQL DDL schemas, scheduler templates, and unit tests (`< 500 KB` total text) **SHALL** reside inside `topstep-chart-app/research/` so Long Dang can version-control and push everything cleanly to GitHub.
  - **Outside GitHub Repo (`D:` & `E:`):** 100% of binary data (`*.parquet`, `*.duckdb`, `*.duckdb.wal`, `*.pkl`, `*.joblib`), manifests, and `research/.venv/` **SHALL** reside outside the repo at `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse\` (mirrored to `E:\Backups\bt7h-research-warehouse\`) and remain explicitly ignored by `.gitignore` (supplementing existing `data/`, `*.parquet`, `*.db` ignores).

---

## 2. Functional Requirements (EARS Format)

### 2.1 Domain A — Rollover-Safe Local Archive & Pre-Rollover Freeze (`Priority 1`)
- **FR-A1 (Decoupled Storage Layout):** The archive toolkit shall store all research datasets under a configurable `BT7H_WAREHOUSE_DIR` (default `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse`) and shall **never** write to or lock the application's live `data/metadata.db` or `data/parquet/`.
- **FR-A2 (Read-Only Ingestion & Gap Healing):** On each `sync` run, the archive toolkit shall read live Parquet partitions (`1m`, `5m`, `15m`) and SQLite metadata (`?mode=ro`), validate all bars via `app.engine.ohlcv` + CME Globex `America/New_York` calendar rules, and—when `--heal-gaps` is enabled—import any missing `1m` segments from either local staging (e.g., the `53,739` recovered `MNQ.Z26` `1m` bars in `scratch/backfill_probe/`) or read-only `TopstepRestClient.retrieve_bars_paginated`.
- **FR-A3 (Atomic Immutable Parquet Partitions):** When writing `raw_contracts/topstepx/{live|sim}/{contract_id}/{1m|5m|15m}.parquet`, the exporter shall sort strictly ascending by `time`, deduplicate timestamps, compress with `zstd`, and write via temporary file + atomic rename (`os.replace`). Once `contract_catalog.is_frozen = TRUE`, any attempt to overwrite that partition shall fail loudly unless an explicit administrative `--force-reverify` flag is passed.
- **FR-A4 (Cryptographic Checksum & Manifest Ledger):** Every sync or freeze operation shall compute `SHA-256` digests for every Parquet file and append an immutable JSON-lines receipt to `manifests/snapshot_ledger.jsonl` alongside updating `contract_catalog` in `warehouse.duckdb`.
- **FR-A5 (Pre-Rollover Freeze & Completeness Check):** The `freeze --contract <id>` command shall verify that expected open-session `1m` and `15m` Globex buckets achieve `>= 99.0%` completeness (reporting exact missing ranges if `< 99.0%`), set `is_frozen = TRUE`, and record the `SHA-256` digest before TopstepX retires the contract (`2026-12-18` for `Z26`, `2027-01-29` for `G27`).
- **FR-A6 (Two-Layer Rollover Continuity):** At each contract rollover (`roll_cutoff_utc`), the archive shall preserve unadjusted `raw_contracts/` for exact tick/dollar P&L simulation and separately generate `continuous_research/{root_symbol}/panama_backadjusted_{15m|405m}.parquet` using `panama_offset = to_open - from_close` logged in `contract_rollover_ledger` strictly for cross-rollover indicator warmup (`BT_7H`, `Trend Magic`, `ATR`).
- **FR-A7 (Verified Mirror Backup & Scheduled Automation):** The `mirror` command shall copy `warehouse.duckdb`, `manifests/`, `raw_contracts/`, and `continuous_research/` to `E:\Backups\bt7h-research-warehouse\` (and optional NAS/Cloud target), verifying post-copy `SHA-256` parity. Daily execution shall run via Windows Task Scheduler at **`21:00 Asia/Ho_Chi_Minh` (`VN`)** (`09:00 EST` / `10:00 EDT`, after the prior CME Globex `17:00 ET` session has fully settled) with **`StartWhenAvailable = true`** so any missed run executes automatically on PC boot/wake (`0 MB` idle RAM between runs).

### 2.2 Domain B — Causal Feature Store & Shadow Outcome Simulator (`Priority 2–3`)
- **FR-B1 (Calendar & Holiday Context):** The warehouse shall maintain `calendar_events` containing CME/COMEX early-close dates, full holidays, and Tier-1 macro releases (`FOMC`, `CPI`, `NFP`) in `America/New_York`, ensuring backtests flatten at `early_flatten_utc` on holiday half-days (e.g., `13:00`/`13:15 ET`).
- **FR-B2 (Strictly Causal Feature Materialization):** For every closed `135m` `BT_7H` event (`CASE_1..CASE_6`) computed from archived bars, the feature pipeline shall populate `causal_signal_features` using **only** information available at or before `bar_135m_close_utc`, including:
  - `BT_7H` zone metadata (`zone_width_atr_ratio`, `touch_num`, `opposing_zone_room_r`),
  - Trigger candle structure (`sweep_depth_atr_ratio`, `wick_ratio`, `body_ratio`, `atr_regime_ratio`),
  - Synchronized `15m/45m/135m/405m` `Trend Magic(20,5,1.0)`, `CCI(20)`, `ATR(5)`, `Session VWAP` distance,
  - Cross-market telemetry (`mgc_tm135_aligned`, `idx_concurrence_count`, `ny_session_bucket`, `mins_to_flatten`, `is_holiday_or_macro`), and
  - Explicit `data_partition_tag` (`INSPECTED_OCT_DEC_2026` vs `UNSEEN_OOS_2026_12_PLUS` so previously-inspected data can never be mixed silently into clean OOS checks).
- **FR-B3 (Multi-Horizon Shadow Outcomes):** The outcome engine shall simulate every archived signal (both accepted Champion signals and filtered-out `shadow` signals) across execution timeframes (`135m`, `45m`, `15m`) and planned `R:R` (`1.0`, `1.25`, `1.5`, `2.0`, `2.5`) using `1m` intrabar resolution (SL-first tie-break on ambiguous bars), TopstepX `50K` commissions + `1 tick/side` Market slippage, `16:50 ET` / early-close flatten, and persist `net_r`, `net_dollars_50k`, `mfe_r`, `mae_r`, `exit_reason`, and `ambiguous_1m_bar` into `shadow_trade_outcomes`.
- **FR-B4 (Live Execution Journal Reconciliation):** When Long Dang logs manual/semi-auto fills (`live_execution_journal`), the pipeline shall match each real trade by `(symbol, bar_135m_close_utc)` to its simulated `shadow_trade_outcomes` row to track realized vs modeled slippage and fill latency.

### 2.3 Domain C — Frozen Champion Strategy & Optional App Integration (`Priority 4`)
- **FR-C1 (Champion `v1.0` Baseline Rules):** Until replaced via Domain D gates, the active Champion (`bt7h_champ_v1.0`) shall implement `BT7H_IDX_MGC_TM135_135M`:
  - Trade Equity Indices (`MES`, `MYM`, `MNQ`) on `135m` `BT_7H` Reverse (`CASE_1..CASE_4`) in `LONDON` (`00:00–09:30 ET`) or `NY_RTH` (`09:30–16:00 ET`),
  - Require `Own TM(20,5,1)_135m == MGC TM(20,5,1)_135m == Trade Direction` (`MGC` is informational only),
  - Enforce strict portfolio caps: `max 1 concurrent open Index position`, `max 1 trade per (symbol, zone_id)`, deterministic representative priority `MES > MYM > MNQ` fitting `one_contract_risk_dollars <= $250`,
  - Set `SL = 1.0 * ATR(5)_135m` and `TP = 2.0R` (`1.5R` when `< 150` minutes remain until `16:50 ET`), flattening at `16:50 ET` (or `early_flatten_utc`).
- **FR-C2 (Shadow Challenger Tracking):** Simultaneously track `CHALLENGER_C3_BAR45` (`CASE_3_MEDIUM_REVERSE + Bar45` aligned across all 4 symbols) and `CHAMPION_ADAPT_TF` (`45m` fallback when `135m` `1c_risk > $250`) in shadow mode on unseen data.
- **FR-C3 (S-L-P Gate for Any Production App Change):** Any future integration of Champion badges into Telegram alerts or `backend/app/engine/strategies/` is **out of scope of WP1–WP3** and requires separate explicit approval plus full repo `S-L-P` + 2-pass Codex Room review.

### 2.4 Domain D — Closed-Loop Champion–Challenger ML Self-Improvement (`Priority 5`)
- **FR-D1 (Sample-Size Governed ML Phases):**
  - **Phase 0 (`0–59` unseen OOS clusters):** Deterministic Champion `v1.0` rules only; pure telemetry accumulation.
  - **Phase 1 (`60–199` unseen clusters):** Regularized Meta-Labeling (`L2` Logistic / depth-`2` tree, `<= 5` causal features) predicting `P(TP before SL)` to filter low-quality setups and choose `1.5R` vs `2.0R` via expected value.
  - **Phase 2 (`>= 200` unseen clusters):** Quantile `MAE`/`MFE` regression (`q25, q50, q75`) to adapt entry TF (`135m` vs `45m` pullback), stop buffer (`0.85x–1.25x ATR`), and adaptive target (`1.25R–2.5R`).
- **FR-D2 (Purged & Embargoed Walk-Forward Evaluation):** Challenger training shall purge any sample whose `[entry_time, exit_time]` overlaps a validation fold plus a `24-hour` embargo buffer.
- **FR-D3 (Six Mandatory Promotion Gates):** A Challenger shall emit `PROPOSE_PROMOTION` in `evaluation_runs` iff ALL six gates pass on strictly unseen clusters (`data_partition_tag != 'INSPECTED_OCT_DEC_2026'`):
  1. Unseen cluster count `>= 30` (`>= 50` for Phase 1/2 ML models),
  2. Paired day/week-block bootstrap shows net improvement (`ΔE >= +0.10R` or `ΔWR >= +5%` with `E >= Champion`, `p <= 0.10`),
  3. Survives **`2.0x` cost stress** (`E > +0.15R`) and `100%` pessimistic ambiguous-bar resolution,
  4. Zero TopstepX `50K` `$1,000` Daily Loss or `$2,000` EOD DD breaches (`Max DD <= 4.0R`),
  5. `Probability of Backtest Overfitting (PBO) < 0.25`,
  6. **Mandatory Human Approval Gate:** Promotion to `strategy_registry.role = 'CHAMPION'` requires Long Dang's explicit `approve-promotion` command; no autonomous self-modification is permitted.
- **FR-D4 (Continuous Drift & Decay Alerts):** Weekly `evaluation_runs` shall compute Population Stability Index (`PSI`; warn at `> 0.25`) and rolling `20`/`25`-trade `CUSUM` WR/expectancy checks (`HALT_DRIFT` recommendation if rolling `25`-trade OOS `E <= 0.00R`).

---

## 3. Non-Functional Requirements & Safety Invariants
1. **Prop-Firm Hard Read-Only (`SEC-001`):** TopstepX integration remains strictly passive read-only (`/api/Contract/search`, `/api/History/retrieveBars`, `/hubs/market`). Zero order/account/user-hub endpoints or credentials are ever written to DuckDB or Parquet.
2. **Zero Runtime Interference:** Local Archive scripts never obtain write locks on `data/metadata.db` or mutate live `data/parquet/` files; live FastAPI/SignalR chart streaming remains completely undisturbed.
3. **DST-Aware Determinism (`ARCH-005`):** All session bucketing, flattening, and bar resampling use `America/New_York` (`ZoneInfo`) and `backend/app/engine/session_calendar.py`.
4. **Idempotency & Auditability:** Re-running `sync`, `feature-extract`, or `evaluate` on identical inputs produces deterministic identical primary keys (`sha256` IDs) and zero duplicate rows.
