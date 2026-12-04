# BT_7H Rollover-Safe Local Research Warehouse & Champion–Challenger ML Self-Improvement Architecture

> **Purpose:** Implementation-ready architecture and schema specification (`Q7-A`) to (1) preserve immutable multi-contract futures history locally across TopstepX contract expirations/rollovers, and (2) operate a disciplined, anti-overfitting Champion–Challenger ML self-improvement loop as new data accumulates.  
> **Compliance:** 100% passive read-only TopstepX market-data ingestion; zero live order/execution automation; all model promotions require statistical gates plus explicit human approval.

---

## Part A: Rollover-Safe Local Research Warehouse

### A.1 Why a Dedicated Local Archive Is Mandatory
Our Step 1 backfill probe (`2026-12-04`) empirically confirmed two hard TopstepX API constraints:
1. `/api/Contract/search` drops expired contracts once rolled out, leaving only active front-month contracts (`CON.F.US.MES.Z26`, `CON.F.US.MNQ.Z26`, `CON.F.US.MYM.Z26`, `CON.F.US.MGC.G27`).
2. `/api/History/retrieveBars` enforces an approximate `~60-day` rolling history cap (`0` bars returned prior to `2026-10-05`).

Without an immutable local archive, quarterly (`H/M/U/Z` for `MES`/`MNQ`/`MYM`) and bi-monthly (`G/J/M/Q/V/Z` for `MGC`) rollovers permanently destroy historical `1m`/`15m` resolution needed for multi-year backtesting and ML training.

### A.2 Directory & Storage Layout (Separated from Runtime `data/`)
Maintain a write-once **Local Research Warehouse** under `research_warehouse/` (or configurable `RESEARCH_WAREHOUSE_DIR`), physically decoupled from the app's live runtime `data/metadata.db` and `data/parquet/` cache:

```text
research_warehouse/
├── warehouse.duckdb                  # Analytical warehouse (or SQLite + DuckDB read views)
├── manifests/
│   ├── contract_roll_calendar.json   # Explicit roll timestamps & Panama back-adjustments
│   └── snapshot_ledger.jsonl         # Append-only SHA-256 checksums of frozen contract partitions
├── raw_contracts/                    # Immutable per-contract Parquet partitions (NEVER modified after expiry)
│   └── topstepx/{live|sim}/{contract_id}/{timeframe}.parquet   # 1m, 5m, 15m (canonical source)
├── continuous_research/              # Derived cross-rollover stitched 15m/405m series (for HTF warmup ONLY)
│   └── {root_symbol}/panama_backadjusted_{15m|405m}.parquet
└── ml_artifacts/
    ├── feature_snapshots/            # Frozen causal feature matrices by quarter
    └── model_registry/               # Versioned Champion / Challenger artifacts + validation receipts
```

### A.3 Two-Layer Price Representation: Contract-Isolated vs. Stitched Continuous
Mixing unadjusted prices across contract rollovers creates artificial price gaps that corrupt `ATR`, `Trend Magic`, and `BT_7H` zones; conversely, trading back-adjusted prices breaks exact tick-size / limit-level simulation. The warehouse cleanly separates the two:

| Layer | Input Source | Rollover Handling | Permitted Consumers |
| :--- | :--- | :--- | :--- |
| **1. Contract-Isolated Raw Bars (`raw_contracts/`)** | Archived `1m`, `5m`, `15m` Parquet per `contract_id` | No stitching. Every trade's entry, `SL`, `TP`, `zone_mid`, and `1m` intrabar path is simulated on the **exact active contract** in effect at `signal_close_utc`, rolling cleanly at explicit `roll_cutoff_utc` (no new entries `< 24h` before roll cutoff; open trades flatten before expiry). | Trade Execution Simulator, Exact Tick/Dollar P&L, `SL`/`TP` Fill Resolution. |
| **2. Panama Back-Adjusted Continuous (`continuous_research/`)** | `15m` bars across sequential contracts (`U26 -> Z26 -> H27`) | At each `roll_cutoff_utc`, compute `roll_offset = new_contract_15m_open - old_contract_15m_close` (recorded in `contract_rollover_ledger`), shift older contract OHLC backwards by `roll_offset` (preserving volumes and bar ranges/ATR), and resample `45m`, `135m`, `405m` via `resample_complete_buckets`. | `405m` `BT_7H` Warmup, `Trend Magic(20,5,1.0)` & `ATR(5)` Warmup across rollover weeks (eliminates `warmup_405m_tm` & `prefix_truncated` flags). |

### A.4 Pre-Rollover Snapshot & Integrity Pipeline
Run a scheduled archival job (daily incremental + mandatory `T-5 days` before CME/COMEX First Notice / Expiration):
1. **Incremental Export:** Copy newly closed `1m`, `5m`, `15m` bars from live `data/parquet/` into staging, validate strict CME Globex monotonicity and `volume >= 0` (`ohlcv.py`), and backfill any missing `1m` gaps (such as `MNQ` pre-`11-29`) via read-only `TopstepRestClient.retrieve_bars_paginated` before TopstepX purges them.
2. **Contract Freeze (`FINALIZED`):** Once `now_utc > expiration_utc`, verify completeness (`>= 99%` expected open-session `1m` and `15m` buckets), write immutable Parquet with `zstd` compression, compute `SHA-256` hash into `snapshot_ledger.jsonl`, and mark `is_frozen = TRUE` in `contract_catalog`.

### A.5 Warehouse SQL Schema (`warehouse.duckdb` / SQLite Compatible)

```sql
CREATE TABLE contract_catalog (
    contract_id         TEXT PRIMARY KEY,       -- e.g. 'CON.F.US.MES.Z26'
    root_symbol         TEXT NOT NULL,          -- 'MES' | 'MNQ' | 'MYM' | 'MGC'
    provider            TEXT NOT NULL DEFAULT 'topstepx',
    live_mode           BOOLEAN NOT NULL,
    tick_size           DOUBLE NOT NULL,
    tick_value          DOUBLE NOT NULL,
    commission_rt       DOUBLE NOT NULL,
    active_from_utc     BIGINT NOT NULL,        -- Roll-in timestamp (18:00 ET)
    roll_cutoff_utc     BIGINT NOT NULL,        -- Roll-out timestamp (no new entries after)
    expiration_utc      BIGINT NOT NULL,
    parquet_1m_sha256   TEXT,
    parquet_15m_sha256  TEXT,
    is_frozen           BOOLEAN NOT NULL DEFAULT FALSE,
    archived_at_utc     BIGINT NOT NULL
);

CREATE TABLE contract_rollover_ledger (
    roll_id             TEXT PRIMARY KEY,       -- e.g. 'MES:Z26->H27'
    root_symbol         TEXT NOT NULL,
    from_contract_id    TEXT NOT NULL REFERENCES contract_catalog(contract_id),
    to_contract_id      TEXT NOT NULL REFERENCES contract_catalog(contract_id),
    roll_cutoff_utc     BIGINT NOT NULL,
    from_close_price    DOUBLE NOT NULL,
    to_open_price       DOUBLE NOT NULL,
    panama_offset       DOUBLE NOT NULL,        -- to_open - from_close
    verified_bars_match BOOLEAN NOT NULL
);

CREATE TABLE calendar_events (
    event_uid           TEXT PRIMARY KEY,
    event_date_ny       TEXT NOT NULL,          -- YYYY-MM-DD (America/New_York)
    event_type          TEXT NOT NULL,          -- 'EARLY_CLOSE' | 'HOLIDAY' | 'FOMC' | 'CPI' | 'NFP'
    affected_roots      TEXT NOT NULL,          -- JSON list e.g. '["MES","MNQ","MYM"]'
    window_start_utc    BIGINT NOT NULL,
    window_end_utc      BIGINT NOT NULL,
    early_flatten_utc   BIGINT                  -- Non-null when session closes before 16:50 ET
);
```

---

## Part B: Closed-Loop Champion–Challenger ML Self-Improvement Architecture

### B.1 End-to-End Architecture & Control Flow
The self-improvement system **never** mutates live rules online. Every new batch of closed signals flows through a gated offline evaluation loop:

```text
  [1. Live / Archived Bars (1m, 15m)] ──► [2. Causal Feature & Context Extractor]
                                                   │
                                                   ▼
  [3. Shadow + Trade Outcome Simulator] ◄── (All 6 Cases + MGC/Index Cross-Market State)
          │   (1m intrabar SL/TP, MAE/MFE across 1.0R..2.5R & 135m/45m/15m)
          ▼
  [4. Immutable Feature & Outcome Store] (Append-only, split-tagged: TRAIN / PURGED_OOS / SHADOW)
          │
          ▼  (Triggered weekly OR every +25 new non-overlapping clusters)
  [5. Purged Walk-Forward Trainer & Challenger Search]
          │   (Evaluates Champion vs Challengers + ML Meta-Labeler / R:R Selector)
          ▼
  [6. Automated Statistical Promotion Gate]
          ├─► FAIL (Drift / Under-powered / Fails 2x Cost Stress) ──► Keep Champion + Log Drift Alert
          └─► PASS (Exceeds OOS WR/Expectancy & Cluster Bootstrap CI)
                      │
                      ▼
  [7. Human Approval Gate (Long Dang)] ──► APPROVE ──► [8. Versioned Strategy Registry (New Champion)]
```

### B.2 Core ML & Feedback Store Schemas

```sql
CREATE TABLE causal_signal_features (
    feature_row_id          TEXT PRIMARY KEY,   -- sha256(contract_id, zone_id, bar_135m_time_utc, feature_schema_v)
    event_id                TEXT NOT NULL,
    feature_schema_version  TEXT NOT NULL,      -- e.g. 'feat_v1'
    root_symbol             TEXT NOT NULL,
    contract_id             TEXT NOT NULL,
    zone_id                 TEXT NOT NULL,
    bar_135m_close_utc      BIGINT NOT NULL,    -- Exact decision timestamp (causal cutoff)
    ny_session_bucket       TEXT NOT NULL,      -- 'ASIA' | 'LONDON' | 'NY_RTH' | 'NY_PM'
    mins_to_flatten         DOUBLE NOT NULL,
    is_holiday_or_macro     BOOLEAN NOT NULL,
    case_type               TEXT NOT NULL,
    direction               TEXT NOT NULL,      -- 'LONG' | 'SHORT'
    touch_num               INTEGER NOT NULL,
    zone_width_atr_ratio    DOUBLE,
    sweep_depth_atr_ratio   DOUBLE,
    wick_ratio              DOUBLE,
    body_ratio              DOUBLE,
    atr_135m_ticks          DOUBLE NOT NULL,
    atr_45m_ticks           DOUBLE,
    atr_regime_ratio        DOUBLE,             -- ATR_135m / rolling_20_median_ATR_135m
    tm_15m_aligned          BOOLEAN,
    tm_45m_aligned          BOOLEAN,
    tm_135m_aligned         BOOLEAN,
    tm_405m_aligned         BOOLEAN,
    mgc_tm135_aligned       BOOLEAN,            -- Cross-market Gold TM_135m alignment
    idx_concurrence_count   INTEGER,            -- 1, 2, or 3 concurrent Indices
    vwap_15m_dist_atr       DOUBLE,
    opposing_zone_room_r    DOUBLE,             -- Distance to nearest opposing BT_7H zone / ATR_135m
    data_partition_tag      TEXT NOT NULL       -- 'INSPECTED_OCT_DEC_2026' | 'UNSEEN_OOS_Q1_2027' ...
);

CREATE TABLE shadow_trade_outcomes (
    outcome_id              TEXT PRIMARY KEY,
    feature_row_id          TEXT NOT NULL REFERENCES causal_signal_features(feature_row_id),
    execution_tf            TEXT NOT NULL,      -- '135m' | '45m_FALLBACK' | '15m_SWING'
    sl_policy_id            TEXT NOT NULL,      -- e.g. '1.0x_ATR_135m'
    rr_planned              DOUBLE NOT NULL,    -- e.g. 1.25, 1.5, 2.0, 2.5
    cost_model_version      TEXT NOT NULL,      -- 'topstep_50k_v1'
    filled                  BOOLEAN NOT NULL,
    one_c_risk_dollars      DOUBLE,
    qty_50k                 INTEGER,
    exit_reason             TEXT,               -- 'TP' | 'SL' | 'FLATTEN_1650' | 'EARLY_CLOSE_FLATTEN'
    ambiguous_1m_bar        BOOLEAN NOT NULL,
    net_r                   DOUBLE,             -- Realized net R after commissions & slippage
    net_dollars_50k         DOUBLE,
    mfe_r                   DOUBLE,             -- Max Favorable Excursion before exit/flatten
    mae_r                   DOUBLE,             -- Max Adverse Excursion before exit/flatten
    hold_minutes            DOUBLE
);

CREATE TABLE strategy_registry (
    strategy_version        TEXT PRIMARY KEY,   -- e.g. 'bt7h_champ_v1.0'
    role                    TEXT NOT NULL,      -- 'CHAMPION' | 'CHALLENGER' | 'RETIRED'
    parent_version          TEXT,
    rule_or_model_uri       TEXT NOT NULL,
    train_window_utc        TEXT NOT NULL,
    validation_summary_json TEXT NOT NULL,
    promotion_gate_passed   BOOLEAN NOT NULL,
    human_approved_by       TEXT,
    human_approved_at_utc   BIGINT,
    created_at_utc          BIGINT NOT NULL
);

CREATE TABLE evaluation_runs (
    run_id                  TEXT PRIMARY KEY,
    evaluated_at_utc        BIGINT NOT NULL,
    champion_version        TEXT NOT NULL,
    challenger_version      TEXT NOT NULL,
    unseen_clusters_count   INTEGER NOT NULL,
    champ_oos_wr            DOUBLE NOT NULL,
    chall_oos_wr            DOUBLE NOT NULL,
    champ_oos_net_e_r       DOUBLE NOT NULL,
    chall_oos_net_e_r       DOUBLE NOT NULL,
    bootstrap_p_diff        DOUBLE NOT NULL,    -- Cluster-level paired bootstrap p-value
    cost_2x_expectancy_r    DOUBLE NOT NULL,
    drift_psi_score         DOUBLE NOT NULL,    -- Population Stability Index vs baseline features
    recommendation          TEXT NOT NULL       -- 'KEEP_CHAMPION' | 'PROPOSE_PROMOTION' | 'HALT_DRIFT'
);
```

### B.3 Anti-Overfitting & Statistical Promotion Gates
Because intraday futures setups cluster by session and have low trade frequency (`~3/week`), naive train/test splits or standard ML metrics (`AUC`) overfit rapidly. A **Challenger** can only trigger `PROPOSE_PROMOTION` to the Human Approval Gate when **ALL 6 gates pass simultaneously** on **strictly unseen OOS clusters** (`bar_135m_close_utc > model_frozen_at_utc`):

1. **Purged & Embargoed Walk-Forward CV:** During Challenger training, purge any training observations whose `[entry_time, exit_time]` overlaps a validation fold, plus a `24-hour` embargo buffer (`1` Globex day) to eliminate autocorrelation leakage across stacked zones and multi-day swings.
2. **Minimum Unseen Sample Floor:** At least **`N >= 30` new non-overlapping OOS clusters** (or `>= 50` combined unseen OOS clusters for ML models with `> 3` learned parameters).
3. **Paired Cluster-Bootstrap Superiority (`p <= 0.10` or Lower CI Bound > 0):** Resample by **trading week / Globex day blocks** (`10,000` bootstrap replicates) to confirm Challenger improves Net Expectancy (`ΔE >= +0.10R`) or maintains `E >= Champion` while improving OOS Net Win Rate by `>= +5%` without reducing `R:R` below break-even margin.
4. **2x Cost-Stress Survival:** Challenger must maintain positive net expectancy (`E > +0.15R`) under doubled commissions and slippage (`2.0x` cost model) and `100%` pessimistic ambiguous-bar resolution.
5. **Prop-Firm Risk Compliance:** Zero breaches of TopstepX `50K` `$1,000` Daily Loss and `$2,000` EOD Max Drawdown across all folds; Max DD `<= 4.0R`.
6. **Probability of Backtest Overfitting (`PBO < 0.25`):** When tuning thresholds or hyper-parameters across `K` candidates, apply Combinatorially Symmetric Cross-Validation (CSCV) to verify the selected Challenger is not an artifact of multiple hypothesis testing.

### B.4 Continuous Drift & Decay Monitoring (Feedback Loop)
Every week, `evaluation_runs` automatically checks live/shadow performance of the active Champion:
- **Feature Distribution Drift (`PSI > 0.25`):** Alerts if `ATR_135m` regime, `MGC` correlation frequency, or session mix shifts materially beyond the training baseline.
- **Sequential Performance Decay (CUSUM / Rolling 20-Trade Check):**
  - **Warning:** Rolling `20`-trade Champion WR drops `< 45%` (lower edge of `95% CI` for `64%` at `2.0R`) or rolling Max DD exceeds `3.5R`.
  - **Automatic Pause Proposal (`HALT_DRIFT`):** Rolling `25`-trade OOS net expectancy turns `<= 0.00R` -> alerts Long Dang to cut sizing (`0.25%`) or pause live alerts while Challengers retrain on the updated warehouse.

### B.5 Phased ML Rollout Roadmap (Sample-Size Governed)

| Phase | Required Unseen Clusters | Allowed Model Complexity | Specific Role in Strategy |
| :--- | :---: | :--- | :--- |
| **Phase 0 (Current)** | `0 – 59` | **Deterministic Rules Only (`CHAMPION_PURE_135M`)** | Fixed 4-filter rule (`Idx C1-4 + MGC TM135 + Own TM135 + LON/NY_RTH`), `1.0x ATR` SL, `1.5–2.0R` TP. Collect clean `shadow_trade_outcomes` across all `6` cases & `3` timeframes (`135m`, `45m`, `15m`). |
| **Phase 1** | `60 – 199` | **Regularized Meta-Labeling (`L2 Logistic` / Shallow `Depth-2` Tree, `<= 5` features)** | Predict `P(TP before SL | setup)` on *candidate* `BT_7H` signals (including `CHALLENGER_C3_BAR45` and `45m` fallback) to accept/reject marginal setups (e.g., `opposing_zone_room_r`, `atr_regime_ratio`, `holiday_flag`) and select between `1.5R` vs `2.0R` via calibrated probability (`EV = P * RR - (1 - P)`). |
| **Phase 2** | `>= 200` | **Calibrated Gradient Boosted / Contextual Policy + Quantile MAE/MFE Regression** | Predict conditional `MAE` and `MFE` quantiles (`q25, q50, q75`) per setup to dynamically choose: (1) optimal entry TF (`135m` vs `45m` pullback vs `15m` swing), (2) stop buffer multiplier (`0.85x–1.25x ATR` to avoid stop hunts without bloating `$250` risk), and (3) adaptive `TP` (`1.25R–2.5R`) strictly gated by Purged Walk-Forward + Human Approval. |
