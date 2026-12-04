# Implementation Plan (Candidate v2): Staged Local Archive (`WP1A/1B`), Causal Research Pipeline & Feasibility-Gated ML

> **Document Role:** Deliverable **F — Proposed Implementation PLAN Revision (`Candidate v2`)**  
> **Plan Status:** **APPROVED IMPLEMENTATION PLAN (`v2`) — Gate 0 Signed Off (`2026-12-05`), Ready for `WP1A`**  
> **Pinned Baseline Commit SHA:** `110f47f64c0508034eb4ef53c675112daf69e146` (`main`)  
> **Original Committed v1 Plan (Preserved Unchanged):** [bt7h-local-archive-ml-implementation-plan.md](./bt7h-local-archive-ml-implementation-plan.md)  
> **Governing Candidate Spec:** [bt7h-local-archive-ml-spec.candidate-v2.md](./bt7h-local-archive-ml-spec.candidate-v2.md)  
> **Counter-Review Authority:** [bt7h-counter-review-2026-12-04.md](./bt7h-counter-review-2026-12-04.md)  
> **Authority Notice:** Zero `WP1` implementation, live archive writes, scheduler installs, or `backend/` changes have been performed.

---

## 1. Execution Architecture & Prioritization Rationale

Because TopstepX enforces a rolling `~60-day` history ceiling and removes expired contracts from `/api/Contract/search`, preserving `MES.Z26`, `MNQ.Z26`, `MYM.Z26`, and `MGC.G27` (`3.82 MiB` raw `1m/5m/15m` footprint measured in `NEW-01`) before the **`2026-12-10`** conservative preservation cutoff (CME customary roll `2026-12-14`; expiration `2026-12-18`) remains **Priority 1**.

To eliminate the original plan's critical-path bloat (`F01`, `F09`, `F25`), Candidate v2 splits `WP1` cleanly into **`WP1A` (lean immutable capture core — execute immediately after owner sign-off)** and **`WP1B` (crash recovery, finalization/correction lifecycle, pinned `E:` mirror & clean-dir restore)**. Production app integration (`WP4`) moves to a decoupled optional branch, and ML learners (`WP5B/5C`) remain gated behind deterministic shadow collection (`WP5A`) and feasibility experiments (`S01`, `S04`).

```text
[Gate 0: COMPLETED (2026-12-05) — REOPEN-1..3 (Opt A) + OWNER-4 Google Drive]
       │
       ▼
[WP1A: Pre-Dec-10 Urgent]  Lean Archive CLI + Minimal Catalog + Read-Only Adapter + Manifest Commit + Fixed Coverage + 429 Heal + Z26/G27 Freeze
       │   (Passes V01-core, V02, V03, arch_check.py)
       ▼
[WP1B: Post-Freeze]        Crash Matrix Recovery + Finalization/Revision Lifecycle + Pinned E: Logical Mirror + Clean Restore (V04) + Tier-3 Off-Device
       │
       ├───────────────────────────────────────────────────┐
       ▼                                                   ▼
[WP2A: Daily Ops]                                    [WP2B: Calendar & Rollover]
21:00 VN Scheduler + StartWhenAvailable + Lock       CME/COMEX Lifecycle + Same-Time Panama Basis
+ Live Contention Gate (B04 <= 10% p95 lag)          + Invertible Raw Mapping (V05)
       │                                                   │
       └───────────────────────┬───────────────────────────┘
                               ▼
                        [WP3A: Causal Feature Store]
                        Pure Adapters + Allowlist (F24) + Fail-Closed MGC + V07
                               │
                               ▼
                        [WP3B: Tick-Safe Execution & Portfolio]
                        Isolated Engine + Scalar Oracle + Topstep 16:05 ET / $1.22/$1.92
                        + Integer Ticks + Fit-Before-Reservation + V06, V08
                               │
                               ▼
                        [WP3C: Historical Reconciliation]
                        Archived Scratch Provenance + 5-Stage Delta Gate (V09)
                               │
                               ├───────────────────────────────────┐
                               ▼                                   ▼
                        [WP5A: Shadow & Campaigns]          [WP4: Optional App Branch]
                        Frozen Campaigns + Trial Ledger     Explicit Owner Auth + Full Repo
                        + Descriptive Alerts (NULL sparse)  S-L-P + 2-Pass Codex Room Review
                               │
                               ▼
                        [WP5B/C: Conditional ML (N >= 60 / S01 + S04 Pass)]
                        1-3 Reg. Logistic First -> NIST CUSUM (S05) -> Hash-Bound Approval
```

---

## 2. Ordered Delivery Slices & Work Packages

### Gate 0 — Owner Sign-Off & Baseline Freeze (**COMPLETED `2026-12-05`**)
- Recorded Owner decisions (`2026-12-05`): **`REOPEN-1` Approved** (immutable snapshots + post-expiry finalizations + superseding revisions, zero `--force-reverify` overwrite), **`REOPEN-2` Approved** (`topstep_50k_combine_dll1000_v1`: `$50K` Trading Combine, optional `$1,000` DLL enabled, `$2,000` MLL, `16:05 ET` operational cutoff, `$1.22`/`$1.92` fees), **`REOPEN-3` Approved (`Option A`)** (Win Rate + Net Expectancy primary + Net `$`/Offered Opportunity & Retention `%` guardrails + unified state machine), and **`OWNER-4` Approved** (**Google Drive Sync Folder** for non-destructive Tier-3 pinned recovery exports; zero live DuckDB in sync folder).
- Freeze git baseline SHA, `research/.venv` lock (`BT7H_RESEARCH_VENV`), and exact path configuration (`BT7H_WAREHOUSE_DIR`, `BT7H_MIRROR_DIR`, `BT7H_GDRIVE_BACKUP_DIR`) immediately upon `WP1A` launch authorization.

### `WP1A` — Immediate Immutable Preservation Core (**Priority 1 — Execute Before `2026-12-10`**)
- **Code Modules (`research/archive/`, `< 500 KB` total):**
  - `config.py`: Canonical `BT7H_WAREHOUSE_DIR` (`D:`), `BT7H_MIRROR_DIR` (`E:`), path overlap/SMB rejection (`F03`), fail-fast on alias conflict.
  - `lock.py`: OS-enforced single-writer warehouse lock (`BUSY`/wait behavior, `F01`).
  - `source_adapter.py`: Dedicated read-only reader reading `data/parquet/` + SQLite read-only URI / bounded `backup()` snapshot (honoring WAL/SHM, **zero `SqliteStore` import**, `F02`), closed-bar `capture_horizon_utc`, coherent drift check.
  - `catalog.py`: Minimal DuckDB `WP1` schema only (`archive_datasets`, `archive_generations`, `archive_files`, `ingestion_runs`, `coverage_audits`, `coverage_holes`, `bar_integrity_failures`, `contract_lifecycle`, `contract_finalizations` — **zero Champion or ML seeding**, `F25`) keyed by composite `(provider, live_mode, contract_id, timeframe, source_kind)` (`F03`).
  - `coverage.py`: Fixed requested-interval `[requested_start_utc, capture_horizon_utc)` Globex schedule completeness, `NOT_APPLICABLE` zero-denominator handling, hole taxonomy, native `1m`/`5m`/`15m` preservation & cross-check (`F05`).
  - `healer.py`: Bounded `429`-aware TopstepX read-only backfill wrapper (`Retry-After`, jitter backoff, `<= 40 req/30s` shared ceiling, `ALLOWED_READONLY_ENDPOINTS` only, `F05`) + explicit probe staging import (`MNQ.Z26` `53,739` `1m` bars).
  - `publisher.py` & `cli.py`: Stages `zstd` Parquet -> computes `SHA-256` -> moves to immutable `generations/<gen_id>/raw_contracts/` -> writes `manifest.json` `.tmp` + `fsync` -> atomic `CURRENT.json` swap (**sole commit point**, `F01`) -> appends `snapshot_ledger.jsonl` & updates DuckDB projection. CLI commands: `init`, `sync`, `verify`, `status`.
  - `.gitignore` guard: Ignore `*.duckdb`, `*.duckdb.wal`, `*.pkl`, `*.joblib`, `research/.venv/`.
- **Acceptance Gates (`WP1A`):** `V01`-core (composite `sim`/`live` PK, `1m/5m/15m` hashes, writer lock), `V02` (SQLite non-mutation & source drift), `V03` (fixed coverage denominator, `429` budget, native/derived check), immediate snapshot of `MES.Z26`, `MNQ.Z26` (merged with `53,739`-bar probe), `MYM.Z26`, `MGC.G27` + scratch provenance archive, and `arch_check.py` exit `0`.
- **Failure / Stop Condition:** Any write to `data/`, missed manifest commit authority, masked `429`/short-page hole marked complete, or `arch_check.py` violation aborts `WP1A`.

### `WP1B` — Crash Recovery, Finalization Lifecycle & Recoverable Mirrors (Post-Freeze)
- **Deliverables:**
  - Crash-matrix recovery (`recover.py`): Detects incomplete staging orphans vs committed `CURRENT.json` manifests, deterministically rebuilds `warehouse.duckdb` & `snapshot_ledger.jsonl` from committed manifests, quarantines corrupt generations (`F01`).
  - Lifecycle commands (`finalize`, `supersede`): Separate `contract_finalizations` (`2026-12-18` for `Z26`, `2027-01-29` for `G27`) + additive `supersedes_generation_id` corrections; zero `--force-reverify` overwrite (`F04`, `REOPEN-1`).
  - Pinned-generation logical mirror (`mirror.py`, `restore` CLI): Pins committed `gen_id`, writes `E:` staging, copies quiescent checkpointed/rebuilt DuckDB, verifies all `SHA-256` hashes + DuckDB smoke query before swapping `E:` pointer, retains `>= 1` prior good recovery point (`F06`).
  - Tier-3 off-device export runbook (`OWNER-4`): Non-destructive versioned copy of verified pinned `E:` generations into **Google Drive Sync Folder** (`BT7H_GDRIVE_BACKUP_DIR`, zero mutable DuckDB inside sync folder, zero deletion propagation) because `D:` and `E:` share single NVMe `Disk 0` (`NEW-01`).
- **Acceptance Gates (`WP1B`):** Full `V01` crash matrix (crash at all 5 boundaries) + `V04` (mid-copy interrupt, 1-byte corruption, clean-dir restore equivalence).

### `WP2A` — Automated Daily Capture (`21:00 VN` + Catch-Up)
- **Deliverables:** `research/archive/install_scheduler.ps1` creating Windows Task Scheduler job (`21:00 Asia/Ho_Chi_Minh`, timezone-independent UTC trigger config, `StartWhenAvailable = true`, exclusive warehouse lock, bounded `1 writer / 2 threads / 2 GiB DuckDB / 4 GiB RSS / 10 GiB temp`, separate timing breakdown for unchanged sync / delta sync / network heal, exit-code receipt).
- **Acceptance Gate (`WP2A`):** `V02/V03/V04` verified on Windows host + **`B04`** live-app contention telemetry confirming `0` extra disconnects/drops and `<= 10%` p95 feed/API latency increase (`F09`).

### `WP2B` — Contract Calendar & Same-Time Panama Rollover (`F07`, `F08`)
- **Deliverables:** `calendar_seed.py` (sourced exchange roll `Dec 14`, expiration `Dec 18`, FND, holidays, macro release provenance `available_at_utc`) + `rollover.py` (same-time `close_new(t*) - close_old(t*)` overlap basis, `roll_applied_as_of_utc`, invertible raw mapping `raw = adj - cum_offset`, explicit `INELIGIBLE`/raw-reset fallback when overlap is absent, `24h` pre-roll policy labeled research rule).
- **Acceptance Gate (`WP2B`):** `V05` (10-pt basis + 2-pt genuine move preserved, round-trip tick inversion, missing-overlap fallback, decision stability under future roll edits).

### `WP3A` — Causal Feature Store & Allowlist (`F13`, `F24`)
- **Deliverables:** `research/ml/features.py` reusing pure `ohlcv.py`, `bt7h.py`, `bt7h_signals.py`, `indicators.py`, and `_CausalTfSnapshotIndex` semantics via adapters; decision-time `feature_allowlist_v1` isolating `bt7h_dataset_service:963-1007` forward-excursion flags; causal arrival clocks; fail-closed `MGC` backward as-of join; explicit support window verification (`>= 99%` required per feature/label interval).
- **Acceptance Gate (`WP3A`):** `V07` (future bar mutation invariance, excursion-flag isolation, stale `MGC` rejection, `405m` boundary enforcement, macro revision provenance).

### `WP3B` — Isolated Tick-Safe Topstep Simulator & Portfolio Arbitrator (`F10–F12`, `F14–F15`)
- **Deliverables:**
  - `research/sim/engine.py` + `oracle.py`: Independent research `1m` execution simulator verified against a pure scalar oracle (production `backend/app/engine/backtester.py` untouched, `F14`).
  - Versioned `account_cost_profiles` (`REOPEN-2` confirmed `topstep_50k_combine_dll1000_v1`: `$50K` Trading Combine, `$1,000` DLL enabled, `$2,000` MLL, `16:05 ET` operational cutoff ahead of `16:08 ET` liquidation / `16:10 ET` close, `$1.22/$1.92` RT fees).
  - Outward integer tick rounding (`ceil`), post-rounding `qty`, `net_r_deployed` + `opportunity_budget_return`, dynamic `mins_to_effective_flatten` reporting `RR=2.0` vs `RR=1.5` counts, explicit terminal reasons (`FILLED`, `NO_FILL`, `EXPIRED`, `CAPITAL_REJECTED`, `PORTFOLIO_SUPPRESSED`, `DATA_UNRESOLVED`).
  - `research/sim/portfolio.py`: Chronological **fit-before-reservation** arbiter (`qty >= 1` pre-filter -> `MES > MYM > MNQ` ranking -> `1` open Index lock -> zone consumption strictly on fill), full funnel logging, and unambiguous manual CSV journal importer keyed by `(campaign_id, opportunity_id, strategy_id, symbol, entry_bar_utc)`.
- **Acceptance Gates (`WP3B`):** `V06` (hand-computed tick/cost/profile/MLL fixtures) + `V08` (unaffordable `MNQ` before `MES`, tie-breaks, no-fill zone preservation, same-minute occupancy, journal matching).

### `WP3C` — Historical Reconciliation & Campaign Evaluation Harness (`F17–F19`, `NEW-02`)
- **Deliverables:** Replay archived scratch snapshot inputs under both `legacy_v1_1650` (`25 / 64.0% / +0.712R / +17.81R / +$2,676.13`) and `topstep_50k_combine_dll1000_v1` (`21 / 66.67% / +0.586R / +12.31R / +$2,458.63`) explaining every row delta; build frozen `evaluation_campaigns` + append-only `trial_ledger` + grouped label-support purger.
- **Acceptance Gates (`WP3C`):** `V09` (legacy-vs-corrected diagnostic report) + `S02` (grouped purge & embargo validation) + `S03` (`1m` feed-latency execution sensitivity). *(Optional `B01–B03` benchmarks run only if triggered by measured runtime bottlenecks.)*

### `WP5A` — Descriptive Shadow Collection & Unified Governance (`F18`, `F20`, `F23`)
- **Deliverables:** Weekly deterministic shadow & drift report comparing `CHAMPION_PURE_135M`, `CHAMPION_ADAPT_TF`, and `CHALLENGER_C3_BAR45` across full funnels (`INSPECTED_OCT_DEC_2026` quarantined from unseen metrics); unified non-circular state machine (`INSUFFICIENT_EVIDENCE | REJECTED | STATISTICALLY_ELIGIBLE -> PROPOSED -> APPROVED -> ACTIVE`); SHA-256 hash-bound approval CLI; **descriptive** rolling `20/25` warning alerts (never labeled `CUSUM`) + `NULL / NOT_ESTIMABLE` for sparse `PBO`/`PSI`.
- **Acceptance Gates (`WP5A`):** `S01` (preregistered paired fresh ablations at planned `1`-look `Holm alpha=0.10`) + `S03` (state-machine hash-invalidation tests).

### `WP5B` / `WP5C` — Conditional ML Feasibility & Calibrated Monitoring (**Deferred Pending Gate**)
- **`WP5B` Unlock Criteria:** Reaching `N >= 60` unseen clusters triggers **`S04` Feasibility Review** (`N_eff` groups, class balance, calibration stability). Only if `S04` + `S01` justify complexity: train **`1–3` prespecified causal features via regularized L2 Logistic Regression** using action-specific net EV (`F21`) against intercept-only and frozen deterministic rules, plus activate **`S05`** calibrated NIST `CUSUM (k, h, ARL)` simulation (`F23`).
- **`WP5C` Unlock Criteria:** `N >= 200` feasibility checkpoint + demonstrated untouched learning-curve improvement before any shallow trees or quantile `MAE`/`MFE` execution policy. Defer indefinitely if deterministic Champion + simple rules meet Owner objectives.

### `WP4` — Optional Production App Branch (**Independently Authorized**)
- Completely decoupled from `WP1–WP5` critical paths (`F25`). Requires explicit separate authorization from Long Dang, strict `S-L-P` Peer worktree execution, `build_verifier.py` pass, 2-pass Codex Room review on immutable SHA, and `receipt.py` verification before touching `backend/app/`.

---

## 3. Consolidated Validation, Statistical & Benchmark Matrix

| ID | Category & Timing | Core Requirement Summary |
| :--- | :--- | :--- |
| **`V01`** | Correctness (`WP1A` / `WP1B`) | Composite `(provider, live_mode, contract_id, timeframe, source_kind)`, 5-boundary crash matrix, writer lock, superseding immutable revisions. |
| **`V02`** | Correctness (`WP1A`) | Read-only SQLite non-mutation (`0` live writes/init), concurrent live mutation drift detection & fail-closed tagging. |
| **`V03`** | Correctness (`WP1A`) | Fixed requested-interval Globex denominator, `EDT/EST`/holiday/partial-bar fixtures, short-page hole classification, bounded `429` + `40 req/30s` ceiling. |
| **`V04`** | Durability (`WP1B`) | Interrupted `D: -> E:` mirror preserves prior recovery point, 1-byte tamper detection, full clean-directory restore & catalog rebuild. |
| **`V05`** | Continuity (`WP2B`) | Same-time overlap basis (`10-pt` basis + `2-pt` true move), invertible raw tick coordinates, missing-overlap reset fallback. |
| **`V06`** | Simulator (`WP3B`) | Scalar oracle parity, integer tick outward rounding, `$249.94->$250.24` MYM sizing flip, `16:05 ET` vs `16:10 ET` vs `16:50 ET`, trailing open-equity MLL. |
| **`V07`** | Causality (`WP3A`) | Future bar mutation invariance, forward-excursion flag isolation (`F24`), fail-closed stale `MGC`, `405m` zone timing, macro release provenance. |
| **`V08`** | Portfolio (`WP3B`) | Fit-before-reservation (`qty=0` `MNQ` before affordable `MES`), tie-break symmetry, no-fill zone retention, same-minute occupancy, journal match/ambiguity. |
| **`V09`** | Reconciliation (`WP3C`) | Anchored 5-stage scratch replay (`25/64%/+17.81R` legacy vs `21/66.67%/+12.31R / +$2,458.63` corrected) with complete row-level explanation. |
| **`B04`** | Mandatory Contention (`WP2A`) | App + scheduled sync (`1/2` threads) shows `0` extra disconnects/drops and `<= 10%` p95 feed/API latency increase. |
| **`B01–B03`** | Optional Benchmarks (Non-Blocking) | `B01` chunking (`>= 30%` net gain on `W1/W5/W10`), `B02` feature vectorization vs `_CausalTfSnapshotIndex`, `B03` 15/45-variant DuckDB/Polars sweeps. |
| **`S01–S04`** | Mandatory Statistics (`WP3C–WP5B`) | `S01` paired fresh ablations; `S02` grouped purge + embargo test; `S03` `>= 1m` delay & state machine; `S04` `1–3` logistic feasibility vs intercept/deterministic. |
| **`S05`** | Deferred Calibration (`WP5B`) | Full `T x K` `PBO/CSCV` matrix, sparse-bin `PSI` rules, and stationary NIST `CUSUM (k, h, ARL)` false-alarm modeling. |

---

## 4. Regression Baseline & Non-Destructive Rollback Protocol

### 4.1 Truthful Pre-Existing Focused Test Baseline (`F25`)
As documented in the Independent Review (`evidence/focused_tests.log` on commit `110f47f64c0508034eb4ef53c675112daf69e146`), running the 10-file backend focused suite produced **`131 passed, 2 failed, 133 total` (`exit 1`)** due to two pre-existing worker cold-start timeout failures in `backend/tests/test_backtest_engine_worker.py` (`test_metadata_mismatch_max_bars_pruning_and_worker_pid_death` and `test_fallback_json_sizing_timeout_unblocks_next_job` under a `1.5s` deadline). Candidate v2 records this baseline accurately without claiming a 100% pass or relaxing assertions; `WP1–WP3` unit tests run cleanly in isolation under `research/tests/`.

### 4.2 Non-Destructive Rollback Policy
1. **Archive Rollback:** Repoint `CURRENT.json` to an earlier verified immutable `generations/<prior_gen_id>/manifest.json` and rebuild `warehouse.duckdb` projections from committed manifests (`never rewrite or delete committed generation bytes`).
2. **Corrections:** Historical repairs emit a new `supersedes_generation_id` revision preserving the original snapshot hash and finalization audit trail.
3. **Strategy / Model Rollback:** Switching `ACTIVE` role back to a prior frozen Champion is an explicit logged registry transition (`strategy_registry`) requiring hash verification; descriptive drift alerts never mutate live roles automatically.
