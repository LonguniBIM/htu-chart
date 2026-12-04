# Implementation Plan: Prioritized Roadmap for Local Archive (`WP1` First), Causal Feature Store & Champion–Challenger ML Loop

> **Status:** Decisions Locked — Ready for Final Sign-Off Before `WP1` Implementation (`Review-First Gate` — no code will be written until Long Dang confirms `Go`)  
> **Governing Specification:** [bt7h-local-archive-ml-spec.md](./bt7h-local-archive-ml-spec.md)  
> **Architecture & Schemas Reference:** [bt7h-ml-archive-architecture.md](./bt7h-ml-archive-architecture.md)  
> **Strategy Evidence Baseline:** [bt7h-strategy-research-report.md](./bt7h-strategy-research-report.md)

---

## 1. Roadmap Overview & Prioritization Rationale

Because TopstepX enforces a `~60-day` bar history limit and drops expired contracts from search after rollover, **preserving `MES.Z26`, `MNQ.Z26`, `MYM.Z26`, and `MGC.G27` locally is time-critical** before the `2026-12-10 .. 2026-12-18` quarterly index roll window. Accordingly, the roadmap front-loads **WP1 (Local Archive + `warehouse.duckdb` + `Z26/G27` Snapshot/Freeze)** as an isolated, standalone toolkit before any feature engineering, app UI/alert integration, or ML modeling.

```text
  [WP1: PRIORITY 1 — Immediate]  Local Archive CLI + warehouse.duckdb + Freeze Z26/G27 + D:->E: Mirror
               │
               ▼
  [WP2: Week 1–2]                Daily 21:00 VN (+Wake Catch-Up) Scheduler + Z26->H27 Panama Rollover Continuity
               │
               ▼
  [WP3: Week 2–3]                Causal Feature Store + 1m Shadow Outcome Engine + Live Journal Import
               │
               ▼
  [WP4: Optional / Post-Review]  Production App Integration (Champion v1.0 Alerts & Strategy via S-L-P)
               │
               ▼
  [WP5: Data-Gated N>=30/60/200] Offline Champion-Challenger ML Loop + 6-Gate Promotion + Drift Monitor
```

---

## 2. Work Package 1 (`WP1` — PRIORITY 1): Local Archive CLI, `warehouse.duckdb` Init & `Z26`/`G27` Freeze

### 2.1 Placement & Isolation Design
- **Code Location (Inside GitHub Repo):** `research/archive/` (plus unit tests in `research/tests/`) inside `topstep-chart-app`, decoupled from `backend/app/` runtime and excluded from live server startup. Total source code footprint is `< 500 KB` (repo `.git` is currently `26.26 MiB`, well within GitHub's `100 MB/file` and `< 1–5 GB/repo` limits). Reuses pure read-only helpers from `backend/app/engine/` (`ohlcv.py`, `instruments.py`, `session_calendar.py`) and read-only `TopstepRestClient` only when `--heal-gaps` is explicitly passed.
- **GitHub Hygiene Guards:** Add `*.duckdb`, `*.duckdb.wal`, `*.pkl`, `*.joblib`, and `research/.venv/` to `.gitignore` (supplementing existing `data/`, `*.parquet`, `*.db`) so binary warehouse/ML files can never be pushed accidentally.
- **Warehouse Data Location (Outside Repo):**
  - Primary SSD (`D:` — `91.0 GB` free): `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse\`
  - Mirror Backup (`E:` — `88.1 GB` free): `E:\Backups\bt7h-research-warehouse\`

### 2.2 Proposed Files & Responsibilities (`WP1`)
| File | Responsibility | Key Interfaces / Functions |
| :--- | :--- | :--- |
| `research/archive/config.py` | Resolve `BT7H_WAREHOUSE_DIR` (`D:`), `BT7H_MIRROR_DIR` (`E:`), `REPO_DATA_DIR`, and guard against NAS/SMB paths for DuckDB writes. | `ArchivePaths`, `validate_local_ssd_path()` |
| `research/archive/warehouse.py` | Initialize `warehouse.duckdb` schema (`contract_catalog`, `contract_rollover_ledger`, `calendar_events`, `causal_signal_features`, `shadow_trade_outcomes`, `strategy_registry`, `evaluation_runs`) idempotently; upsert catalog metadata & query archive status. | `init_warehouse(db_path)`, `upsert_contract_catalog(...)`, `seed_champion_v1(...)` |
| `research/archive/snapshot.py` | Read-only export from `data/parquet/topstepx/sim|live/{cid}/{1m|5m|15m}.parquet`, optional import of recovered `MNQ.Z26` `1m` bars / TopstepX read-only gap heal, strict `ohlcv` validation, atomic `zstd` Parquet write, `SHA-256` calculation, `manifests/snapshot_ledger.jsonl` append, and `freeze` completeness gate (`>= 99%` expected open-session buckets). | `sync_contracts(...)`, `heal_1m_gaps(...)`, `freeze_contract(...)`, `verify_archive(...)` |
| `research/archive/mirror.py` | 1-way copy from `D:` warehouse to `E:` (or NAS/cloud staging folder) with post-copy `SHA-256` verification of every `.parquet`, `.duckdb`, and `.jsonl` file. | `mirror_warehouse(src, dest)` |
| `research/archive/cli.py` | Entrypoint exposing `init`, `sync`, `verify`, `freeze`, `mirror`, `status`. | `python -m research.archive.cli <subcommand>` |
| `research/tests/test_archive_wp1.py` | Isolated temp-dir tests covering schema idempotency, atomic Parquet write + `SHA-256` manifest, frozen-partition overwrite protection, `MNQ` gap merge, mirror verification, and SMB/UNC write rejection. | `pytest research/tests/test_archive_wp1.py` |

### 2.3 `WP1` Initial Execution Runbook (Immediately After Plan Approval)
1. `python -m research.archive.cli init` → Creates `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse\` + initializes `warehouse.duckdb` + seeds `bt7h_champ_v1.0` in `strategy_registry`.
2. `python -m research.archive.cli sync --heal-gaps --import-probe <scratch_mnq_1m_path>` → Archives all `1m`, `5m`, `15m` bars for `MES.Z26`, `MNQ.Z26` (merging the `53,739` recovered `1m` bars for full `2026-10-05..2026-12-04` coverage), `MYM.Z26`, and `MGC.G27`; logs `SHA-256` digests to `manifests/snapshot_ledger.jsonl`.
3. `python -m research.archive.cli verify` → Checks Parquet monotonicity, `SHA-256` parity against `snapshot_ledger.jsonl`, and open-session coverage percentages (`1m` & `15m`).
4. `python -m research.archive.cli mirror` → Mirrors verified snapshot to `E:\Backups\bt7h-research-warehouse\`.
5. **Pre-Expiry Freeze Schedule:** Run `freeze --contract CON.F.US.MES.Z26` (and `MNQ.Z26`, `MYM.Z26`) on **`2026-12-18`**, and `CON.F.US.MGC.G27` on **`2027-01-29`** (keeping daily sync running in `WP2` in the meantime).

### 2.4 `WP1` Acceptance & Verification Gates
- **Functional:** All `4` active contracts archived cleanly (`1m`, `5m`, `15m`) on `D:` and mirrored on `E:`; `MNQ.Z26` `1m` coverage matches `~60,198+` bars from `2026-10-05`; `freeze` refuses mutating frozen partitions without override; `warehouse.duckdb` shows `0 MB` background memory when CLI exits.
- **Automated Tests & Hygiene:** `pytest research/tests/test_archive_wp1.py` passes `100%`; `python harness/scripts/arch_check.py` exits `0`; `data/metadata.db` and `data/parquet/` remain untouched (`read-only` access verified).

---

## 3. Work Package 2 (`WP2` — Week 1–2): Automated Daily Sync, Task Scheduler & Rollover Continuity

### 3.1 Scope & Deliverables
1. **Windows Task Scheduler Automation (`research/archive/install_scheduler.ps1`):** Registers a daily task at **`21:00 Asia/Ho_Chi_Minh` (`VN`)** (`09:00 EST` / `10:00 EDT`) with **`StartWhenAvailable = $true`** (automatic catch-up when the PC boots or wakes if powered off at `21:00 VN`), executing `sync --heal-gaps` -> `verify` -> `mirror`. Runs headless in `~5–15` seconds and releases all RAM (`0 MB` idle).
2. **CME/COMEX Rollover Continuity Engine (`research/archive/rollover.py`):**
   - Registers incoming contracts (`H27` for `MES/MNQ/MYM`, `J27` for `MGC`) upon `/api/Contract/search` roll detection,
   - Computes `panama_offset = to_open - from_close` at `roll_cutoff_utc` (`contract_rollover_ledger`),
   - Builds `continuous_research/{root_symbol}/panama_backadjusted_{15m|405m}.parquet` strictly for multi-month `405m` `BT_7H` and `Trend Magic` warmup.
3. **Holiday & Macro Calendar Loader (`research/archive/calendar_seed.py`):** Populates `calendar_events` for `2026–2027` CME/COMEX early-close days and Tier-1 macro dates.
4. **Optional Cloud Cold-Backup Hook:** Documented `rclone sync` command copying `E:\Backups\bt7h-research-warehouse` -> Google Drive / OneDrive / S3 (`~3 MB` now, `< 300 MB` over 5 years).

### 3.2 `WP2` Verification Gate
- Simulated rollover test (`Z26 -> H27` synthetic overlap) verifies zero price jump in `panama_backadjusted_405m.parquet` while `raw_contracts/` retains exact unadjusted contract ticks.

---

## 4. Work Package 3 (`WP3` — Week 2–3): Causal Feature Store & `1m` Shadow Outcome Pipeline

### 4.1 Scope & Deliverables
1. **Causal Feature Pipeline (`research/ml/features.py`):** Reads `continuous_research/` (for `405m`/`135m` warmup) + `raw_contracts/` to compute `causal_signal_features` (`feat_v1`) for every closed `135m` `BT_7H` event, tagging `2026-10-05..2026-12-04` as `INSPECTED_OCT_DEC_2026` and all subsequent bars as `UNSEEN_OOS_*`.
2. **Shadow Outcome Engine (`research/ml/outcomes.py`):** Runs `1m`-resolved simulations (`16:50 ET` / early-close flatten, TopstepX `50K` commissions + `1 tick/side` slippage, SL-first tie-break) across `135m`, `45m`, and `15m` entries and `R:R` grid `{1.0, 1.25, 1.5, 2.0, 2.5}`, writing `shadow_trade_outcomes`.
3. **Live Execution Journal Importer (`research/ml/journal.py`):** CLI/CSV importer into `live_execution_journal` to compare real TopstepX execution slippage against simulated assumptions.

### 4.2 `WP3` Verification Gate
- Parity check: running `WP3` over `INSPECTED_OCT_DEC_2026` reproduces `bt7h_champ_v1.0` metrics (`n = 25`, `64.0% WR`, `+0.712R`, `+17.81R`, `MDD = 2.00R`) within `<= 0.01R` tolerance against `scratch/final_validation.json`.

---

## 5. Work Package 4 (`WP4` — Optional, Post-Review): Production App Integration

- **Trigger:** Only after Long Dang reviews live shadow performance and explicitly authorizes modifying `backend/app/`.
- **Workflow Constraint:** Must follow `AGENTS.md` S-L-P protocol (`brief_gate.py`, Peer `swarm` worktree, `build_verifier.py`, 2-pass Codex Room review on immutable SHA, `receipt.py`).
- **Scope (when authorized):**
  1. Add `MGC` `TM_135m` status + **`[CHAMPION v1.0 ELIGIBLE]`** / **`[SKIP: ...]`** tag to Telegram alert formatting in `backend/app/services/alert_service.py` (passive read-only informational display only).
  2. Add `Bt7hChampionStrategy` to `backend/app/engine/strategies/` for one-click visualization in the chart Backtest Viewer (`F08`).

---

## 6. Work Package 5 (`WP5` — Data-Gated): Closed-Loop Champion–Challenger ML Self-Improvement

### 6.1 Activation Thresholds (Strict Anti-Overfitting)
- **Stage 5A (Immediate after `WP3`, `N >= 0` unseen):** Weekly read-only `evaluation_runs` report comparing `Champion v1.0` vs `CHALLENGER_C3_BAR45` vs `CHAMPION_ADAPT_TF`, plus `PSI` feature drift and rolling `20`/`25`-trade `CUSUM` alerts.
- **Stage 5B (`N >= 60` unseen OOS clusters, ~4–5 months):** Enable `Phase 1` **Regularized Meta-Labeling (`L2 Logistic / Depth-2 Tree`, `<= 5` features)** and `1.5R / 2.0R` probability-weighted selector under Purged & Embargoed Walk-Forward CV + the **6 Promotion Gates** (FR-D3).
- **Stage 5C (`N >= 200` unseen OOS clusters, ~12–15 months):** Enable `Phase 2` **Quantile `MAE`/`MFE` Regression** (`q25/q50/q75`) for adaptive stop buffers and `135m` vs `45m` pullback selection.
- **Human Approval CLI (`research/ml/cli.py approve-promotion --run-id ...`):** No Challenger ever becomes active Champion without an explicit signed `human_approved_by` record in `strategy_registry`.

---

## 7. Confirmed Decisions & Final Sign-Off Gate (Before Coding `WP1`)

Confirmed decisions recorded from Long Dang (`2026-12-04`):
1. **Primary & Mirror Paths (Confirmed):** `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse\` (Primary SSD) and `E:\Backups\bt7h-research-warehouse\` (Mirror).
2. **Toolkit Placement & GitHub Hygiene (Confirmed):** Source code under `topstep-chart-app/research/` (pushed to GitHub, `< 500 KB`); all binary Parquet/DuckDB/ML artifacts stored outside the repo on `D:`/`E:` and blocked by `.gitignore`.
3. **Daily Sync Schedule in `WP2` (Confirmed):** **`21:00 VN` (`Asia/Ho_Chi_Minh`)** daily with **`StartWhenAvailable = $true`** automatic catch-up on PC wake/boot.

**Remaining Final Gate:** Reply to authorize starting **`WP1` implementation** (`config.py`, `warehouse.py`, `snapshot.py`, `mirror.py`, `cli.py`, `.gitignore` binary guards, `research/tests/test_archive_wp1.py`, and initial `Z26`/`G27` archive + `D: -> E:` mirror), pausing after `WP1` verification before starting `WP2`/`WP3`.
