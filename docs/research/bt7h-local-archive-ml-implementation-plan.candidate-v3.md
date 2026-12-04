# Implementation Plan (Candidate v3): Staged Local Archive (`WP1A/1B`), Causal Research Pipeline & Non-Circular Evaluation

> **Document Role:** Deliverable **F — Proposed Implementation PLAN Revision (`Candidate v3`)**  
> **Plan Status:** **`CANDIDATE_V3 — READY FOR FINAL DESIGN REVIEW ROUND 2 OF 3`**  
> **Repository Submission Anchor:** Prepared on `9671ca61e4b6efb1f95ac66b8b28622ff24d408b` (`main`)  
> **Governing Candidate SPEC:** [bt7h-local-archive-ml-spec.candidate-v3.md](./bt7h-local-archive-ml-spec.candidate-v3.md)  
> **Round 1 Counter-Review Authority:** [bt7h-counter-review-r1-2026-12-05.md](./bt7h-counter-review-r1-2026-12-05.md) (`R1–R9`, `DR-NEW-01`, `DR-NEW-02`, `IG-01..IG-09`)  
> **Authority Notice:** Zero `WP1` implementation, live archive writes, scheduler installs, or `backend/` changes have been performed.

---

## 1. Repaired Execution Graph & Non-Circular Architecture (`R7` / `DR-NEW-02`)

Because TopstepX's rolling `~60-day` retrieval horizon and search retirement (observed as dated account evidence on `2026-12-04`) expose `MES.Z26`, `MNQ.Z26`, `MYM.Z26`, and `MGC.G27` (`3.82 MiB` reported raw `1m/5m/15m` footprint) ahead of the conservative `2026-12-10` target (`2026-12-14` CME customary roll; `2026-12-18` expiry), **`WP1A` immediate immutable capture** remains Priority 1.

Candidate v3 removes all circular dependencies identified in `DR-NEW-02 / R7`:
- Minimal publication crash tests (`V01-WP1A`) and the `POLARS_MAX_THREADS=2` pool fixture (`V01-RES`) run directly inside **`WP1A`**.
- `policy_definitions` migrates into **`WP3A`** and `campaign_manifests` into **`WP3B`** *before* `live_execution_journal` or shadow outcomes consume `campaign_id`.
- **`WP5A-Harness`** (collection schema, preregistration, and `S02`/`S03b` truth-table fixtures) sits immediately after `WP3B` so fresh deterministic collection begins without waiting for **`WP5A-Decision`** (`S01` empirical superiority tests) or **`WP3C`** (`V09` historical evidence reconciliation).

```text
[Gate 0: Final Design Review Round 2 PASS + Separate Owner WP1A Authorization]
       │
       ▼
[WP1A: Urgent Pre-Dec-10 Core]  Atomic manifest.json Commit + Separate CURRENT.json + RO Adapter (0 SqliteStore)
       │                        + POLARS_MAX_THREADS=2 (V01-RES) + Minimal Commit Crashes (V01-WP1A)
       │                        + Fixed Coverage & Shared-Budget Guard (V02, V03, IG-01/IG-02)
       ▼
[WP1B: Recoverability]          Full 5-Boundary Crash Recovery + Horizon-Driven finalize/supersede (R3)
       │                        + Pinned E: Restore (V04) + Google Drive LOCAL_EXPORT_READY -> REMOTE_CONFIRMED (IG-03)
       ├───────────────────────────────────────────────────┐
       ▼                                                   ▼
[WP2A: Daily Automation]                             [WP2B: Lifecycle & Rollover]
21:00 VN Scheduler + Exclusive Lock                  Horizon Calendar + Same-Time Panama Overlap
+ B04 Live-App Contention Gate (IG-09)               + Available-At Causal Check + V05 (IG-04)
       │                                                   │
       └───────────────────────┬───────────────────────────┘
                               ▼
                        [WP3A: Causal Features & Policy Specs]
                        100% Required Support Windows (R2) + policy_definitions (R5)
                        + feature_allowlist_v1 (F24) + V07 (IG-04)
                               │
                               ▼
                        [WP3B: Tick-Safe Simulator & Journal]
                        topstep_50k_combine_dll1000_v1 (16:05 ET) + Scalar Oracle
                        + campaign_manifests + Fit-Before-Reservation + V06, V08 (IG-05)
                               │
         ┌─────────────────────┼───────────────────────────────┐
         ▼                     ▼                               ▼
[WP5A-Harness]          [WP3C: Historical Evidence]     [WP4: Optional App Branch]
Freeze Policy (IG-07)   (Off Critical Path!)            Separate Owner Auth
+ S02/S03b Truth Table  Archived Scratch Replay (V09)   + Full S-L-P & 2-Pass
-> START FRESH SHADOW   or Honest NOT_REPRODUCED        Codex Room Review
COLLECTION IMMEDIATELY  (IG-06)
         │
         ▼ (Only once N_groups >= 30 unseen accumulates)
[WP5A-Decision]
Predeclared S01 Paired Ablations (Holm alpha=0.10) + Option A Conjunction
         │
         ▼ (Conditional: N_groups >= 60 + S04 Feasibility PASS)
[WP5B -> WP5C: Feasibility-Gated ML]
1-3 Reg. Logistic (S04) + NIST CUSUM ARL (S05 / IG-08) -> Conditional Phase 2 (N >= 200)
```

---

## 2. Ordered Delivery Slices & Work Packages

### Gate 0 — Final Design Review & Authorization Boundary
- Candidate v3 carries forward Long Dang's recorded `2026-12-05 00:51` owner choices (`REOPEN-1..3` Option A, `OWNER-4` Google Drive Sync Folder) cleanly separated from Round 2 design review PASS and explicit `WP1A` coding authorization.
- Pre-coding lock: verify `git_sha`, isolated `BT7H_RESEARCH_VENV`, `POLARS_MAX_THREADS=2`, and non-overlapping `BT7H_WAREHOUSE_DIR` (`D:`), `BT7H_MIRROR_DIR` (`E:`), and `BT7H_GDRIVE_BACKUP_DIR`.

### `WP1A` — Urgent Immutable Preservation Core (**Priority 1 — Before `2026-12-10` Target**)
- **Deliverables (`research/archive/`):**
  - `config.py`: Canonical path validation, `POLARS_MAX_THREADS` enforcement prior to any Polars import (`R9`), reject alias drift (`RESEARCH_WAREHOUSE_DIR`), ban SMB/sync-folder DuckDB paths.
  - `lock.py`: OS-enforced single-writer warehouse lock (`locks/warehouse.lock`, bounded wait / `BUSY`).
  - `source_adapter.py`: Read-only Parquet + WAL-respecting SQLite URI / bounded `backup()` snapshot (**zero `SqliteStore` instantiation**, `F02`), closed-horizon capture + drift detection.
  - `catalog.py`: Minimal archive-only DuckDB schema (`archive_*`, `coverage_*`, `bar_integrity_failures`, `contract_lifecycle`, `contract_finalizations` — **zero strategy/ML tables**, `F25`) with composite dataset identity `(provider, live_mode, contract_id, timeframe, source_kind)`.
  - `coverage.py`: Fixed requested-interval Globex denominator, `NOT_APPLICABLE`, hole taxonomy, native `1m/5m/15m` parity checks (`F05`).
  - `healer.py`: Opt-in `429`-aware healing (`Retry-After`, jitter backoff) checking cross-process headroom; emits **`HEAL_DEFERRED_NO_SHARED_BUDGET`** when concurrent live app budget cannot be coordinated against ProjectX `50 req/30s` (`R2`), while verified non-concurrent windows and validated staging imports (`MNQ.Z26` `53,739` bars) proceed cleanly.
  - `publisher.py` & `cli.py` (`init`, `sync`, `verify`, `status`): Sole atomic commit at `generations/<gen_id>/manifest.json` `.tmp -> fsync -> os.replace` (`R1`); separate rollback-safe `CURRENT.json` pointer; post-commit DuckDB & JSONL projections; zero `--force-reverify` overwrites. `.gitignore` updated (`*.duckdb*`, `*.pkl`, `*.joblib`, `research/.venv/`).
- **Mandatory Acceptance Gates (`IG-01`, `IG-02` — All `NOT RUN` Today):**
  - `V01-WP1A` (minimal crash boundaries: pre-manifest, post-manifest/pre-CURRENT, post-CURRENT/pre-catalog; composite `sim/live` identity; rollback pointer preserved), `V01-RES` (`POLARS_MAX_THREADS=2` verified in fresh subprocess), `V02` (`0` live DB writes), `V03` (fixed coverage & `HEAL_DEFERRED_NO_SHARED_BUDGET`), `arch_check.py` exit `0`, and immediate `Z26`/`G27` + scratch provenance capture.

### `WP1B` — Full Recovery, Horizon Finalization & Verified Two-State Backups
- **Deliverables:** `recover.py` (5-boundary crash replay, orphan cleanup, manifest-only catalog rebuild), `finalize` & `supersede` commands driven by sourced **`terminal_target_utc` + `terminal_policy`** (`POST_EXPIRY_COMPLETE` vs `FND_LIMITED_RESEARCH_HORIZON`; never hardcode `MGC.G27` FND as post-expiry, `R3`), pinned `E:` logical mirror & clean-dir `restore` (`V04`), and two-state Google Drive export CLI/runbook tracking `LOCAL_EXPORT_READY` -> `REMOTE_CONFIRMED` with independent download-and-hash restore (`IG-03 / V04-REMOTE`, `R4`).
- **Acceptance Gates:** Full `V01`, `V03` horizon fixtures, `IG-03` (`V04` + `V04-REMOTE`).

### `WP2A` & `WP2B` — Daily Schedule & Causal Continuous Rollover
- **`WP2A`:** `install_scheduler.ps1` (`21:00 Asia/Ho_Chi_Minh`, `StartWhenAvailable = true`, exclusive warehouse lock, `1` writer / `2` `POLARS_MAX_THREADS` / `2 GiB` DuckDB buffer / `4 GiB` monitored RSS stop threshold, separate local-sync vs heal timing receipts). **Gate:** `IG-09 / B04` (`0` added drops/disconnects, `<= 10%` p95 latency increase on Windows laptop).
- **`WP2B`:** `calendar_seed.py` & `rollover.py` (dated `~60d` observation tagging, same-time `close_new(t*) - close_old(t*)` overlap requiring both `bar_close_utc` & `source_available_at_utc <= roll_decision_utc`, invertible raw mapping, genuine-move preservation, raw-reset fallback). **Gate:** `IG-04 / V05`.

### `WP3A` — Causal Feature Store & Frozen Policy Definitions (`R2`, `R5`, `R7`, `F24`)
- **Deliverables:** Migrate `policy_definitions` (storing hashed `R5` JSON specs for `CHAMPION_PURE_135M`, `CHAMPION_ADAPT_TF`, `CHALLENGER_C3_BAR45`, counterfactual grid `{135m, 45m_post135} x {1.0..2.5R}`, marking missing specs `INCOMPLETE_POLICY_SPEC`) and `causal_signal_features`. Enforce **`100%` required expected open-session support buckets** (`INELIGIBLE_SUPPORT_GAP` on gaps, `R2`), `feature_allowlist_v1` isolating `bt7h_dataset_service:963-1007` forward excursions (`F24`), fail-closed `MGC` joins, and nullable `zone.invalidated_at_close_utc` (`bt7h.py:535-540`).
- **Acceptance Gate:** `IG-04 / V07` (`100%` support gap fails closed, future bar/excursion mutation invariance, stale `MGC`, zone bounds).

### `WP3B` — Isolated Tick-Safe Simulator, Scalar Oracle & Campaign-Keyed Journal (`R5`, `R7`, `F10–F15`)
- **Deliverables:** Migrate `account_cost_profiles` (`topstep_50k_combine_dll1000_v1` with `16:08 ET - 180s = 16:05 ET`, zero double-buffering, `account_max_contracts = 50`, `$1.22/$1.92` fees), **`campaign_manifests`** (providing `campaign_id` before journal/shadow logging, `R7`), `action_outcomes`, `portfolio_runs`, and `live_execution_journal`. Implement `research/sim/engine.py`, scalar oracle, exact gap/`bar.open`/limit fill rules (`§6.2`), fit-before-reservation chronological portfolio arbitration (`§6.4`), and unambiguous journal importer.
- **Acceptance Gate:** `IG-05 / V06, V08, S03a` (hand-computed oracle parity, `>= 1m` latency sensitivity, `qty=0` pre-rejection, `16:05 ET` + holiday early-close examples).

### `WP5A-Harness`, `WP5A-Decision`, Parallel `WP3C`, & Optional `WP4` (`R6`, `R7`)
- **`WP5A-Harness` (Immediately After `WP3B`):** Migrate `evaluation_campaigns` (`campaign_eligibility_policy`), `trial_ledger`, `strategy_registry`, `evaluation_runs`. Long Dang freezes exact numeric Option A business thresholds under **`IG-07` (`S02`, `S03b` 8-case truth table + missingness anti-deletion checks)** prior to activating campaigns. **Immediately begins clean unseen deterministic shadow data capture + weekly descriptive alerts (`NULL / NOT_ESTIMABLE` sparse `PBO`/`PSI`).**
- **`WP5A-Decision` (Data-Gated `N_groups >= 30`):** Executes `S01` paired common-universe ablations (`1` predeclared look, `Holm alpha=0.10`).
- **`WP3C` (Parallel Historical Evidence Branch — Never Blocks Fresh Collection):** Executes `V09 / IG-06` dual `legacy_v1_1650` vs `topstep_50k_combine_dll1000_v1` replay against archived scratch bundles (`NEW-02` `25 - 5 + 1 = 21` & `F16` denominators), or records `NOT_REPRODUCED` cleanly without obstructing `WP5A`.
- **`WP4` (Optional Independent Branch):** Separate owner authorization + repo S-L-P + 2-pass Codex Room review.
- **`WP5B/5C` (Conditional ML):** `S04` `1–3` regularized logistic + `S05` calibrated NIST CUSUM ARL (`WP5B` `N_groups >= 60`); conditional trees/quantiles (`WP5C` `N_groups >= 200`).

---

## 3. Consolidated Gate & Benchmark Mapping (`IG-01..IG-09` + `OPTIONAL_LATER`)

| Gate ID | Linked Tests / Experiments | Work Package | What It Blocks Until Passed |
| :--- | :--- | :---: | :--- |
| **`IG-01`** | `V01-WP1A`, `V01`, `V01-RES`, `V02`, `V03` | `WP1A` / `WP1B` | Archive publication acceptance & `POLARS_MAX_THREADS=2` pool enforcement. |
| **`IG-02`** | `V03-HEAL` | `WP1A` / `WP2A` | Concurrent REST healing alongside running chart app (`HEAL_DEFERRED_NO_SHARED_BUDGET` otherwise). |
| **`IG-03`** | `V04`, `V04-REMOTE` | `WP1B` | Off-device Tier-3 hardware-redundancy claims (`LOCAL_EXPORT_READY -> REMOTE_CONFIRMED`). |
| **`IG-04`** | `V05`, `V07` | `WP2B` / `WP3A` | Continuous series & causal feature eligibility (`100%` support, allowlist, same-time roll). |
| **`IG-05`** | `V06`, `V08`, `S03a` | `WP3B` | Executable-performance claims & valid action/portfolio outcome labels. |
| **`IG-06`** | `V09` | `WP3C` (parallel) | Independent historical-profit reproduction claims (zero block on fresh shadow capture). |
| **`IG-07`** | `S02`, `S03b` + Owner thresholds | `WP5A-Harness` | Campaign activation, formal `STATISTICALLY_ELIGIBLE`, & hash-bound promotion. |
| **`IG-08`** | `S04`, `S05` | `WP5B` / `WP5C` | Learned policy (`1–3` logistic+) & calibrated NIST `CUSUM` activation. |
| **`IG-09`** | `B04` | `WP2A` | Unattended daily `21:00 VN` scheduled runs while chart app executes. |
| **`OPTIONAL_LATER`** | `B01`, `B02`, `B03` | Deferred | Optional `W5/W10` scale chunking (`>= 30%`), feature/sweep tuning, server DB, pre-`135m` `15m` entry. |

---

## 4. Regression Suite Truthfulness & Rollback Protocol (`R8`)

### 4.1 Truthful Pre-Existing Focused Baseline & Unbuilt Research Suites
- **Backend Focused Baseline (Unchanged Code at `9671ca6`):** Preserved identically from `110f47f6` (`evidence/focused_tests.log`): **`131 passed, 2 failed, 133 total` (`exit 1`)** (`test_metadata_mismatch_max_bars_pruning_and_worker_pid_death` and `test_fallback_json_sizing_timeout_unblocks_next_job` in `backend/tests/test_backtest_engine_worker.py`). Cold-start process-spawn timing (`2.0166s / 1.6429s` vs `1.5s` deadline) remains a **supported hypothesis**, not a settled root cause or repair.
- **Future Research Tests (`research/tests/`):** All `V01–V09`, `S01–S05`, and `B04` suites are **future acceptance requirements currently `NOT RUN`** (no WP1–WP5 code exists yet).

### 4.2 Non-Destructive Rollback Protocol
- **Archive Pointer Rollback (`R1`):** Repoint `CURRENT.json` to an earlier committed `generations/<prior_gen_id>/manifest.json` and rebuild DuckDB/JSONL projections; commit history ensures later `manifest.json` files remain untouched and `CURRENT.json` rollback selection is never silently overridden.
- **Superseding Revisions:** Historical repairs emit additive `supersedes_generation_id` generations preserving prior hashes and finalizations.
- **Strategy Registry:** Reverting `ACTIVE` back to a prior frozen Champion is an explicit hash-verified owner action; descriptive drift alerts never mutate strategies automatically.
