# Implementation Plan (Candidate v4): Staged Local Archive (`WP1A/1B`), Determinate Execution & Non-Circular Evaluation

> **Document Role:** Deliverable **F — Proposed Implementation PLAN Revision (`Candidate v4`)**  
> **Plan Status:** **`CANDIDATE_V4 — READY FOR FINAL DESIGN REVIEW ROUND 3 OF 3`**  
> **Repository Submission Anchor:** Prepared on `ba52997fe1a70568d9cd24055110cbce525922e2` (`main`)  
> **Governing Candidate SPEC:** [bt7h-local-archive-ml-spec.candidate-v4.md](./bt7h-local-archive-ml-spec.candidate-v4.md)  
> **Round 2 Counter-Review Authority:** [bt7h-counter-review-r2-2026-12-05.md](./bt7h-counter-review-r2-2026-12-05.md) (`R5-A`, `R5-B`, `R5-C`, `IG-07`, `IG-01..IG-09`)  
> **Authority Notice:** Zero `WP1` implementation, live archive writes, scheduler installs, or `backend/` changes have been performed.

---

## 1. Repaired Execution Graph & Non-Circular Architecture (`R7`, `DR-NEW-02`)

Because TopstepX's rolling `~60-day` retrieval horizon and search retirement (observed as dated account evidence on `2026-12-04`) expose `MES.Z26`, `MNQ.Z26`, `MYM.Z26`, and `MGC.G27` (`3.82 MiB` reported raw `1m/5m/15m` footprint) ahead of the conservative `2026-12-10` target (`2026-12-14` CME customary roll; `2026-12-18` expiry), **`WP1A` immediate immutable capture** remains Priority 1.

Candidate v4 preserves all non-circular dependency repairs (`R7` / `DR-NEW-02`): minimal publication crash & `POLARS_MAX_THREADS` tests sit inside **`WP1A`**, `policy_definitions` sits in **`WP3A`**, `campaign_manifests` & `account_equity_ledger` sit in **`WP3B`**, and **`WP5A-Harness`** collects deterministic shadow data immediately after `WP3B` without waiting on **`WP5A-Decision`** (`S01`) or parallel **`WP3C`** (`V09`).

```text
[Gate 0: Final Design Review Round 3 PASS + Separate Owner WP1A Authorization]
       │
       ▼
[WP1A: Urgent Pre-Dec-10 Core]  Atomic manifest.json Commit + Separate CURRENT.json + RO Adapter (0 SqliteStore)
       │                        + POLARS_MAX_THREADS=2 (V01-RES) + Minimal Commit Crashes (V01-WP1A)
       │                        + Fixed Coverage & Shared-Budget Guard (V02, V03, IG-01/IG-02)
       ▼
[WP1B: Recoverability]          Full 5-Boundary Crash Recovery + Horizon-Driven finalize/supersede (V01 tails)
       │                        + Pinned E: Restore (V04) + Google Drive LOCAL_EXPORT_READY -> REMOTE_CONFIRMED (IG-03)
       ├───────────────────────────────────────────────────┐
       ▼                                                   ▼
[WP2A: Daily Automation]                             [WP2B: Lifecycle & Rollover]
21:00 VN Scheduler + Exclusive Lock                  Horizon Calendar + Same-Time Panama Overlap
+ B04 Live-App Contention Gate (IG-09)               + Available-At Causal Check + Future-Roll Invariance (V05)
       │                                                   │
       └───────────────────────┬───────────────────────────┘
                               ▼
                        [WP3A: Causal Features & Policy Specs]
                        100% Required Support Windows (R2) + policy_definitions (Enabled vs INCOMPLETE_POLICY_SPEC)
                        + feature_allowlist_v1 (F24) + V07 (IG-04)
                               │
                               ▼
                        [WP3B: Determinate Simulator & Open-Equity Ledger]
                        topstep_50k_combine_dll1000_v1 (16:05 ET) + R5-A/R5-B/R5-C Engine & Scalar Oracle
                        + campaign_manifests + account_equity_ledger + Fit-Before-Reservation + V06-R5A/R5B/EQUITY, V08 (IG-05)
                               │
         ┌─────────────────────┼───────────────────────────────┐
         ▼                     ▼                               ▼
[WP5A-Harness]          [WP3C: Historical Evidence]     [WP4: Optional App Branch]
IG-07 Selectors/Freeze  (Off Critical Path!)            Separate Owner Auth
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
- Candidate v4 preserves Long Dang's recorded `2026-12-05 00:51` choices (`REOPEN-1..3` Option A, `OWNER-4` Google Drive Sync Folder) cleanly separated from Round 3 design approval and explicit `WP1A` implementation authorization.
- Pre-coding lock: verify `git_sha`, isolated `BT7H_RESEARCH_VENV`, `POLARS_MAX_THREADS=2`, and non-overlapping `BT7H_WAREHOUSE_DIR` (`D:`), `BT7H_MIRROR_DIR` (`E:`), and `BT7H_GDRIVE_BACKUP_DIR`.

### `WP1A` — Urgent Immutable Preservation Core (**Priority 1 — Before `2026-12-10` Target**)
- **Deliverables (`research/archive/`):**
  - `config.py`: Canonical path validation, `POLARS_MAX_THREADS` enforcement prior to any Polars import (`R9`), reject alias drift (`RESEARCH_WAREHOUSE_DIR`), ban SMB/sync-folder DuckDB paths.
  - `lock.py`: OS-enforced single-writer warehouse lock (`locks/warehouse.lock`, bounded wait / `BUSY`).
  - `source_adapter.py`: Read-only Parquet + WAL-respecting SQLite URI / bounded `backup()` snapshot (**zero `SqliteStore` instantiation**, `F02`), closed-horizon capture + drift detection.
  - `catalog.py`: Minimal archive-only DuckDB schema (`archive_*`, `coverage_*`, `bar_integrity_failures`, `contract_lifecycle`, `contract_finalizations` — **zero strategy/ML tables**, `F25`) with composite dataset identity `(provider, live_mode, contract_id, timeframe, source_kind)`.
  - `coverage.py`: Fixed requested-interval Globex denominator, `NOT_APPLICABLE`, hole taxonomy, native `1m/5m/15m` parity checks (`F05`).
  - `healer.py`: Opt-in `429`-aware healing (`Retry-After`, jitter backoff, explicit max-request/wall-time bounds) checking cross-process headroom; emits **`HEAL_DEFERRED_NO_SHARED_BUDGET`** when concurrent live app budget cannot be coordinated against ProjectX `50 req/30s` (`R2`), while verified non-concurrent windows and validated staging imports (`MNQ.Z26` `53,739` bars) proceed cleanly.
  - `publisher.py` & `cli.py` (`init`, `sync`, `verify`, `status`): Sole atomic commit at `generations/<gen_id>/manifest.json` `.tmp -> fsync -> os.replace` (`R1`); separate rollback-safe `CURRENT.json` pointer; post-commit DuckDB & JSONL projections; zero `--force-reverify` overwrites. `.gitignore` updated (`*.duckdb*`, `*.pkl`, `*.joblib`, `research/.venv/`).
- **Mandatory Acceptance Gates (`IG-01`, `IG-02` — All `NOT RUN` Today):**
  - `V01-WP1A` (minimal crash boundaries: pre-manifest, post-manifest/pre-CURRENT, post-CURRENT/pre-catalog; composite `sim/live` identity; rollback pointer preserved), `V01-RES` (`POLARS_MAX_THREADS=2` verified in fresh subprocess), `V02` (`0` live DB writes), `V03` (fixed coverage, bounded request/time healing caps, `HEAL_DEFERRED_NO_SHARED_BUDGET`), `arch_check.py` exit `0`, and immediate `Z26`/`G27` + scratch provenance capture.

### `WP1B` — Full Recovery, Horizon Finalization & Verified Two-State Backups
- **Deliverables:** `recover.py` (5-boundary crash replay, orphan cleanup, manifest-only catalog rebuild), `finalize` & `supersede` commands driven by sourced **`terminal_target_utc` + `terminal_policy`** (`POST_EXPIRY_COMPLETE` vs `FND_LIMITED_RESEARCH_HORIZON`; unavailable terminal tail fixtures preserving prior valid snapshots without forcing expiry failure; `R3`), pinned `E:` logical mirror & clean-dir `restore` (`V04`), and two-state Google Drive export CLI/runbook tracking `LOCAL_EXPORT_READY` -> `REMOTE_CONFIRMED` with independent download-and-hash restore (`IG-03 / V04-REMOTE`, `R4`).
- **Acceptance Gates:** Full `V01` (including unavailable terminal tails), `V03` horizon fixtures, `IG-03` (`V04` + `V04-REMOTE`).

### `WP2A` & `WP2B` — Daily Schedule & Causal Continuous Rollover
- **`WP2A`:** `install_scheduler.ps1` (`21:00 Asia/Ho_Chi_Minh`, `StartWhenAvailable = true`, exclusive warehouse lock, `1` writer / `2` `POLARS_MAX_THREADS` / `2 GiB` DuckDB buffer / `4 GiB` monitored RSS stop threshold, separate local-sync vs heal timing receipts). **Gate:** `IG-09 / B04` (`0` added drops/disconnects, `<= 10%` p95 latency increase on Windows laptop).
- **`WP2B`:** `calendar_seed.py` & `rollover.py` (dated `~60d` observation tagging, same-time `close_new(t*) - close_old(t*)` overlap requiring both `bar_close_utc` & `source_available_at_utc <= roll_decision_utc`, invertible raw mapping, genuine-move preservation, raw-reset fallback, and invariance of prior frozen decisions under future roll edits). **Gate:** `IG-04 / V05`.

### `WP3A` — Causal Feature Store & Bounded Policy Definitions (`R2`, `R5`, `R7`, `F24`)
- **Deliverables:** Migrate `policy_definitions` storing serialized JSON specs + `policy_spec_sha256` explicitly marking **`CHAMPION_PURE_135M`**, **`CHAMPION_ADAPT_TF`**, and **`CHALLENGER_C3_BAR45_IDX`** (`MGC` `DESCRIPTIVE_NON_EXECUTABLE`) complete/enabled while marking **`CHALLENGER_C3_BAR45_4ROOT`** **`INCOMPLETE_POLICY_SPEC`** and barred from execution (`R5-B`). Migrate `causal_signal_features` enforcing **`100%` required expected open-session support buckets** (`INELIGIBLE_SUPPORT_GAP`), `feature_allowlist_v1` isolating `bt7h_dataset_service:963-1007` forward excursions (`F24`), fail-closed `MGC` joins, and nullable `zone.invalidated_at_close_utc` (`bt7h.py:535-540`).
- **Acceptance Gate:** `IG-04 / V07` (`100%` support gap fails closed, future bar/excursion mutation invariance, stale `MGC`, zone bounds).

### `WP3B` — Determinate `R5` Simulator, Open-Equity Ledger & Journal (`R5-A`, `R5-B`, `R5-C`, `F10–F15`)
- **Deliverables:** Migrate `account_cost_profiles` (`topstep_50k_combine_dll1000_v1`: `16:08 ET - 180s = 16:05 ET`, zero double-buffering, `account_max_contracts = 50`, `$1.22/$1.92` fees), **`campaign_manifests`**, `action_outcomes`, `portfolio_runs`, **`account_equity_ledger`**, and `live_execution_journal`. Implement `research/sim/engine.py` + scalar oracle with:
  - **`R5-A`:** Direction-aware tick distances for LONG/SHORT `45m` structural stops (`bar45_low - tick` / `bar45_high + tick`).
  - **`R5-B`:** Causal `sizing_ref_price` (`trigger_bar.close`), frozen eligibility `qty`, explicit `FIXED_OBSERVED_LEVEL` vs `TRANSLATED_ATR_BRACKET` anchor behavior, `CANCELLED_PRE_FILL_GAP_INVALIDATION`, and gap/overrun deltas.
  - **`R5-C`:** Chronological `1m` intraday open-equity checking for `$1,000` `DLL_BREACH_LIQUIDATION` (+ session block until `18:00 ET`), EOD-updated/intraday-enforced `$2,000` `MLL_ACCOUNT_BLOWN`, and pessimistic limit-before-TP intrabar resolution (`ambiguous_account_limit_bar`).
  - Fit-before-reservation portfolio arbitration and unambiguous manual journal matching.
- **Acceptance Gate (`IG-05`):** Exact parity on **`V06-R5A`** (LONG/SHORT `MES`), **`V06-R5B`** (`MYM` structural gap + `MES` ATR gap + pre-fill invalidation), **`V06-EQUITY`** (`-$800 - $210 = -$1,010` DLL recovery-after-crossing + MLL floor touch + ambiguous dual-hit `1m` bar), `V08`, and `S03a` (`>= 1m` delay sensitivity).

### `WP5A-Harness`, `WP5A-Decision`, Parallel `WP3C`, & Optional `WP4` (`R6`, `R7`, `IG-07`)
- **`WP5A-Harness` (Immediately After `WP3B`):** Migrate `evaluation_campaigns`, `trial_ledger`, `strategy_registry`, `evaluation_runs`. Long Dang freezes Option A numeric business margins AND the four explicit **`IG-07` configuration selectors (`wr_representation`, `retention_denominator_selector`, `paired_block_unit_selector`, `mandatory_completeness_check`)** prior to formal campaign activation, verified via `S02` + `S03b` (8-case truth table + missingness anti-deletion rules). **Immediately begins clean unseen deterministic shadow capture + weekly descriptive alerts (`NULL / NOT_ESTIMABLE` sparse `PBO`/`PSI`).**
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
| **`IG-04`** | `V05`, `V07` | `WP2B` / `WP3A` | Continuous series & causal feature eligibility (`100%` support, allowlist, future-roll stability). |
| **`IG-05`** | `V06-R5A`, `V06-R5B`, `V06-EQUITY`, `V06`, `V08`, `S03a` | `WP3B` | Executable-performance claims, DLL/MLL compliance, & valid action/portfolio outcome labels. |
| **`IG-06`** | `V09` | `WP3C` (parallel) | Independent historical-profit reproduction claims (zero block on fresh shadow capture). |
| **`IG-07`** | `S02`, `S03b` + 4 explicit selectors & owner thresholds | `WP5A-Harness` | Campaign activation, formal `STATISTICALLY_ELIGIBLE`, & hash-bound promotion. |
| **`IG-08`** | `S04`, `S05` | `WP5B` / `WP5C` | Learned policy (`1–3` logistic+) & calibrated NIST `CUSUM` activation. |
| **`IG-09`** | `B04` | `WP2A` | Unattended daily `21:00 VN` scheduled runs while chart app executes. |
| **`OPTIONAL_LATER`** | `B01`, `B02`, `B03` | Deferred | Optional `W5/W10` scale chunking (`>= 30%`), feature/sweep tuning, server DB, pre-`135m` `15m` entry. |

---

## 4. Regression Suite Truthfulness & Rollback Protocol (`R8`)

### 4.1 Truthful Pre-Existing Focused Baseline & Unbuilt Research Suites
- **Backend Focused Baseline (Unchanged Code at `ba52997`):** Preserved identically from `110f47f6` (`evidence/focused_tests.log`): **`131 passed, 2 failed, 133 total` (`exit 1`)** (`test_metadata_mismatch_max_bars_pruning_and_worker_pid_death` and `test_fallback_json_sizing_timeout_unblocks_next_job` in `backend/tests/test_backtest_engine_worker.py`). Cold-start spawn delay (`2.0166s / 1.6429s` vs `1.5s` deadline) remains a **supported hypothesis**, not a settled root cause or repair.
- **Future Research Tests (`research/tests/`):** All `V01–V09`, `V06-R5A/R5B/EQUITY`, `S01–S05`, and `B04` suites are **future acceptance requirements currently `NOT RUN`** (no WP1–WP5 code exists yet).

### 4.2 Non-Destructive Rollback Protocol
- **Archive Pointer Rollback (`R1`):** Repoint `CURRENT.json` to an earlier committed `generations/<prior_gen_id>/manifest.json` and rebuild DuckDB/JSONL projections; later `manifest.json` files stay untouched and `CURRENT.json` rollback selection is never silently overridden.
- **Superseding Revisions:** Historical repairs emit additive `supersedes_generation_id` generations preserving prior hashes and finalizations.
- **Strategy Registry:** Reverting `ACTIVE` back to a prior frozen Champion is an explicit hash-verified owner action; descriptive drift alerts never mutate strategies automatically.
