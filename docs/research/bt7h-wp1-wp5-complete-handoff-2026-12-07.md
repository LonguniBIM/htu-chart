# BT_7H Handoff: WP1–WP5 Complete — Consolidated Research Archive, Simulator & ML Evaluation Summary (Candidate-v4)

> **Date:** `2026-12-07` (`Asia/Ho_Chi_Minh`)  
> **Repository:** `d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app` (`LonguniBIM/htu-chart`)  
> **Branch:** `main`  
> **Prior Anchor (`WP3A + WP3B`):** `b624baf92ee2fc8514e9e3e526f1a7a3f40c6ff7` ([bt7h-wp3ab-complete-handoff-2026-12-07.md](./bt7h-wp3ab-complete-handoff-2026-12-07.md))  
> **Governing Candidate-v4 Authorities:**  
> - SPEC: [bt7h-local-archive-ml-spec.candidate-v4.md](./bt7h-local-archive-ml-spec.candidate-v4.md)  
> - PLAN: [bt7h-local-archive-ml-implementation-plan.candidate-v4.md](./bt7h-local-archive-ml-implementation-plan.candidate-v4.md)

---

## 1. Consolidated Scope Completed (`WP1A` through `WP5C` inside `research/`)

All code, versioned DuckDB schema migrations (`23` tables total with `9/11/13/19/23` backward-compatible verification), and automated acceptance test gates inside `research/` are implemented and passing, with **zero modifications** to `backend/`, `frontend/`, `data/`, `backend/.venv/`, or `../lightweight-charts/`.

### 1.1 Previously Completed Core (`WP1A`, `WP1B`, `WP2A`, `WP2B`, `WP3A`, `WP3B`)
- **`WP1A` / `WP1B` (`IG-01`, `IG-02`, `IG-03`):** Atomic `manifest.json` sole commit point, rollback-safe `CURRENT.json`, OS writer lock, WAL-respecting read-only SQLite capture (zero `SqliteStore`), `POLARS_MAX_THREADS=2`, 5-boundary crash recovery, horizon-driven finalization/supersede, `D: -> E:` mirror/restore, and two-state Google Drive export (`LOCAL_EXPORT_READY -> REMOTE_CONFIRMED`).
- **`WP2A` / `WP2B` (`IG-09 / B04`, `IG-04 / V05`):** Daily `21:00 VN` scheduler & live-app coexistence gate (`0` drops, `-27.65%` p95 delta), horizon calendar, and same-time Panama rollover with future-roll invariance.
- **`WP3A` / `WP3B` (`IG-04 / V07`, `IG-05`):** Causal feature store (`100%` support windows, `feature_allowlist_v1`, fail-closed `MGC` joins), bounded policy definitions (`INCOMPLETE_POLICY_SPEC` barring `CHALLENGER_C3_BAR45_4ROOT`), confirmed `topstep_50k_combine_dll1000_v1` profile (`16:05 ET`, `$1,000` DLL, `$2,000` MLL), `R5-A/R5-B/R5-C` simulator + independent `Decimal` scalar oracle, fit-before-reservation portfolio arbitration, and unambiguous manual journal matching.

### 1.2 Newly Completed Evaluation & Conditional ML Phases (`WP5A-Harness`, `WP3C`, `WP5A-Decision`, `WP5B/WP5C`)
- **Phase A — `WP5A-Harness` (`IG-07`, `S02`, `S03b`):**
  - **23-Table DuckDB Migration:** Added `evaluation_campaigns`, `trial_ledger`, `strategy_registry`, and `evaluation_runs` in `research/archive/catalog.py`, preserving `ALLOWED_SCHEMA_TABLE_SETS` for `9/11/13/19/23`-table warehouses and full `rebuild_catalog_only` restore from `warehouse/eval/*.json`.
  - **Operational Option A Policy & State Machine (`research/eval/campaign.py`):** Implemented fail-closed `CampaignEligibilityPolicy` requiring all 4 `IG-07` selectors (`wr_representation`, `retention_denominator_selector`, `paired_block_unit_selector`, `mandatory_completeness_check`) + 7 numeric business margins + WR unit consistency; permanent exclusion of `INSPECTED_OCT_DEC_2026`; common-universe missingness anti-deletion guard (`PolicySpecificDeletionError`, forbidding zeroing of `DATA_UNRESOLVED`); and single promotion state machine (`EVALUATING -> {INSUFFICIENT_EVIDENCE | REJECTED | STATISTICALLY_ELIGIBLE} -> PROPOSED -> APPROVED (SHA-256 bound) -> ACTIVE`).
  - **Grouped Purging & Descriptive Alerts (`research/eval/splits.py`):** Implemented `build_grouped_purged_splits`, `verify_no_label_support_leakage`, `FoldLocalStandardizer`, weekly rolling `20/25` descriptive warnings (`auto_mutate_strategy = False`), and nullable `PBO` / `PSI` (`NOT_ESTIMABLE` when sparse).
  - **Test Gate:** `research/tests/test_s02_s03b_campaign_governance.py` — **5/5 PASSED**.
- **Phase B — `WP3C` Parallel Historical Replay (`IG-06 / V09`):**
  - Implemented `research/eval/replay_v09.py` dual replay (`legacy_v1_1650` `16:50 ET` vs `topstep_50k_combine_dll1000_v1` `16:05 ET`), `NEW-02` denominator audit (`25 - 5 + 1 = 21`), and honest `REPRODUCED` / `NOT_REPRODUCED` reporting tagged `PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION` (`blocks_fresh_shadow_capture = False`).
  - **Test Gate:** `research/tests/test_v09_historical_replay.py` — **2/2 PASSED**.
- **Phase C — `WP5A-Decision` (`S01`):**
  - Implemented `research/eval/decision_s01.py`: 1-look confirmatory enforcement (`ConfirmatoryLookExhaustedError` on look > 1), permanent `INSPECTED_OCT_DEC_2026` exclusion, readiness floor (`N_groups >= 30`, `>= 30` filled, `>= 8` weeks, `>= 8` per class, `>= 10` paired blocks -> fail-closed `INSUFFICIENT_EVIDENCE`), paired block sign-flip permutation + Holm-Bonferroni (`alpha = 0.10`), Option A primary conjunction + both guardrails + `2.0x` cost-stress + `100%` ambiguity + zero DLL/MLL breaches.
  - **Test Gate:** `research/tests/test_s01_paired_ablations.py` — **2/2 PASSED**.
- **Phase D — `WP5B / WP5C` Conditional ML & Calibrated NIST CUSUM (`IG-08 / S04, S05`):**
  - Implemented `research/ml/logistic_s04.py`: pure-Python L2-regularized logistic (`1–3` features) under grouped purged CV + fold-local standardization, action-conditioned expected net value (replacing `P * RR - (1 - P)`), `WP5B` (`N_groups >= 60 / 50 eval / 16w / 15 minority`) and `WP5C` (`N_groups >= 200 / 60 eval / 45w / 2 rolls`) feasibility floors, requiring outperformance over both intercept-only and frozen deterministic baseline.
  - Implemented `research/ml/cusum_s05.py`: calibrated NIST two-sided tabular CUSUM (`ARL_0 >= target_arl0`) emitting descriptive drift alerts with hard invariant `auto_mutate_strategy = False` and `requires_owner_review = True`.
  - **Test Gate:** `research/tests/test_s04_s05_conditional_ml_and_cusum.py` — **3/3 PASSED**.

---

## 2. Complete Gate Matrix (`IG-01..IG-09`)

| Gate | Scope | Code & Automated Tests | Live Operational / Owner Status |
| :--- | :--- | :---: | :--- |
| **`IG-01`** | `V01-WP1A`, `V01`, `V01-RES`, `V02`, `V03` | **PASSED** | Live `D:` warehouse verified (`13` files, `ok = true`) |
| **`IG-02`** | `V03-HEAL` (`HEAL_DEFERRED_NO_SHARED_BUDGET`) | **PASSED** | Verified in `daily_sync` & `healer` |
| **`IG-03`** | `V04`, `V04-REMOTE` | **PASSED** | Confirm live Google Drive remote ID & clean download-restore when syncing `Z26` |
| **`IG-04`** | `V05` (`WP2B`), `V07` (`WP3A`) | **PASSED** | Ready for continuous series & causal feature materialization |
| **`IG-05`** | `V06-R5A/R5B/EQUITY`, `V06`, `V08`, `S03a` | **PASSED** | Determinate `R5` simulator & `Decimal` scalar oracle verified |
| **`IG-06`** | `V09` (`WP3C` parallel historical replay) | **PASSED** | Run against archived scratch bundle if desired (off critical path) |
| **`IG-07`** | `S02`, `S03b` + 4 selectors & owner margins | **PASSED (Code/Tests)** | **Owner Action Required:** Freeze 4 `IG-07` selectors + 7 Option A numeric margins before activating live shadow campaign |
| **`IG-08`** | `S04`, `S05` (`WP5B / WP5C`) | **PASSED (Code/Tests)** | **Data-Gated:** Remains inactive until clean unseen `N_groups >= 60` (`WP5B`) / `>= 200` (`WP5C`) |
| **`IG-09`** | `B04` Windows live coexistence (`21:00 VN`) | **PASSED** | Install/confirm Windows Task Scheduler job (`install_scheduler.ps1`) |

---

## 3. Verification Evidence Snapshot

- **Full Research Suite (`POLARS_MAX_THREADS=2`, `bt7h-research-venv`):** **`51 passed in 22.12s`**.
- **Architecture & Invariant Check (`python harness/scripts/arch_check.py`):** **`PASSED`** (`scanned=223 active=0 baselined=0`).
- **Live Warehouse Verify (`python -m research.archive.cli --json verify`):** `ok = true`, `verified_files = 13`, `errors = []`, `active_generation_id = gen_20261204T191514Z_0001`.
- **Isolation Verified:** Zero changes outside `research/` and `docs/research/`.

---

## 4. Next Steps (Owner Operations & Optional Branches)

1. **Pre-`2026-12-10` Preservation & Daily Automation (`WP1A/WP2A`):** Ensure `install_scheduler.ps1` (`21:00 Asia/Ho_Chi_Minh`) is active on the Windows host so `MES.Z26`, `MNQ.Z26`, `MYM.Z26`, and `MGC.G27` snapshots + `D: -> E:` mirror + Google Drive export run daily ahead of the `2026-12-14` roll and `2026-12-18` expiry. Confirm one live `REMOTE_CONFIRMED` download-and-restore on Google Drive (`IG-03`).
2. **Freeze `IG-07` Campaign Policy & Launch Clean Shadow Collection (`WP5A-Harness`):** Owner (Long Dang) sets the 4 `IG-07` selectors (`wr_representation`, `retention_denominator_selector`, `paired_block_unit_selector`, `mandatory_completeness_check = True`) and the 7 Option A numeric margins (`min_wr_delta`, `min_e_margin`, `min_direct_e_delta`, `max_wr_giveback`, `max_opp_val_drop_usd`, `min_retention_pct`, `max_unresolved_pct`), freezes the first post-`2026` clean OOS campaign, and begins collecting unseen shadow trades (`INSPECTED_OCT_DEC_2026` remains permanently excluded).
3. **Accumulate Unseen Clean OOS Evidence (`WP5A-Decision` -> `WP5B` -> `WP5C`):**
   - At `N_groups >= 30` (`>= 8` active weeks, `>= 10` paired blocks, `>= 8` wins & losses): execute the single predeclared confirmatory `S01` look (`Holm alpha = 0.10`).
   - At `N_groups >= 60` (`>= 16` weeks, minority `>= 15`): run `S04` feasibility review (`1–3` feature logistic) and `S05` calibrated NIST CUSUM monitoring.
   - At `N_groups >= 200` (`>= 45` weeks, `>= 2` rolls, after `WP5B` PASS): evaluate `WP5C` complex models.
4. **Optional `WP4` App Integration (Separate Authorization Required):** Any integration into `backend/` or `frontend/` remains strictly out of scope of `research/` and requires separate Owner authorization plus full S-L-P + 2-pass Codex Room review.
