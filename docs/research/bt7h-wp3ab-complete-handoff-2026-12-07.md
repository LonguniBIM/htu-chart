# BT_7H Handoff: WP3A + WP3B Complete — Autonomous Continuation Plan for Remaining Phases (Candidate-v4)

> **Date:** `2026-12-07` (`Asia/Ho_Chi_Minh`)  
> **Repository:** `d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app` (`LonguniBIM/htu-chart`)  
> **Branch:** `main`  
> **Prior Anchor (`WP2A + WP2B`):** `b0d14e910e00f41e404c2646983ff33186f172a6` ([bt7h-wp2-complete-handoff-2026-12-07.md](./bt7h-wp2-complete-handoff-2026-12-07.md))  
> **Governing Candidate-v4 Authorities (Unchanged):**  
> - SPEC: `docs/research/bt7h-local-archive-ml-spec.candidate-v4.md`  
> - PLAN: `docs/research/bt7h-local-archive-ml-implementation-plan.candidate-v4.md`

---

## 1. Completed Work & Verification Evidence (`WP3A` + `WP3B`)

### 1.1 `WP3A` — Causal Feature Store & Bounded Policy Definitions (`R2`, `R5-B`, `R7`, `F24`, `IG-04 / V07`)
- **DuckDB Schema Migration (`SPEC §8`):** Added `policy_definitions` and `causal_signal_features` in `research/archive/catalog.py` with backward-compatible read-only verification (`ALLOWED_SCHEMA_TABLE_SETS` supporting 9/11/13/19-table warehouses) and full manifest/file-only rebuild support in `research/archive/recover.py` and `research/archive/publisher.py`. Added CLI commands `seed-policies` and `policy-status` in `research/archive/cli.py`.
- **Bounded Policy Definitions (`research/features/policies.py`):**
  - Deterministically serializes JSON specs + `policy_spec_sha256` for the 3 complete/enabled policies (`CHAMPION_PURE_135M`, `CHAMPION_ADAPT_TF`, `CHALLENGER_C3_BAR45_IDX` with `MGC` strictly `DESCRIPTIVE_NON_EXECUTABLE`).
  - Explicitly tags `CHALLENGER_C3_BAR45_4ROOT` as `INCOMPLETE_POLICY_SPEC` (`DISABLED`, `is_executable = False`) due to unspecified `mgc_slot_concurrency`, `mgc_daily_trade_cap`, and `mgc_vs_index_rank_order`, and bars execution via `assert_policy_executable` (`PolicyExecutionBarredError`).
- **Causal Feature Store (`research/features/causal_store.py`):**
  - Enforces `100%` required expected open-session support buckets (`evaluate_support_window`; e.g., `134/135 = 99.26%` or late-arriving `source_available_at_utc > decision_time_utc` fails closed as `INELIGIBLE_SUPPORT_GAP`).
  - Enforces `feature_allowlist_v1` isolating and stripping all `bt7h_dataset_service.py:963-1007` forward-excursion fields and `horizon_*` flags; computes `feature_row_sha256` invariant to future bar/excursion mutations.
  - Enforces fail-closed backward `MGC` joins (`INELIGIBLE_STALE_MGC`) and exact nullable `zone.invalidated_at_close_utc` bounds (`bt7h.py:535-540`).
- **Test Gate (`V07 / IG-04`):** `research/tests/test_v07_causal_features_and_policies.py` — **6/6 PASSED**.

### 1.2 `WP3B` — Determinate `R5` Simulator, Scalar Oracle, Open-Equity Ledger & Journal (`R5-A`, `R5-B`, `R5-C`, `F10–F15`, `IG-05`)
- **DuckDB Schema Migration (`SPEC §8` — 19 tables total, zero `WP5A-Harness+` tables):**
  - Added `account_cost_profiles`, `campaign_manifests`, `action_outcomes`, `portfolio_runs`, `account_equity_ledger`, and `live_execution_journal` in `research/archive/catalog.py`, with full `rebuild_catalog_only` support.
- **Confirmed Profile & Cutoff Algebra (`research/sim/profiles.py`):**
  - `topstep_50k_combine_dll1000_v1` (`$50K`, `$1,000` DLL enabled, `$2,000` MLL, `account_max_contracts = 50`, `16:10 ET` official close, `16:08 ET` liquidation start, `180s` buffer, `$1.22/$1.92` RT fees, `1t/side` slip).
  - Unambiguous single-buffer `effective_flatten_utc`: ordinary day `16:05:00 ET` (`14:15 ET` -> `110m < 150m` -> `1.5R`), Thanksgiving early close `12:57:00 ET`, missing flatten bar -> `DATA_UNRESOLVED`.
- **Determinate `R5` Engine & Independent Scalar Oracle (`research/sim/engine.py`, `research/sim/oracle.py`):**
  - `R5-A` direction-aware `45m` structural stops (`bar45.low - tick` LONG / `bar45.high + tick` SHORT) and `FIXED_OBSERVED_LEVEL` vs `TRANSLATED_ATR_BRACKET` selection.
  - `R5-B` frozen eligibility `qty`, exact gap/overrun deltas (`initial_modeled_risk_dollars`, `actual_entry_to_stop_risk_dollars`, `entry_gap_risk_delta_dollars`, `stop_gap_overrun_dollars`), `CANCELLED_PRE_FILL_GAP_INVALIDATION`, pessimistic `1m` SL-before-TP ambiguity (`ambiguous_1m_bar`), counterfactual `{135m, 45m_post135} x {1.0, 1.25, 1.5, 2.0, 2.5}` grid, and bit-exact parity against independent `Decimal` scalar oracle.
- **Portfolio Arbitration, Open-Equity `DLL`/`MLL` Ledger & Journal (`research/sim/portfolio.py`, `research/sim/journal.py`):**
  - Fit-before-reservation arbitration (`qty == 0` and pre-fill gap invalidation never lock Index slot or consume zone fill count; simultaneous `MES > MYM > MNQ` tie-break).
  - Chronological `1m` open-equity `DLL`/`MLL` ledger (`DLL_BREACH_LIQUIDATION` + session block until `18:00 ET`, EOD `16:10 ET` trailing HWM + intraday `MLL_ACCOUNT_BLOWN`, pessimistic account-limit-before-TP `ambiguous_account_limit_bar`).
  - Unambiguous 5-tuple manual journal matching `(campaign_id, opportunity_id, strategy_id, symbol, entry_bar_utc)` emitting `UNRESOLVED_MATCH` on ambiguity.
- **Test Gate (`IG-05`):** `research/tests/test_v06_v08_s03a_simulator.py` — **6/6 PASSED** (`V06-R5A`, `V06-R5B`, `V06-EQUITY`, `V06`, `V08`, `S03a`).

### 1.3 Full Verification & Isolation Status
- **Full Research Suite (`POLARS_MAX_THREADS=2`, `bt7h-research-venv`):** **`39 passed in 21.86s`**.
- **Architecture Check (`python harness/scripts/arch_check.py`):** **`PASSED`** (`scanned=211 active=0 baselined=0`).
- **Live Warehouse Verify (`D:`):** `ok = true`, `verified_files = 13`, `errors = []`.
- **Zero Contamination:** `backend/`, `frontend/`, `data/`, `backend/.venv/`, and `../lightweight-charts/` remain completely untouched.

---

## 2. Gate Matrix Snapshot

| Gate | Scope | Status | Notes |
| :--- | :--- | :---: | :--- |
| **`IG-01`** | `V01-WP1A`, `V01`, `V01-RES`, `V02`, `V03` | **PASSED** | `18/18` WP1 tests passing |
| **`IG-02`** | `V03-HEAL` (`HEAL_DEFERRED_NO_SHARED_BUDGET`) | **PASSED** | Verified in `daily_sync` and `healer` |
| **`IG-03`** | `V04`, `V04-REMOTE` | **PASSED** | `D: -> E:` + Google Drive `REMOTE_CONFIRMED` |
| **`IG-04`** | `V05` (`WP2B`) + `V07` (`WP3A`) | **PASSED** | `5/5 V05` + `6/6 V07` passing |
| **`IG-09`** | `B04` Windows live coexistence (`21:00 VN`) | **PASSED** | Live probe `0` drops, `-27.65%` p95 delta |
| **`IG-05`** | `V06-R5A/R5B/EQUITY`, `V06`, `V08`, `S03a` | **PASSED** | `6/6` IG-05 tests passing |
| **`IG-06`** | `V09` parallel historical replay | **NEXT** | `WP3C` (parallel, never blocks `WP5A-Harness`) |
| **`IG-07`** | `S02`, `S03b` + 4 explicit selectors & owner margins | **NEXT** | `WP5A-Harness` + `WP5A-Decision` engine |
| **`IG-08`** | `S04`, `S05` conditional ML & calibrated NIST CUSUM | **NEXT** | `WP5B / WP5C` (code & tests ready; activation remains data-gated `N_groups >= 60 / 200`) |

---

## 3. Continuous Execution Roadmap for All Remaining Phases (No-Stop Mode)

The next session may execute all remaining **research-repo (`research/`)** phases back-to-back without stopping between phases, while preserving strict isolation (zero edits to `backend/`, `frontend/`, `data/`, `backend/.venv/`, or `../lightweight-charts/`):

1. **Phase A — `WP5A-Harness` (`SPEC §7.1–§7.5, §8`, `IG-07`):**
   - **DuckDB Schema Migration (`23` tables total):** Add `evaluation_campaigns`, `trial_ledger`, `strategy_registry`, `evaluation_runs` in `research/archive/catalog.py` (preserving 9/11/13/19/23 backward-compatible `ALLOWED_SCHEMA_TABLE_SETS` and `rebuild_catalog_only`).
   - **Operational Option A Policy & `IG-07` Selectors (`research/eval/campaign.py`):**
     - Implement immutable `campaign_eligibility_policy` with the 4 mandatory selectors (`wr_representation`, `retention_denominator_selector`, `paired_block_unit_selector`, `mandatory_completeness_check`), permanent exclusion of `INSPECTED_OCT_DEC_2026` from clean OOS counts, disentangled units (`deployed_wr`, `deployed_net_e_r`, `offered_opp_net_dollars`, `opportunity_budget_return`, `opportunity_retention`), and fail-closed `INSUFFICIENT_EVIDENCE` when any threshold or selector is null/inconsistent.
     - Implement single promotion state machine (`Evaluating -> {INSUFFICIENT_EVIDENCE | REJECTED | STATISTICALLY_ELIGIBLE} -> PROPOSED -> APPROVED (SHA-256 bound) -> ACTIVE`) and common-universe missingness anti-deletion guard (`max_unresolved_pct`).
   - **Grouping, Label-Support Purging & Descriptive Alerts (`research/eval/splits.py`):**
     - Group by `opportunity_id` / `group_id`, report `N_groups`, full label-support grouped purge + fold-local transforms, weekly descriptive rolling `20/25` warnings + nullable `PBO`/`PSI` (`NOT_ESTIMABLE`).
   - **Test Gate (`IG-07`):** `research/tests/test_s02_s03b_campaign_governance.py` (`S02` grouped purge + fold-local invariance, `S03b` 8-case truth table + missingness anti-deletion + missing `IG-07` selector fail-closed).

2. **Phase B — `WP3C` Parallel Historical Replay (`SPEC §7.3`, `IG-06 / V09`):**
   - Implement `research/eval/replay_v09.py` dual replay (`legacy_v1_1650` vs `topstep_50k_combine_dll1000_v1`) over archived scratch provenance bundles (`NEW-02` `25 - 5 + 1 = 21` & `F16` denominators), recording honest `REPRODUCED` or `NOT_REPRODUCED` strictly as `PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION` without ever obstructing fresh shadow capture.
   - **Test Gate (`IG-06 / V09`):** `research/tests/test_v09_historical_replay.py`.

3. **Phase C — `WP5A-Decision` (`SPEC §7.4`, `S01`):**
   - Implement `research/eval/decision_s01.py`: predeclared 1-look paired block ablation (`Holm alpha = 0.10`), Option A primary conjunction + both non-bypassable guardrails, `2.0x` cost-stress survival, `100%` pessimistic ambiguity survival, zero DLL/MLL breaches, and readiness floor guard (`N_groups >= 30`, `>= 8` active weeks, both classes `>= 8`, `>= 10` paired blocks -> fails closed as `INSUFFICIENT_EVIDENCE` below floor).
   - **Test Gate (`S01`):** `research/tests/test_s01_paired_ablations.py`.

4. **Phase D — `WP5B` & `WP5C` Conditional ML & Calibrated NIST CUSUM (`SPEC §7.4, §7.6`, `IG-08 / S04, S05`):**
   - Implement `research/ml/logistic_s04.py`: strictly feasibility-gated `1–3`-feature regularized logistic model (`WP5B` floor `N_groups >= 60` feasibility / `>= 50` eval, `>= 16` weeks, minority `>= 15`; `WP5C` complex model floor `N_groups >= 200`, `>= 45` weeks, `>= 2` rolls), action-conditioned expected net value (replacing `P * RR - (1 - P)`), beating intercept-only and frozen deterministic baseline under grouped purged CV.
   - Implement `research/ml/cusum_s05.py`: calibrated NIST CUSUM ARL monitor emitting descriptive drift alerts without ever auto-mutating active strategies.
   - **Test Gate (`IG-08`):** `research/tests/test_s04_s05_conditional_ml_and_cusum.py`.

5. **Out-of-Scope / Separate Authorization Boundaries (DO NOT AUTO-EXECUTE):**
   - **`WP4` (Optional App Branch):** Touching `backend/` or `frontend/` requires separate Owner authorization + full S-L-P + 2-pass Codex Room review.
   - **Live Campaign Activation:** Numeric business margins + 4 `IG-07` selectors remain frozen by Owner (Long Dang) prior to live `ACTIVE` promotion; code must enforce fail-closed defaults until provided.

### Environment & Verification Commands
- Python venv: `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-venv\Scripts\python.exe`
- Required env: `$env:POLARS_MAX_THREADS="2"` (ensure `>= 2 GiB` free OS RAM for WP1 resource guard tests)
- Full test suite: `pytest research/tests/ -v`
- Architecture check: `python harness/scripts/arch_check.py` (must exit `0`, `active=0`)
- Live warehouse read-only verify: `python -m research.archive.cli --json verify`
