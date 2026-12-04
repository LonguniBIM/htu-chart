# Final Design Review Round 2 Counter-Review & Adaptive Revision — BT_7H

> **Document Role:** Deliverables **A, B, C, D, G, H** (Design-Owner Counter-Review to Final Design Review Round 2)  
> **Author Role:** Original Planning Agent & Design Owner  
> **Date:** `2026-12-05` (`Asia/Ho_Chi_Minh`)  
> **Pinned Candidate v3 Baseline SHA:** `ba52997fe1a70568d9cd24055110cbce525922e2` (`main`, clean tree)  
> **Prior Baselines:** v1 `110f47f64c0508034eb4ef53c675112daf69e146` · v2 `9671ca61e4b6efb1f95ac66b8b28622ff24d408b`  
> **Final Design Review Package Evaluated:** `E:\Download\Data Analysis\BT7H_Final_Design_Review_R2_2026-12-05\BT7H_Final_Review_R2_2026-12-05` (`BT7H_REVIEW_STATE_R2_2026-12-05.json`: Round 2 of 3, `1` round remaining, `REVISION_REQUIRED`)  
> **Companion Candidate v4 Revisions (Non-Destructive):**  
> - Proposed SPEC Revision (Deliverable E): [bt7h-local-archive-ml-spec.candidate-v4.md](./bt7h-local-archive-ml-spec.candidate-v4.md)  
> - Proposed PLAN Revision (Deliverable F): [bt7h-local-archive-ml-implementation-plan.candidate-v4.md](./bt7h-local-archive-ml-implementation-plan.candidate-v4.md)  
> **Preserved Prior Committed Documents (Unchanged):** v1 (`110f47f`), v2 (`9671ca6`), and v3 (`ba52997`) files remain completely untouched on disk.  
> **Final Readiness Status:** **`READY_FOR_FINAL_REVIEW`** (Eligible for **Final Design Review Round 3 of 3**; zero `WP1` or production code started; not a `VERIFIED` release receipt)

---

## Section A — Executive Assessment

### A.1 Overall Quality and Validity of Final Design Review Round 2
Round 2 (`BT7H_Final_Design_Review_R2_2026-12-05.md`) confirms major convergence and narrows the entire pre-approval gap to three concrete execution clauses inside `R5`:

1. **Confirmed Round 2 Closures:**
   - **23 of 25** original findings are now **`RESOLVED_AT_DESIGN_STAGE`** (`F01–F09`, `F12–F25`).
   - **8 of 9** Round-1 correction groups are **`RESOLVED_AT_DESIGN_STAGE`** (`R1, R2, R3, R4, R6 [with IG-07 configuration conditions], R7, R8, R9`).
   - **`DR-NEW-02` is `RESOLVED_AT_DESIGN_STAGE`**, and **zero new finding IDs** were introduced (`new_ids = []`).
   - **Archive `WP1` Design Status:** Round 2 explicitly identifies **zero remaining `PRE_APPROVAL` blockers** for the `WP1` preservation slice (bounded by unexecuted implementation gates `IG-01..IG-03`, `IG-09`).
2. **Remaining Technical Gaps Confirmed Valid (`R5-A`, `R5-B`, `R5-C` -> `F10`, `F11`, residual `DR-NEW-01`):**
   - **`R5-A` (Adaptive Stop Units & Direction Symmetry):** Candidate v3 `§6.0` wrote `SL = max(bar45_extreme+1t, 1.0*ATR(5)_45m, 4t)`, mixing an absolute price level (`bar45_extreme`) with positive price distances (`ATR`, `4t`) without reversing polarity for LONG vs SHORT. Fixed cleanly in `v4` using **direction-aware positive integer tick distances**.
   - **`R5-B` (Causal Sizing Reference, Fill/Bracket Anchoring & `MGC` Challenger Boundary):** Candidate v3 needed explicit distinction between `sizing_ref_price` (observed at `order_eligible_utc`), immutable `qty`, stop anchoring (`FIXED_OBSERVED_LEVEL` vs `TRANSLATED_ATR_BRACKET`), gap-risk deltas (`initial_modeled_risk_dollars` vs `actual_entry_to_stop_risk_dollars`), and `CHALLENGER_C3_BAR45` executable scope. Fixed cleanly in `v4` by separating **`CHALLENGER_C3_BAR45_IDX`** (complete & enabled on Equity Index Micros, `MGC` `DESCRIPTIVE_NON_EXECUTABLE`) from **`CHALLENGER_C3_BAR45_4ROOT`** (explicitly **`INCOMPLETE_POLICY_SPEC`** and barred from execution).
   - **`R5-C` (Chronological Open-Equity `DLL` & `MLL` Ledger):** Candidate v3 dropped Candidate v2's explicit chronological intraday open-equity path simulation, which misses intraday limit crossings when price later recovers before exit/EOD (`-$800 - $210 = -$1,010 <= -$1,000` DLL fixture). Restored normatively in `v4` (`DLL_BREACH_LIQUIDATION`, EOD-updated/intraday-enforced `MLL_ACCOUNT_BLOWN`, conservative intrabar ordering).
   - **`IG-07` Carry-Forward:** Candidate v4 `§7.4` explicitly adds the four named `campaign_eligibility_policy` selectors (`wr_representation`, `retention_denominator_selector`, `paired_block_unit_selector`, `mandatory_completeness_check`) without forcing business numbers prematurely.

### A.2 Provenance & Evidence Boundaries Preserved
- **Platform, Paths & Option A:** Retained verbatim (Windows 11, DuckDB/Parquet/narrow PyArrow/Polars, `D:/E:`, `21:00 VN`, Google Drive Sync Folder, Option A primary Win Rate + Net Expectancy per deployed trade with opportunity-value & retention guardrails).
- **Polars Probe Attribution:** Reviewer's Linux 9-CPU check (`9 -> 2` threads) and planner's Windows 24-CPU check (`24 -> 2` threads) stay distinct (`windows_probe = PLANNER_REPORTED`), while `POLARS_MAX_THREADS=2` is enforced in `SPEC`/`PLAN v4` and gated by `V01-RES`.
- **Historical `NEW-02` / `F16` Bounds:** Maintained strictly as **`PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION`** (`IG-06 / V09`); zero claim of independent reproduction.
- **Owner Decisions (`2026-12-05 00:51 Asia/Ho_Chi_Minh`, conversation `1476ef62-d38a-422d-b8f5-18d0118150c9`):** Carried forward without re-interviewing the owner; still distinct from Round 3 design PASS and separate `WP1A` coding authorization.

### A.3 Readiness & Disposition Summary
- **Disposition Counts Across Round 2 Items (`R5-A`, `R5-B`, `R5-C`, `IG-07 Carry-Forward`):** **`4/4 ACCEPT`**, closing **100% (`25/25`)** of original findings and **`2/2`** whole-candidate findings (`DR-NEW-01`, `DR-NEW-02`) at the design stage.
- **Overall Design Status:** **`READY_FOR_FINAL_REVIEW`** (for **Final Design Review Round 3 of 3**).

---

## Section B — Recommendation Disposition Matrix

### B.1 Round 2 Targeted Corrections (`R5-A`, `R5-B`, `R5-C`, `IG-07 Carry-Forward`)

| Finding ID | Original Decision (Candidate v3) | Reviewer Recommendation (Round 2) | Disposition | Technical Rationale | Evidence | Expected Benefit | Risk / Cost | Next Action |
| :--- | :--- | :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **`R5-A`** (`F11`, `DR-NEW-01`) | `S3 108`: `SL = max(bar45_extreme+1t, 1.0*ATR(5)_45m, 4t)`. | Replace max of price-level + distance with consistent direction-aware distances & stop anchor, or disable dependent adaptive policies. | **`ACCEPT`** | `bar45_extreme + 1t` mixes an absolute price (`5996.25`) with a positive point distance (`2.0`) and fails SHORT polarity. Defining tick distances from `sizing_ref_price` (`bar45_low - tick` for LONG; `bar45_high + tick` for SHORT) makes every fixture determinate. | Round 2 `round2_checks.json` (`100/99` synthetic counterexample) + `Fixtures A1/A2`. | Unambiguous oracle calculation for LONG & SHORT `CHAMPION_ADAPT_TF` and `CHALLENGER_C3_BAR45_IDX`. | Negligible (`S`); requires 2 hand-computed unit tests (`V06-R5A`). | `SPEC v4 §6.0, §6.2`; `PLAN v4 WP3B` (`IG-05 / V06-R5A`). |
| **`R5-B`** (`F11`, `DR-NEW-01`) | `S3 107-109, 125-132`: `ref_entry`, fill-anchored ticks, and 4-root `C3_BAR45` under Index rank left anchor & `MGC` scope ambiguous. | Bind causal sizing reference, freeze `qty` at eligibility, distinguish fixed structural vs translated ATR anchors, separate modeled vs actual/gap risk, and bound `MGC` scope. | **`ACCEPT`** | Prevents future `actual_open` gaps from retroactively flipping `qty` (`MYM $249.72 -> $250.72` preserves `qty=1`) and stops invalid comparisons on undefined `4`-root `MGC` slots (`INCOMPLETE_POLICY_SPEC`). | Round 2 synthetic `MYM` (`49,506/50,000->50,002`) & `MES` (`6000->6001`) diagnostics (`Fixtures B1/B2`). | Removes anchor & gap-overrun ambiguity while preserving non-retroactive `qty`. | Low (`S/M`); requires `V06-R5B` fixtures & updated `policy_definitions`. | `SPEC v4 §6.0, §6.2`; `PLAN v4 WP3A/B` (`IG-05 / V06-R5B`). |
| **`R5-C`** (`F10`) | `S3 115-119, 163`: Kept `$1,000` DLL / `$2,000` MLL amounts and zero-breach check, dropping v2 chronological open-equity wording. | Restore chronological realized-plus-unrealized open-equity checking, EOD-trailing update / intraday enforcement for MLL, DLL flatten/cancel/session-block, and conservative `1m` intrabar ordering. | **`ACCEPT`** | Final closed-trade checks miss intraday crossings (`-$800 - $210 = -$1,010 <= -$1,000` DLL before recovery to `$0`). Topstep docs specify EOD MLL update with intraday open-equity enforcement (`EXT-01..03`). | Topstep primary articles `EXT-01..03` + `Fixture C1` (`-$1,010` recovery) + `Fixture C2`. | Accurate Topstep `$50K` Combine DLL/MLL compliance modeling. | Low (`M`); adds open-equity loop to `WP3B` simulator (`V06-EQUITY`). | `SPEC v4 §6.1`; `PLAN v4 WP3B` (`IG-05 / V06-EQUITY`). |
| **`IG-07 Carry-Forward`** (`R6`, `F20`, `F21`) | `S3 153-175`: Stated Option A conjunction & missingness rules; left WR unit, retention denominator & block selector naming implicit. | Make `wr_representation`, `retention_denominator_selector`, `paired_block_unit_selector`, and `mandatory_completeness_check` explicit in schema/config wording. | **`ACCEPT`** | Eliminates `60/100 = 60%` vs `60/1,000 = 6%` retention denominator ambiguity before campaign freeze while keeping business margins as pre-campaign owner inputs. | `round2_checks.json` (`campaign_configuration`) + Round 2 `§4B`. | Clean, fail-closed `IG-07` campaign configuration without premature tuning. | Zero cost (`S`). | `SPEC v4 §7.4`; `PLAN v4 WP5A-Harness` (`IG-07`). |

### B.2 Consolidated Design Closure Status Across All `25` Original Findings + `DR-NEW-01/02`
- **Original Findings (`25/25` Addressed at Design Stage):**
  - Already `RESOLVED_AT_DESIGN_STAGE` in Round 2 (`23`): `F01, F02, F03, F04, F05, F06, F07, F08, F09, F12, F13, F14, F15, F16, F17, F18, F19, F20, F21, F22, F23, F24, F25` — **100% preserved untouched in Candidate v4**.
  - Closed in Candidate v4 via `R5-A/B/C` (`2`): **`F10`** (`R5-C` open-equity DLL/MLL ledger) and **`F11`** (`R5-A` directional tick distances + `R5-B` sizing-reference/bracket-anchor/gap-overrun ledger).
- **Whole-Candidate Findings (`2/2` Addressed):** **`DR-NEW-02`** already closed in Round 2; **`DR-NEW-01`** closed in Candidate v4 by `R5-A/B` (`CHAMPION_PURE_135M`, `CHAMPION_ADAPT_TF`, `CHALLENGER_C3_BAR45_IDX` complete & determinate; `CHALLENGER_C3_BAR45_4ROOT` explicitly `INCOMPLETE_POLICY_SPEC` and disabled).

---

## Section C — Alternative Solution Comparison

| Contested Design Point | Candidate v3 Approach | Round 2 Recommendation | Adopted Candidate v4 Solution & Rationale |
| :--- | :--- | :--- | :--- |
| **1. Adaptive `45m` Stop Distance (`R5-A`)** | `max(bar45_extreme+1t, 1.0*ATR45, 4t)` mixed price levels & distances without direction polarity. | Express positive distance in consistent units from sizing reference for LONG and SHORT, or disable dependent adaptive policies. | **Adopted Directional Tick Distance (`R5-A`):** Keep `CHAMPION_ADAPT_TF` & `CHALLENGER_C3_BAR45_IDX` enabled with explicit LONG (`bar45_low - tick`) and SHORT (`bar45_high + tick`) tick distances from `sizing_ref_price` (`V06-R5A`). Enables clean research comparison without discarding the post-`135m` `45m` variant. |
| **2. Sizing Anchor & Challenger Boundary (`R5-B`)** | Single `ref_entry` + fill-anchored TP; `CHALLENGER_C3_BAR45` named 4 roots under 1-Index rank. | Freeze causal sizing reference + `qty` at eligibility; explicitly separate `FIXED_OBSERVED_LEVEL` vs `TRANSLATED_ATR_BRACKET`; scope or exclude `MGC` in `C3_BAR45`. | **Adopted Explicit Dual-Anchor + Bounded Challenger:** Lock `qty` at `order_eligible_utc` via causal `trigger_bar.close`, separate modeled vs actual risk deltas (`V06-R5B`), enable `CHALLENGER_C3_BAR45_IDX` (Equity Index execution, `MGC` signal confirmation only), and mark `CHALLENGER_C3_BAR45_4ROOT` `INCOMPLETE_POLICY_SPEC` (ineligible). |
| **3. Account Equity `DLL` / `MLL` Path (`R5-C`)** | Named `$1,000` DLL / `$2,000` MLL amounts and zero-breach requirement without chronological intraday open-equity rules. | Track realized + worst `1m` intraday unrealized P&L chronologically; EOD-updated/intraday-enforced MLL; DLL flatten + session block. | **Adopted Full `1m` Open-Equity Account Ledger (`§6.1`):** Restores exact intraday open-equity breach detection (`V06-EQUITY`), distinguishing daily session block (`DLL_BREACH_LIQUIDATION`) from account termination (`MLL_ACCOUNT_BLOWN`) cleanly. |
| **4. `IG-07` Policy Selectors** | Prose options (`wins / deployed_fills`, baseline vs common-universe retention, days/weeks). | Explicitly declare `wr_representation`, `retention_denominator_selector`, `paired_block_unit_selector`, and missing-field fail-closed rule. | **Adopted Schema-Explicit `IG-07` Selectors (`§7.4`):** Eliminates cross-denominator misreads before any campaign freeze without picking arbitrary business numbers before owner `IG-07` sign-off. |

---

## Section D — Validation and Benchmark Plan (`IG-01..IG-09` & Deterministic `R5` Fixtures)

All unbuilt research gates remain **`NOT RUN`** today (`OPTIONAL_LATER`: `B01–B03`, server DB, `15m` early entry stay outside pre-approval scope). Preserved `WP1–WP5` validation gates (`IG-01..IG-09`) gain six deterministic hand-computed fixtures under **`IG-05`** (`V06-R5A`, `V06-R5B`, `V06-EQUITY`) plus explicit **`IG-07`** selector validation:

| Fixture ID (`Gate`) | Exact Deterministic Inputs | Expected Hand-Calculated Output (`100%` Oracle Agreement Required) |
| :--- | :--- | :--- |
| **`V06-R5A-LONG`** (`IG-05`) | `MES` (`tick=0.25`, `tval=$1.25`, `fee=$1.22`); `sizing_ref_price = 6000.00` (`bar45.close`); `bar45_low = 5996.00`; `ATR(5)_45m = 2.00` (`8t`). | `struct_stop_price = 5995.75`; `struct_dist_ticks = 17`; `sl_ticks = max(17, 8, 4) = 17` -> `FIXED_OBSERVED_LEVEL` (`5995.75`); `modeled_fill = 6000.25`; `fill_to_stop_ticks = 18`; `one_c_modeled_risk = (18 + 1) * $1.25 + $1.22 = $24.97`; `qty = min(50, floor(250 / 24.97)) = 10` (`$249.70`); `tp_ticks (2.0R) = 36` (`9.00 pts`). |
| **`V06-R5A-SHORT`** (`IG-05`) | `MES`; `sizing_ref_price = 6000.00`; `bar45_high = 6004.00`; `ATR(5)_45m = 2.00` (`8t`). | `struct_stop_price = 6004.25`; `struct_dist_ticks = 17`; `sl_ticks = 17` -> `FIXED_OBSERVED_LEVEL` (`6004.25`); `modeled_fill = 5999.75`; `fill_to_stop_ticks = 18`; `one_c_modeled_risk = $24.97`; `qty = 10`; `tp_ticks (2.0R) = 36`. |
| **`V06-R5B-STRUCT`** (`IG-05`) | `MYM` LONG (`tick=1.0`, `tval=$0.50`, `fee=$1.22`); `bar45_low = 49,506` (`struct_stop_price = 49,505`); `sizing_ref_price = 50,000`; `actual_open` gaps to `50,002` at next `1m` bar. | At eligibility: `modeled_risk = (50,001 - 49,505 + 1)*$0.50 + $1.22 = $249.72 <= $250` -> **`qty = 1` frozen**. At fill: `actual_entry_fill = 50,003`, `qty` stays `1`, `actual_sl_price = 49,505`, `actual_entry_to_stop_risk = $250.72` (`entry_gap_risk_delta = +$1.00`), `tp_price = 50,999` (`ceil(2.0 * 498) = 996` ticks). Also test `actual_open <= 49,505` -> `CANCELLED_PRE_FILL_GAP_INVALIDATION`. |
| **`V06-R5B-ATR`** (`IG-05`) | `MES` LONG (`tick=0.25`, `tval=$1.25`, `fee=$1.22`); `sizing_ref_price = 6000.00`; `ATR(5)_135m = 2.00` (`sl_ticks = 8`, `TRANSLATED_ATR_BRACKET`); `actual_open = 6001.00`; later `1m` bar low `= 5998.50`. | At eligibility: `one_c_modeled_risk = (9 + 1)*$1.25 + $1.22 = $13.72` -> **`qty = 18` frozen** (`initial_modeled_risk = $246.96`). At fill: `actual_entry_fill = 6001.25`, **`actual_sl_price = 6001.00 - 2.00 = 5999.00`** (`entry_gap_risk_delta = $0.00`), `tp_price = 6005.75` (`+4.50 pts`). Subsequent low `5998.50 <= 5999.00` -> **`SL` HIT** (`!= 5998.00`). |
| **`V06-EQUITY-DLL`** (`IG-05`) | Closed day P&L `-$800.00`; open trade (`$250` budget) hits `-$210.00` unrealized adverse (`intraday_session_equity_pnl = -$1,010.00 <= -$1,000.00`), then later recovers to `$0.00`. | Immediate **`DLL_BREACH_LIQUIDATION`** on crossing `1m` bar (conservative adverse extreme + `1t` exit slip + fee), cancel pending orders, block new trades until `18:00 ET` Globex reopen (`closed-only` miss prevented). |
| **`V06-EQUITY-MLL`** (`IG-05`) | `MLL = $2,000` (`$50K` balance); prior EOD `hwm = $51,000 -> mll_floor = $49,000`; trade hits `$48,995` intraday unrealized, then closes day at `$50,100`; plus `1m` bar hitting both DLL/MLL and TP. | Intraday touch `<= $49,000` triggers **`MLL_ACCOUNT_BLOWN`** immediately despite EOD recovery; dual-hit `1m` bar resolves pessimistic DLL/MLL first (`ambiguous_account_limit_bar = TRUE`). |

All nine preserved implementation gates remain explicitly bound (details in [PLAN Candidate v4 §3](./bt7h-local-archive-ml-implementation-plan.candidate-v4.md)):
- **`IG-01`** (`WP1A/B` archive integrity: `V01-WP1A`, `V01`, `V01-RES`, `V02`, `V03`)
- **`IG-02`** (`WP1A/2A` concurrent healing budget / `HEAL_DEFERRED_NO_SHARED_BUDGET`: `V03-HEAL`)
- **`IG-03`** (`WP1B` pinned `E:` + `REMOTE_CONFIRMED` Google Drive restore: `V04`, `V04-REMOTE`)
- **`IG-04`** (`WP2B/3A` same-time causal roll & `100%` support features: `V05`, `V07`)
- **`IG-05`** (`WP3B` determinate `R5-A/B/C` oracle, open-equity DLL/MLL & portfolio: `V06-R5A/R5B/EQUITY`, `V08`, `S03a`)
- **`IG-06`** (`WP3C` parallel historical reconciliation: `V09` or `NOT_REPRODUCED`)
- **`IG-07`** (`WP5A-Harness` complete selectors + owner margins + truth table: `S02`, `S03b`)
- **`IG-08`** (`WP5B/C` conditional ML feasibility & NIST CUSUM calibration: `S04`, `S05`)
- **`IG-09`** (`WP2A` Windows live coexistence telemetry: `B04`)

---

## Section G — Decision Log, Cross-Recommendation Synthesis & Scope Attribution

1. **Accurate Enabled-Policy Boundary Statement (`R5-B`):** Under Candidate v4, **`CHAMPION_PURE_135M`**, **`CHAMPION_ADAPT_TF`**, and **`CHALLENGER_C3_BAR45_IDX`** (Equity Index execution only; `MGC` informational signal only) are **100% complete and determinate**. Any executable `4`-root variant (**`CHALLENGER_C3_BAR45_4ROOT`** including live `MGC` trades) is explicitly classified **`INCOMPLETE_POLICY_SPEC`** and barred from evaluation/simulation until separate `MGC` rank/concurrency rules are supplied.
2. **Carried-Forward Detail Hygiene:** Candidate v4 `SPEC` & `PLAN` retain explicit fixture requirements for unavailable terminal contract tails (`V01`), bounded healing request/time budgets (`V03`), future-roll-edit invariance (`V05`), dual-environment Polars observation bounds (`SPEC §5`), and `IG-07` selector completeness (`SPEC §7.4`).
3. **Traceability:** `R5-A` -> `SPEC §6.0, §6.2`, `PLAN WP3B (V06-R5A)`; `R5-B` -> `SPEC §6.0, §6.2`, `PLAN WP3A/B (V06-R5B)`; `R5-C` -> `SPEC §6.1`, `PLAN WP3B (V06-EQUITY)`; `IG-07 Carry-Forward` -> `SPEC §7.4`, `PLAN WP5A-Harness`.

---

## Section H — Final Readiness Assessment

**Assessment Status: `READY_FOR_FINAL_REVIEW`**

Candidate v4 ([SPEC Candidate v4](./bt7h-local-archive-ml-spec.candidate-v4.md) + [PLAN Candidate v4](./bt7h-local-archive-ml-implementation-plan.candidate-v4.md)) cleanly resolves all three remaining Round 2 corrections (`R5-A`, `R5-B`, `R5-C` -> `F10`, `F11`, residual `DR-NEW-01`) and carries forward the four `IG-07` configuration selectors alongside every closure from Rounds 1 and 2:
- **Zero remaining `PRE_APPROVAL` design blockers** exist across the entire `WP1–WP5` specification.
- **Next Action:** Submit Candidate v4 + this Counter-Review package to **Final Design Review Round 3 of 3** for design approval determination. Separate Owner `WP1A` implementation authorization follows Round 3 closure.
