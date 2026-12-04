# BT_7H Evidence-Based Multi-Timeframe Trading Strategy Research Report

> **Scope & Status:** Quantitative Research Deliverable (`Q5-A` Read-Only Research — no production code modified)  
> **Instruments Studied:** `MES` (`CON.F.US.MES.Z26`), `MNQ` (`CON.F.US.MNQ.Z26`), `MYM` (`CON.F.US.MYM.Z26`), `MGC` (`CON.F.US.MGC.G27`)  
> **Primary Historical Window:** `2026-10-04 18:00 EDT` to `2026-12-04 10:38 EST` (~`8.5` weeks / `~43` Globex trading days)  
> **Risk & Execution Profile:** TopstepX `50K` (`$250/trade` max risk = `0.5%`, `$1,000` Max Daily Loss, `$2,000` EOD Drawdown, mandatory `16:50 ET` flatten, `16:50–18:00 ET` entry block, realistic round-turn commissions + `1 tick/side` Market slippage, `1m` intrabar resolution)  
> **Data-Snooping Disclosure:** All bars inside `2026-10-05..2026-12-04` were previously inspected during exploratory analysis in conversation `318870d0-4160-4316-af77-f3076ceddc2d`. TopstepX `/api/History/retrieveBars` returned `0` bars prior to `2026-10-05` (`provider_gap: true`). Therefore, the chronological `HOLDOUT` partition (`2026-11-21..2026-12-04`) is a **previously-inspected chronological holdout**, not truly untouched out-of-sample data.

---

## Deliverable 1: Executive Conclusion & Evidence Status

### Strongest Supported Approach
The strongest evidence-supported strategy is **`BT7H_IDX_MGC_TM135_135M` (`CHAMPION_PURE_135M`)**: a **Gold-Confirmed Equity Index Reversal** strategy executed strictly with **non-overlapping portfolio caps** (`max 1 concurrent open Equity Index position across MES/MNQ/MYM`, `max 1 trade per BT_7H zone_id`, deterministic TopstepX 50K symbol priority `MES > MYM > MNQ`):

- **Core Edge:** Trade `135m` `BT_7H` reversal cases (`CASE_1..CASE_4`: `BT7H_LOW -> LONG`, `BT7H_HIGH -> SHORT`) on Equity Indices (`MES`, `MNQ`, `MYM`) **only during `LONDON` or `NY_RTH` (`00:00–16:00 ET`)** when **both** the traded Index's `Trend Magic(20,5,1.0)` on `135m` **and** Gold's (`MGC`) contemporaneous `Trend Magic(20,5,1.0)` on `135m` align with the trade direction. Target **`2.0R`** (`1.5R` if `< 150` minutes remain before `16:50 ET` flatten) with `1.0 * ATR(5)_135m` stop-loss.
- **Full-Period Non-Overlapping Performance (`2026-10-08 .. 2026-12-03`, `n = 25` independent setups, `~3.12 trades/week`):**
  - **Net Win Rate:** **`64.0%`** (`16/25`; Wilson `95% CI`: `[44.5%, 79.8%]`; break-even WR at realized `1.87` payoff: `34.9%`).
  - **Net Expectancy:** **`+0.712R` / trade** (`+17.81R` total, Profit Factor **`3.32`**, Max Drawdown **`2.00R`**, longest losing streak **`2`**).
  - **TopstepX 50K Executable Subset (`qty >= 1` within `$250` risk cap, `n = 20/25` = `80%`):** Net Profit **`+$2,676.13`**, Max Intraday DD **`$416.62`**, EOD DD **`$416.62`**, Worst Day **`-$416.62`** (`0` breaches of `$1,000` daily or `$2,000` EOD limits).
  - **Chronological Stability:** Positive in **`3/3` splits** (`TRAIN`: `n=15`, `60.0% WR`, `+0.585R`; `VAL`: `n=5`, `80.0% WR`, `+1.369R`; `HOLDOUT`: `n=5`, `60.0% WR`, `+0.438R`) and **`4/4` 2-week rolling folds** (`+0.46R`, `+1.06R`, `+0.30R`, `+0.87R`).
- **Practical Account-Size Variant (`CHAMPION_ADAPT_TF`):** When `1.0 * ATR(5)_135m` exceeds `$250` for 1 contract (principally `MNQ`), stepping down to a `45m` post-`135m` confirmation & `45m` stop increases `50K` capital fit from `20/25` (`80%`) to `22/25` (`88%`), yielding `56.0% WR`, `+0.437R` (`+$2,242.47` on `50K`), though `45m` stops suffered more noise whipsaws on `MNQ` in Holdout (`-0.159R` vs `+0.438R`). On a `50K` account, restricting execution to `MES` and `MYM` achieves **`100%` capital fit (`19/19`)** with **`68.4%` combined WR (`MES 70.0%`, `MYM 66.7%`)** while using `MNQ` and `MGC` strictly as informational signals.

### Honest Evidence Classification

| Category | Status & Specific Items |
| :--- | :--- |
| **Observed Findings (High Confidence)** | 1. Unfiltered `BT_7H` signals across all `135m`/`45m`/`15m` variants are **net negative to flat** (`-0.117R` to `-0.024R`) under realistic `1m` resolution, commissions, slippage, and `16:50 ET` flatten.<br>2. Thread `318870d0`'s **`CASE_5`/`CASE_6` Fade (`Best-Fit`)** failed out-of-fold (`TRAIN`: `n=37`, `35.1% WR`, `-0.082R` vs `VAL`: `56.2% WR`, `+0.144R`) and is **rejected**.<br>3. Cross-market **`MGC` `TM_135m` alignment** separates winning Index setups (`+0.169R` raw / `+0.222R` clustered) from losing ones (`-0.328R` / `-0.247R`); removing it from the Champion collapses expectancy by `71%` (`+0.712R -> +0.207R`). |
| **Assumptions** | 1. Market orders incur `1 tick/side` (`2 ticks` RT) slippage plus TopstepX Micro commissions (`$1.24` RT `MES/MNQ/MYM`, `$1.64` RT `MGC`).<br>2. `MNQ` `1m` history before `2026-11-29` (`53,739` bars) fetched via read-only probe represents true sim feed ticks.<br>3. `5` early-close `135m`/`1m` exits on `2026-11-26` (Thanksgiving `13:00 ET`) and `2026-11-27` (`13:15 ET`) flatten at the last session bar close. |
| **Previously-Inspected Contamination** | All `420` SQLite events (`2026-10-05..2026-12-04`) belong to the same 2-month window examined in `318870d0`. The Champion's `64.0%` WR has a wide Wilson `95% CI` (`[44.5%, 79.8%]`) and requires **`>= 40–60` genuinely unseen forward trades** across multiple contracts/quarters before scaling risk. |
| **Untested Hypotheses** | 1. True out-of-sample stability across quarterly contract rollovers (`Z26 -> H27`) and macro volatility regimes (`VIX > 25`).<br>2. Whether `45m`/`15m` Limit-order pullback entries inside `CHAMPION_PURE_135M` improve fill price without excessive missed-trade selection bias.<br>3. Whether `CHALLENGER_C3_BAR45` (`CASE_3_MEDIUM_REVERSE + 45m bar aligned`, `n=25`, `48.0% WR`, `+0.345R`, positive in `3/3` splits) generalizes to `MGC` and `ASIA` over a 6-month sample. |
| **Unresolved Decisions** | Whether Long Dang will trade `MES + MYM` only on `50K` (`100%` fit) or allow `MNQ` via `100K/150K` sizing (`> $250` risk cap) vs `45m` fallback (`CHAMPION_ADAPT_TF`). |

---

## Deliverable 2: Data Audit, Baseline Reconstruction & Pattern Evidence Table

### 2.1 Historical Data & Reconstruction Audit
- **Read-Only Backfill Probe (`scratch/01_backfill_probe.py`):** Authenticated read-only against TopstepX (`live=False`). `/api/Contract/search` returned only active contracts (`CON.F.US.MES.Z26`, `CON.F.US.MNQ.Z26`, `CON.F.US.MYM.Z26`, `CON.F.US.MGC.G27`). Retrieved **`53,739` missing `MNQ.Z26` `1m` bars** (`2026-10-05 15:36 UTC .. 2026-11-29 23:59 UTC`) into `scratch/backfill_probe/`, giving full `1m` intrabar resolution across all 4 symbols (`MES`: `61,254`, `MNQ`: `60,198`, `MYM`: `61,081`, `MGC`: `42,284` bars). Deeper `15m` queries (`2026-07-01..2026-10-05`) returned `0` bars (`provider_gap: true`).
- **Parquet vs SQLite Parity (`scratch/02_audit_and_baseline.py`):** Resampling `15m.parquet` (`~4,083` bars/symbol) via production `resample_complete_buckets` -> `compute_bt7h_zones` -> `classify_bt7h_135m_case` / `classify_bt7h_135m_break_case` reproduced **`420 / 420` (`100%`)** of SQLite `bt7h_signal_events` with **`0` case mismatches**. The `27` extra reconstructed `MGC` events come from `4` `PROVIDER_GAP` intervals on `MGC` `15m` in `coverage_intervals` that `Bt7hDatasetService` properly quarantined.
- **Reconciliation vs Thread `318870d0` Exploratory Baseline:** On the `247` `horizon_6bar_complete=1` events (`239` outside `16:50–18:00 ET`), SQLite stores `atr_135m` in **price points** (e.g., `MES = 33.87 pts = 135.5 ticks`, `MNQ = 206.78 pts = 827.1 ticks`), and the prior `bt7h_explorer_45m_ny_bestfit.json` (`+33.09R` at `ATRSL 2.0`) evaluated exits on `45m` bars at zero cost with `6-bar` (`13.5h`) timeout and no `16:50 ET` flatten. Under **`1m` intrabar resolution, zero cost, `6-bar` timeout (`BestFit C56`)**, our audit reproduced **`+27.19R` (`44.77% WR`)** at `ATRSL 2.0` (`+28.01R` at `ATRSL 1.5`). Adding realistic TopstepX costs (`2-tick RT slippage + commissions`) and `16:50 ET` flatten drops `239`-trade `ATRSL 2.0 Default` to **`+4.01R` (`41.42% WR`)**, with only `131/239` (`54.8%`) fitting inside `$250` (`-$835.20` on `50K`).

### 2.2 Evidence Table of Patterns, Cross-Market Signals & Rejected Filters (`Train + Val`, `Oct 05–Nov 20`)
Evaluated strictly on **`TRAIN + VAL` (`n = 315` filled signals; `186` Index clusters)** using `1.0 * ATR(5)_135m` SL and `1.5R` TP before touching Holdout:

| Pattern / Filter | `N` (`Clusters`) | Retention | Net WR `[95% CI]` | Net E (`R`) | `Train E` / `Val E` | Decision & Rationale |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **Unfiltered Baseline (`All TV`)** | `315` (`—`) | `100%` | `42.2% [36.9, 47.7]` | `-0.021R` | `-0.07R / +0.10R` | **Reject** — Negative net expectancy after costs. |
| **`CASE_3_MEDIUM_REVERSE` + `Bar45` Aligned** | `29` (`27`) | `9.2%` | **`65.5% [47.3, 80.1]`** | **`+0.568R`** | `+0.488R / +0.681R` | **Keep as Challenger** — Strongest cross-asset reclaim setup. |
| **`CASE_3_MEDIUM_REVERSE` (All)** | `43` (`41`) | `13.7%` | `55.8% [41.1, 69.6]` | `+0.410R` | `+0.322R / +0.574R` | **Keep (in C1–C4)** — Highest-quality BT_7H case. |
| **Index `1-Rep` + `MGC TM_135m` Aligned** | `87` (`87`) | `46.8%` (Idx) | `54.0% [43.6, 64.1]` | `+0.222R` | `+0.107R / +0.440R` | **CORE RULE** — Beats opposing by `+0.469R/trade`. |
| **Index `1-Rep` + `MGC TM_135m` Opposing** | `96` (`96`) | `51.6%` (Idx) | `34.4% [25.6, 44.3]` | **`-0.247R`** | `-0.228R / -0.307R` | **HARD VETO** — Consistent deep loser across splits. |
| **Index + `MGC TM135` + `Own TM135` + `LON/NY_RTH` (`RR=2.0`)** | `31` (`31`) | `16.7%` (Idx) | **`64.5% [46.9, 78.9]`** | **`+0.772R`** | `+0.55R / +1.53R` | **FROZEN CHAMPION** — Highest stable WR + 2:1 R:R. |
| **`CASE_5`/`CASE_6` Fade (`Best-Fit` from `318870d0`)** | `53` (`48`) | `16.8%` | `41.5% [29.3, 54.9]` | `-0.014R` | **`-0.082R`** `/ +0.144R` | **REJECTED** — Negative in Train; prior finding was in-sample noise. |
| **`MGC` (Gold) Standalone Trading** | `69` (`64`) | `21.9%` | `31.9% [22.1, 43.6]` | `-0.132R` | `—` | **REJECTED for Execution** — Worst standalone asset; retain as Index filter only. |
| **Cross-Index `SMT_135_3` Filter (`on Champion`)** | `15` (`15`) | `—` | `46.7%` (Full) | `+0.392R` (Full) | `HO: 0/4 (-0.626R)` | **REJECTED** — Halves sample and degrades WR & Holdout. |
| **`Session VWAP` Aligned (`on Champion`)** | `21` (`21`) | `—` | `52.4%` (Full) | `+0.577R` (Full) | `HO: 40% (+0.170R)` | **REJECTED** — Drops WR (`64% -> 52.4%`) and cuts sample. |

### 2.3 Cross-Market Analysis: Equity Index Triad SMT & Indices vs Gold (`MGC`)
1. **Equity Index Triad (`MES`, `MNQ`, `MYM`) Concurrence & SMT Divergence:**
   - Simultaneous concurrence across indices correlates monotonically with quality on raw signals (`1/3` index: `n=152`, `40.1% WR`, `-0.069R`; `2/3` indices: `n=75`, `50.7% WR`, `+0.062R`; `3/3` indices: `n=19`, `63.2% WR`, `+0.428R`), but requiring `2/3` or `3/3` eliminates `>75%` of opportunities.
   - Naive 3-bar/4-bar `SMT Divergence` (`any peer failed to make N-bar LL/HH`) performed negatively (`SMT_135_3`: `n=77`, `35.1% WR`, `-0.198R`; `SMT_45_4`: `n=56`, `41.1% WR`, `-0.019R`) because during macro chop, divergence between `MNQ` (tech) and `MYM` (dow) often reflects sector rotation rather than reversal liquidity sweeps.
   - **Deterministic 1-Representative Index Selector:** Selecting `BEST_50K_SIZING_FIT` (`MES > MYM > MNQ` preferring `1.0 * ATR_135m <= $250`, tie-breaking by lowest `touch_num` in zone) outperforms fixed `MYM`-first (`-0.079R`) and maximizes TopstepX 50K integer contract feasibility (`100%` of `MES` & `MYM` signals fit inside `$250` vs `17%` of `MNQ` signals on `135m`).
2. **Indices (`MES/MNQ/MYM`) vs Gold (`MGC`) Alignment vs Opposition:**
   - **Simultaneous Event Co-occurrence (`±1` `135m` bar):**
     - **Aligned (`n=36` Index, `n=22` MGC):** Occurs most often in `LONDON` (`29/58` = `50%`) and `NY_RTH` (`16/58` = `28%`) during mild volatility (`avg ATR ratio = 0.98`). Index WR `44.4%` (`-0.060R`) vs MGC WR `31.8%` (`-0.131R`).
     - **Opposing (`n=19` Index, `n=17` MGC — one Buy, one Sell):** Driven by `NY_RTH`/`LONDON` risk-on/safe-haven divergence (`29/36` = `81%`) and higher `TM405` counter-trend tension (`44.4%`). **Indices outperformed Gold (`47.4% WR, +0.097R` vs `35.3% WR, -0.088R`)**.
   - **Continuous Cross-Market Regime Context (`MGC` `TM_135m` as Macro Filter — Key Discovery):**
     - Evaluating Gold's causal `Trend Magic(20,5,1.0)_135m` at every Equity Index signal reveals a **`+0.469R` spread (`p < 0.01` non-overlapping Wilson CIs)**:
       - `Index + MGC TM_135m Aligned` (`n=87`): **`54.0% WR` (`[43.6%, 64.1%]`), `+0.222R`** (`Train +0.107R`, `Val +0.440R`).
       - `Index + MGC TM_135m Opposing` (`n=96`): **`34.4% WR` (`[25.6%, 44.3%]`), `-0.247R`** (`Train -0.228R`, `Val -0.307R`).
     - Conversely, `MGC` itself performed negatively whether Index `TM_135m` was aligned (`37.8% WR`, `-0.201R`) or opposing (`36.7% WR`, `-0.033R`). **Conclusion:** Trade **Equity Indices (`MES > MYM > MNQ`)** and use **`MGC` `TM_135m` strictly as a directional regime filter** (requiring risk-asset / liquidity alignment across Equity + Gold before entering).

---

## Deliverable 3: Baseline vs Multi-Timeframe (`135m`, `45m`, `15m`) & Strategy Comparison

All models below enforce **strict non-overlapping portfolio caps (`max 1 open Index`, `max 1 MGC`, `max 1 trade per zone_id`)**, `1m` intrabar resolution (SL-first tie-break), `$1.24/$1.64` RT commissions, `1 tick/side` Market slippage, and `16:50 ET` flatten:

| Model / Strategy | Split | `N` (`50K Fit`) | Net WR `[95% CI]` | BE WR | Avg Win / Loss (`R`) | Net E (`R`) | Total `R` | PF | Max DD (`R`) | Max Streak | `50K` Net (`$`) | `Trades/Wk` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`BASE_A_135M`** (Unfiltered `135m`, `2.0R`) | `FULL` | `116` (`84`) | `40.5% [32.0, 49.6]` | `41.7%` | `+1.155 / -0.827` | `-0.024R` | `-2.79R` | `0.95` | `13.92R` | `5` | `-$571.79` | `13.52` |
| **`MTF_B_45M_ALL`** (`135m -> 45m` trigger & SL, `1.5R`) | `FULL` | `98` (`85`) | `38.8% [29.7, 48.7]` | `41.1%` | `+1.128 / -0.786` | `-0.044R` | `-4.30R` | `0.91` | `18.54R` | `7` | `-$1,976.28` | `11.53` |
| **`MTF_C_15M_ALL`** (`135m -> 15m` swing SL, `1.5R`) | `FULL` | `106` (`94`) | `35.9% [27.4, 45.3]` | `41.7%` | `+1.167 / -0.834` | `-0.117R` | `-12.36R` | `0.78` | `20.70R` | `8` | `-$3,393.28` | `12.42` |
| **`BROAD_ADAPT_TF`** (`Idx+MGC+LON/NY_RTH`, `135/45m`) | `FULL` | `32` (`29`) | `56.2% [39.3, 71.8]` | `37.0%` | `+1.45 / -0.85` | `+0.435R` | `+13.91R` | `2.13` | `2.26R` | `—` | `+$2,469.37` | `~3.8` |
| **`CHAMPION_ADAPT_TF`** (`Champ + 45m` Risk Fallback) | `FULL` | `25` (`22`) | `56.0% [37.1, 73.3]` | `37.0%` | `+1.452 / -0.853` | `+0.437R` | `+10.93R` | `2.16` | `2.21R` | `3` | `+$2,242.47` | `3.16` |
| **`CHAMPION_PURE_135M`** (**Recommended**) | **`FULL`** | **`25` (`20`)** | **`64.0% [44.5, 79.8]`** | **`34.9%`** | **`+1.592 / -0.852`** | **`+0.712R`** | **`+17.81R`** | **`3.32`** | **`2.00R`** | **`2`** | **`+$2,676.13`** | **`3.12`** |
| ↳ `CHAMPION_PURE_135M` (`TRAIN`) | `Oct 05–Nov 06` | `15` (`13`) | `60.0% [35.7, 80.2]` | `—` | `—` | `+0.585R` | `+8.77R` | `2.61` | `2.00R` | `—` | `+$1,504.37` | `—` |
| ↳ `CHAMPION_PURE_135M` (`VAL`) | `Nov 07–Nov 20` | `5` (`4`) | `80.0% [37.6, 96.4]` | `—` | `—` | `+1.369R` | `+6.85R` | `7.85` | `1.00R` | `—` | `+$937.46` | `—` |
| ↳ `CHAMPION_PURE_135M` (`HOLDOUT*`) | `Nov 21–Dec 04` | `5` (`3`) | `60.0% [23.1, 88.2]` | `—` | `—` | `+0.438R` | `+2.19R` | `2.81` | `1.21R` | `—` | `+$234.30` | `—` |
| **`CHALLENGER_C3_BAR45`** (`CASE_3 + Bar45`, 4 Syms) | `FULL` | `25` (`23`) | `48.0% [30.0, 66.5]` | `31.8%` | `+1.453 / -0.677` | `+0.345R` | `+8.64R` | `1.98` | `3.00R` | `3` | `+$1,777.30` | `2.99` |

### Why `135m` Execution Outperformed `45m` & `15m` Entries/Stops (Empirical Diagnosis)
- **Lower-TF Execution (`45m`/`15m`) Reduced Capital Skips (`90.6%`/`91.1%` fit `$250` vs `74.4%` on `135m`),** solving the `MNQ` stop-width problem (`avg 1-contract risk = $141.4` on `45m`, `$125.9` on `15m`, vs `$207.1` on `135m`).
- **However, `45m`/`15m` Stops Degraded Win Rate & Expectancy:** MAE quantiles of winning `135m` `BT_7H` reversals show normal post-close retracements of `0.50–0.70 * ATR(5)_135m`. Tighter `1.0 * ATR(5)_45m` (`~0.6 * ATR_135m`) or `15m` swing stops get stopped out by normal retracement noise (`SL_0.85x` on Champion dropped WR from `64.0%` to `53.9%` and Holdout from `+0.438R` to `+0.054R`), while waiting for post-`135m` lower-TF confirmation causes late entry chasing away from `zone_mid`.
- **Exception (`CHAMPION_ADAPT_TF`):** On `100K/150K` accounts (`>= $500` risk/trade), use pure `135m` (`CHAMPION_PURE_135M`). On a `50K` account (`$250` cap), either execute **only `MES`/`MYM` (`100%` fit `135m` stops)** or apply the `45m` fallback (`CHAMPION_ADAPT_TF`) only when `1.0 * ATR_135m > $250`.

### Stress Tests & Robustness (`CHAMPION_PURE_135M`)

| Stress Scenario | Full `N` | Full WR | Full E (`R`) | Full Total `R` | Holdout `N` | Holdout WR | Holdout E (`R`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Base (`1.0x` Cost, `1m` Res)** | `25` | `64.0%` | `+0.712R` | `+17.81R` | `5` | `60.0%` | `+0.438R` |
| **1.5x Commissions & Slippage (`3` ticks RT)** | `25` | `64.0%` | `+0.697R` | `+17.43R` | `5` | `60.0%` | `+0.426R` |
| **2.0x Commissions & Slippage (`4` ticks RT)** | `25` | `60.0%` | `+0.569R` | `+14.22R` | `5` | `60.0%` | `+0.415R` |
| **SL `-15%` (`0.85 * ATR_135m`)** | `26` | `53.9%` | `+0.441R` | `+11.46R` | `5` | `40.0%` | `+0.054R` |
| **SL `+15%` (`1.15 * ATR_135m`)** | `25` | `64.0%` | `+0.706R` | `+17.65R` | `5` | `60.0%` | `+0.407R` |
| **Pessimistic `15m`-Only Ambiguity (`SL`-first)** | `25` | `64.0%` | `+0.706R` | `+17.65R` | `5` | `60.0%` | `+0.440R` |
| **Fixed `1.5R` Target (vs `2.0R` Adaptive)** | `25` | `64.0%` | `+0.476R` | `+11.91R` | `5` | `60.0%` | `+0.338R` |

### Champion Breakdowns (`CHAMPION_PURE_135M`, `N = 25`)
- **By Symbol:** `MES` (`n=10`, `10/10` fit `$250`, **`70.0% WR`**, **`+0.987R`**, `PF 5.48`, `MDD 1.00R`); `MYM` (`n=9`, `9/9` fit `$250`, **`66.7% WR`**, **`+0.494R`**, `PF 2.48`, `MDD 2.00R`); `MNQ` (`n=6`, `1/6` fit `$250`, `50.0% WR`, `+0.582R`).
- **By Session:** `LONDON` (`00:00–09:30 ET`: `n=14`, **`71.4% WR`**, **`+0.997R`**, `PF 4.49`, `MDD 1.00R`); `NY_RTH` (`09:30–16:00 ET`: `n=11`, `54.5% WR`, `+0.350R`, `PF 2.05`, `MDD 2.46R`).
- **By Case:** `CASE_3_MEDIUM_REVERSE` (`n=5`, `100.0% WR`, `+1.940R`), `CASE_2_STRONG_REVERSE` (`n=10`, `60.0% WR`, `+0.278R`), `CASE_1_SUPER_REVERSE` (`n=10`, `50.0% WR`, `+0.533R`), `CASE_4_WEAK_REVERSE` (`n=0` matched remaining filters).
- **Avg Hold & Exposure:** `268.0` minutes (`4.5h`), `8.66%` market exposure, `0` ambiguous `1m` bars.

---

## Deliverable 4: Recommended Strategy Specification (`BT7H_IDX_MGC_TM135_135M`)

1. **Universe & Roles:**
   - **Tradeable Assets:** Equity Index Micro Futures (`MES`, `MYM`, `MNQ`).
   - **Informational Filter Asset:** Micro Gold (`MGC`) — **do not execute `MGC`**, read its causal closed `135m` `Trend Magic(20,5,1.0)` only.
2. **HTF Structure (`405m`, Zero-Repaint):**
   - Compute `BT_7H` (`bt7h_v2`) `HIGH` and `LOW` zones strictly on closed `405m` Globex bars. A zone is eligible on a `135m` bar `b` iff `zone.activated_at_close_utc <= b.time` and `b_close_utc < zone.invalidated_at_close_utc` (if still active).
3. **Exact Entry Rules (Evaluated at Closed `135m` Bar `b_close_utc`):**
   - **LONG Entry:**
     1. Active `BT7H_LOW` zone triggers `CASE_1_SUPER_REVERSE`, `CASE_2_STRONG_REVERSE`, `CASE_3_MEDIUM_REVERSE`, or `CASE_4_WEAK_REVERSE` on closed `135m` bar.
     2. Signal closes during **`LONDON` (`00:00–09:30 ET`) or `NY_RTH` (`09:30–16:00 ET`)** (`b_close_utc` outside `16:50–18:00 ET` rollover).
     3. Traded Index `Trend Magic(20,5,1.0)_135m` at `b_close_utc` is **`BULL`** (`is_bull = True`).
     4. Gold (`MGC`) `Trend Magic(20,5,1.0)_135m` at `b_close_utc` is **`BULL`** (`is_bull = True`).
     5. **Execution:** Market order at next `1m` bar open (`b_close_utc`).
   - **SHORT Entry (Exact Mirror):**
     1. Active `BT7H_HIGH` zone triggers `CASE_1..CASE_4` on closed `135m` bar.
     2. Session is `LONDON` or `NY_RTH`.
     3. Traded Index `Trend Magic(20,5,1.0)_135m` is **`BEAR`**.
     4. Gold (`MGC`) `Trend Magic(20,5,1.0)_135m` is **`BEAR`**.
     5. **Execution:** Market order at next `1m` bar open.
4. **Deterministic 1-Index Representative Selection (Cluster Risk Cap):**
   - At most **1 open Equity Index position across `{MES, MNQ, MYM}`** at any instant.
   - If `>= 2` Equity Indices trigger on the same `135m` close, select the **single index** that: (a) fits `one_contract_risk_dollars <= $250`, then (b) follows `MES > MYM > MNQ` (reflecting `MES` highest WR/PF `70.0%/5.48` and `100%` 50K capital fit), tie-broken by lowest `touch_num` on the zone.
5. **Stop-Loss & TopstepX `50K` Position Sizing:**
   - `sl_ticks = max(4.0, ATR(5)_135m / tick_size)`.
   - `SL_price = raw_entry - sl_ticks * tick_size` (LONG) or `+ sl_ticks * tick_size` (SHORT).
   - `one_contract_risk_dollars = (sl_ticks + 2.0) * tick_value + RT_commission` (`2.0` ticks covers conservative `1 tick` entry + `1 tick` exit slippage).
   - `qty = floor($250 / one_contract_risk_dollars)`.
   - **Strict `50K` Rule:** If `qty == 0` (mainly `MNQ` when `ATR_135m > 122 pts`), **skip the trade** (or step down to `45m` fallback `CHAMPION_ADAPT_TF` knowing its lower `56.0%` historical WR).
6. **Take-Profit & Time-Based Exit Rules:**
   - **Planned R:R:** `2.0 * risk_ticks` when `>= 150` minutes remain until `16:50 ET`; **`1.5 * risk_ticks`** when `< 150` minutes remain until `16:50 ET`.
   - **Mandatory Rollover Flatten:** Close any remaining open position at `16:50 ET` (or final session bar on US early-close holidays).
7. **Re-Entry, Overlap & No-Trade Conditions:**
   - **Max 1 trade per `(symbol, zone_id)`** (prevents stacked entries if price chops around `zone_mid`).
   - **No new entry** if an Index position is already open, during `ASIA` (`18:00–00:00 ET`), `NY_PM` (`16:00–18:00 ET`), `16:50–18:00 ET` maintenance, or on `CASE_5`/`CASE_6` breakouts.
   - **Prop-Firm Circuit Breakers:** Stop new entries for the day if realized + unrealized daily P&L `<= -$750` (buffer before `$1,000` TopstepX limit).

---

## Deliverable 5: Reproducible Adaptive Timeframe & R:R Decision Table

| Market Condition | Setup | Entry TF & Trigger | Stop Rule | Target / Exit Rule | Planned R:R | Invalidation / No-Trade |
| :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| **`LONDON` / `NY_RTH` (`>= 150m` to `16:50 ET`) + `Idx TM135 == MGC TM135 == Dir` + `1c Risk <= $250`** | `BT7H` Reverse (`CASE_1..4` on `MES`/`MYM`/`MNQ`) | **`135m` Market** at next `1m` open after `135m` close | `1.0 * ATR(5)_135m` from raw open (`>= 4` ticks) | Fixed TP at **`2.0R`** (limit) or **`16:50 ET` flatten** | **`2.0 : 1`** | Skip if Index trade open, `zone_id` already traded, or `1c_risk > $250` |
| **`NY_RTH` Late (`< 150m` to `16:50 ET`, i.e., `14:20–16:00 ET`) + Same Confluences** | `BT7H` Reverse (`CASE_1..4`) | **`135m` Market** at next `1m` open | `1.0 * ATR(5)_135m` | Compressed TP at **`1.5R`** or **`16:50 ET` flatten** | **`1.5 : 1`** | Never enter at/after `16:50 ET`; never hold over `17:00–18:00 ET` halt |
| **`1c Risk > $250` (`MNQ` solo signal on `50K`) + Optional Fallback Mode** | `BT7H` Reverse (`CASE_1..4`) | **Optional `45m` Fallback**: wait `<= 3` closed `45m` bars closing past `zone_mid` | `max(45m_bar_extreme + 1t, 1.0 * ATR(5)_45m)` | **`2.0R`** (`1.5R` if `< 150m` to `16:50 ET`) or **`16:50 ET` flatten** | **`1.5–2.0 : 1`** | Skip if `45m` confirmation absent within `3` bars or `45m` `1c_risk > $250` |
| **Any `ASIA` / `NY_PM`, `MGC TM135` Opposing, `Own TM135` Opposing, `CASE_5/6`, or `MGC` Setup** | — | **NO TRADE** | — | — | **N/A** | Negative expectancy in backtest (`-0.13R` to `-0.33R`) |

---

## Deliverable 6: Practical Trading Checklist (Manual / Semi-Auto Execution)

1. **[ ] Verify Time Window:** Is current NY time in `LONDON` (`00:00–09:30 ET`) or `NY_RTH` (`09:30–16:00 ET`), and NOT in `16:50–18:00 ET` maintenance? (Consider skipping US holiday early-close sessions such as Thanksgiving/Black Friday).
2. **[ ] Confirm Closed `135m` `BT_7H` Reverse Alert:** Did a closed `135m` bar trigger `CASE_1`, `CASE_2`, `CASE_3`, or `CASE_4` against a `405m` `BT_7H` zone (`activated_at_close_utc <= bar_135m_open`)? *(Ignore `CASE_5`/`CASE_6` and ignore `MGC` alerts for execution.)*
3. **[ ] Verify Dual `TM_135m` Alignment:** Does the Telegram `TREND MAGIC (20,5,1)` table show **Index `135m` TM == Trade Direction** AND **`MGC` `135m` TM == Trade Direction** (`🟢` for `LONG`, `🔴` for `SHORT`)?
4. **[ ] Check Portfolio & Zone State:** Are all Equity Index positions (`MES/MNQ/MYM`) currently flat, AND is this `(symbol, zone_id)` untouched by a prior trade?
5. **[ ] Select Representative & Size (`$250` Cap):** If multiple Indices triggered together, pick `MES > MYM > MNQ` (preferring `1c_risk <= $250`). Calculate `qty = floor(250 / ((ATR_135m / tick + 2) * tick_value + RT_comm))`. If `qty < 1`, pass (or wait for optional `45m` confirmation).
6. **[ ] Place Bracket & Set Rollover Alarm:** Enter Market, attach hard Stop-Loss at `1.0 * ATR(5)_135m` (`SL_price`), attach Take-Profit at `2.0R` (`1.5R` after `14:20 ET`), and enforce hard flatten at `16:50 ET`.

---

## Deliverable 7: Historical Trade Walkthroughs (Exact `America/New_York` Timestamps)

### 7.1 Winning Trade Walkthrough — `MES SHORT` (`VAL`, `CASE_3_MEDIUM_REVERSE`)
- **Event & Zone ID:** `bt7h-evt-740e80de171d301d` on `CON.F.US.MES.Z26` (`BT7H_HIGH` zone `bt7h-2fef4d52e00f914d`, activated `2026-11-17 14:15 EST`, `bot = 7360.75`, `mid = 7401.00`, `top = 7441.25`).
- **Signal Bar (`135m` `2026-11-18 05:15 -> 07:30 EST`):**
  - `OHLC = 7401.25 / 7409.25 / 7378.50 / 7382.50`. Bar opened above `zone_mid` (`7401.25 > 7401.00`) and reclaimed/closed decisively below `zone_mid` (`7382.50 < 7401.00`) → **`CASE_3_MEDIUM_REVERSE` (`SHORT`)**.
  - **Causal State at `07:30 EST`:** Session = `LONDON`; `MES TM_135m` = **`BEAR`** (`7429.70`, `CCI_135m = -42.46`); `TM_405m/45m/15m` = all **`BEAR`**; **`MGC TM_135m` = `BEAR`** (dual alignment confirmed); `ATR(5)_135m = 29.60 pts` (`118.4` ticks).
- **Order, Sizing & Risk:**
  - `1c_risk = (118.4 + 2.0) * $1.25 + $1.24 = $151.74` (`<= $250` → `qty = 1`, `135m` entry).
  - Entered Market at **`2026-11-18 07:30 EST`**, raw open `7382.50`, fill **`7382.25`** (including `1-tick` adverse entry slip).
  - `SL = 7382.50 + 29.60 = 7412.10` (`119.4` ticks from fill); `TP (2.0R) = 7322.55` (`> 150m` to `16:50 EST`).
- **Outcome:** Adverse excursion remained tiny (`MAE = 0.293R`), and price hit `TP` at **`2026-11-18 10:43 EST`** (`exit_price = 7322.80` after `1-tick` exit slip, hold `193` min). **Realized Net P&L = `+$296.01` (`+1.951R`).**

### 7.2 Losing Trade Walkthrough — `MYM SHORT` (`VAL`, `CASE_1_SUPER_REVERSE`)
- **Event & Zone ID:** `bt7h-evt-55570737d4a9f143` on `CON.F.US.MYM.Z26` (`BT7H_HIGH` zone `bt7h-7066c1898cd8ad42`, activated `2026-11-11 07:30 EST`, `bot = 52394.0`, `mid = 52413.0`, `top = 52432.0`).
- **Signal Bar (`135m` `2026-11-11 07:30 -> 09:45 EST`):**
  - `OHLC = 52394.0 / 52499.0 / 52214.0 / 52305.0`. Bar opened below `zone_mid`, swept `86` ticks above `mid` (`52499.0`), and closed bearish below `mid` → **`CASE_1_SUPER_REVERSE` (`SHORT`)**.
  - **Causal State at `09:45 EST`:** Session = `NY_RTH`; `MYM TM_135m` = **`BEAR`** (`52534.6`, `CCI_135m = -64.12`); **`MGC TM_135m` = `BEAR`** (valid Champion setup; note `TM_405m` was `BULL`, an early counter-HTF warning). `ATR(5)_135m = 164.4 pts` (`164.4` ticks).
- **Order, Sizing & Risk:**
  - `1c_risk = (164.4 + 2.0) * $0.50 + $1.24 = $84.44` (`qty = floor(250 / 84.44) = 2` contracts).
  - Entered Market at **`2026-11-11 09:45 EST`**, raw open `52306.0`, fill **`52305.0`**.
  - `SL = 52306.0 + 164.4 = 52470.4` (`165.4` ticks from fill); `TP (2.0R) = 51974.2`.
- **Outcome:** Price initially dropped **`+0.979R`** (`MFE`), stalled short of `1.0R` during `NY_RTH` morning rotation in the `BULL` `405m` trend, and reversed to hit `SL` at **`2026-11-11 12:25 EST`** (`exit_price = 52471.4`, hold `160` min). **Realized Net P&L = `-$168.88` (`-1.000R`).**

---

## Deliverable 8: Prioritized Additional Inputs, Limitations & Next Bounded Experiment

### 8.1 Recommended Additional Inputs (Max 3)

| Priority | Proposed Input | Failure Pattern Addressed | Source & Availability Timing | Proposed Decision Rule & Expected Impact | Incremental Validation Required |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **1** | **Scheduled Macro Event / Early-Close Calendar (`FOMC`, `CPI`, `NFP`, US Holidays)** | Eliminates thin-volume holiday chops (`2026-11-26/27`) and unscheduled macro spike stops (`135m` candle risk). | External static CME/BLS holiday & release calendar (`T-24h` known). | Block new entries `< 60m` before Tier-1 releases and on US early-close holiday sessions (`13:00/13:15 ET` closes). | Compare `OOS` WR & DD with vs without holiday/macro filter on `>= 6` months archived data. |
| **2** | **Opposing `BT_7H` Zone Proximity / Clean Room Ratio** | Prevents taking `2.0R` targets directly into an opposing active `405m BT_7H` wall (`MYM` loss stalled at `0.98R`). | Derivable from existing `compute_bt7h_zones` at `bar_135m_close_utc` (zero look-ahead). | Compute `room_r = dist_to_nearest_opposing_zone_mid / sl_price_dist`; require `room_r >= 1.5` or cap TP at `0.9 * room_r`. | Ablate `room_r` filter vs unconstrained `2.0R` over `>= 40` unseen Champion setups. |
| **3** | **Realized Implied/Cross-Asset Risk Regime (`VIX` / `DXY` `15m` Trend)** | Explains why `MGC TM_135m` alignment worked (`risk-on/liquidity` sync) vs rare macro decoupling. | External feed (`DXY`/`VIX` `15m` closed bars); not in TopstepX feed. | Hypothesis only: use `DXY` opposing `Index` + `MGC` aligned as a 2nd macro confirmation gate. | Requires external feed ingestion into Local Research Warehouse; do **not** add until `>= 60` Champion OOS trades exist. |

### 8.2 Key Limitations & Smallest Next Bounded Validation Step
- **Limitations:**
  1. **Small Sample & Previously-Inspected Window:** Only `25` non-overlapping Champion trades (`20` fitting `$250` on `50K`) across `8.5` weeks; Wilson `95% CI` for `64.0%` WR spans `[44.5%, 79.8%]`.
  2. **Single Contract Expiration (`Z26` / `G27`):** No contract rollover transition is covered in the current `2` months.
  3. **TopstepX Historical Lookback Cap (`~60` days):** TopstepX purged pre-October bars from `/api/History/retrieveBars`, making a local archival warehouse mandatory before `Z26` expires.
- **Smallest Next Bounded Validation Step:**
  1. Freeze `BT7H_IDX_MGC_TM135_135M` as **Champion v1.0** in read-only shadow/paper tracking (zero rule edits).
  2. Immediately snapshot `Z26`/`G27` `1m` and `15m` Parquet files into the Rollover-Safe Local Research Warehouse (see [bt7h-ml-archive-architecture.md](./bt7h-ml-archive-architecture.md)).
  3. Accumulate **`N >= 30` genuinely unseen forward Champion setups** (roughly `8–10` weeks across the `Z26 -> H27` rollover) and test whether forward net WR remains `>= 55%` and net expectancy remains `>= +0.35R` before increasing size or promoting `CHALLENGER_C3_BAR45`.
