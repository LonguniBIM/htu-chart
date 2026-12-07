# BT_7H Handoff: WP2A + WP2B Complete — Next Up: WP3A (Candidate-v4)

> **Date:** `2026-12-07` (`Asia/Ho_Chi_Minh`)  
> **Repository:** `d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app` (`LonguniBIM/htu-chart`)  
> **Branch:** `main`  
> **Prior Anchor (`WP1A + WP1B`):** `060e9c39fdc69c934ed80769fb7b8e2de7772638` ([bt7h-wp1-complete-handoff-2026-12-05.md](./bt7h-wp1-complete-handoff-2026-12-05.md))  
> **Governing Candidate-v4 Authorities (Unchanged):**  
> - SPEC: `docs/research/bt7h-local-archive-ml-spec.candidate-v4.md`  
> - PLAN: `docs/research/bt7h-local-archive-ml-implementation-plan.candidate-v4.md`  

---

## 1. Completed Work & Verification Evidence (`WP2B` + `WP2A`)

### 1.1 `WP2B` — Contract Lifecycle Calendar & Causal Same-Time Panama Rollover (`R3`, `F07`, `F08`, `V05`)
- **DuckDB Schema Migration (`SPEC §8` — 11 tables total, zero `WP3+` strategy/ML tables):**
  - Added `calendar_events` and `contract_rollover_ledger` in `research/archive/catalog.py`, preserving backward-compatible read-only verification against existing 9-table WP1 warehouses (`ALLOWED_SCHEMA_TABLE_SETS`) and full manifest-only catalog rebuild support in `research/archive/recover.py` and `research/archive/publisher.py`.
  - Added CLI subcommands `seed-calendar` and `rollover-status` in `research/archive/cli.py`.
- **Calendar Seeding (`research/roll/calendar_seed.py`):**
  - Seeds algorithmic CME Globex full/early-close holiday schedules (`MES`/`MNQ`/`MYM` `13:00 ET` vs `MGC` `14:30 ET`), sourced contract lifecycle milestones (`Z26`/`H27` and `MGC.G27`/`J27` with `FND 2027-01-29` strictly distinct from `expiration 2027-02-24`), and dated `2026-12-04` TopstepX `~60d` provider observation tags (`is_universal_guarantee = False`).
- **Causal Same-Time Panama Rollover (`research/roll/rollover.py`):**
  - Computes additive basis `close_new(t*) - close_old(t*)` strictly on overlap bars satisfying **both** `bar_close_utc <= roll_decision_utc` AND `source_available_at_utc <= roll_decision_utc`.
  - Verifies exact invertibility `raw_price = adjusted_price - cumulative_offset` prior to tick rounding and preserves genuine price moves (`10-pt` basis + `2-pt` move fixture).
  - Supports fail-closed `INELIGIBLE` and explicit `RAW_CONTRACT_RESET` missing-overlap policies, plus append-only `(roll_seq, revision_seq, ledger_available_at_utc)` ledger invariance under future rolls and post-hoc edits.
- **Test Gate (`V05`):** `research/tests/test_v05_calendar_and_rollover.py` — **5/5 PASSED**.

### 1.2 `WP2A` — Daily `21:00 VN` Automation & Windows Coexistence (`B04 / IG-09`)
- **Daily Runner (`research/ops/daily_sync.py`):**
  - Enforces `POLARS_MAX_THREADS=2`, exclusive `warehouse.lock`, `2 GiB` DuckDB memory limit, `4 GiB` peak RSS stop threshold, separate `local_sync` vs `heal` timing receipts (`HEAL_DEFERRED_NO_SHARED_BUDGET` when live app runs), chained `D: -> E:` mirror + Tier-3 Google Drive export (`LOCAL_EXPORT_READY`), and clean JSON telemetry receipts on `ResourceGuardError` or `BUSY`.
- **Windows Task Scheduler (`research/ops/run_daily_2100vn.ps1`, `research/ops/install_scheduler.ps1`):**
  - Registered task **`BT7H_Daily_Research_Archive_2100VN`** (`Daily 21:00 Asia/Ho_Chi_Minh`, `StartWhenAvailable = true`, `MultipleInstances = IgnoreNew`, `BelowNormal` process priority, `POLARS_MAX_THREADS=2`, `bt7h-research-venv\Scripts\python.exe`).
  - Verified `-Mode Status`: `installed = true`, `state = Ready`, `next_run_time = 12/07/2026 21:00:00`.
- **Live Windows 11 `B04 / IG-09` Coexistence Evidence (`research/ops/coexistence_b04.py`):**
  - Probed live backend `http://127.0.0.1:8001/api/status` (50 baseline vs 50 concurrent samples) while running an isolated `BelowNormal` `POLARS_MAX_THREADS=2` + DuckDB (`2GiB/2T`) subprocess:
    - `gate_status = PASSED`, `added_disconnects_or_drops = 0` (`50/50` baseline, `50/50` concurrent)
    - `baseline p50 = 1.9974 ms, p95 = 3.9490 ms` -> `concurrent p50 = 1.9825 ms, p95 = 2.8572 ms` (`delta = -1.0918 ms`, `-27.65% <= 10.0%`)
    - `peak_rss_bytes = 80,109,568` (`~76.4 MiB` << `4 GiB`), `polars_max_threads = 2`.
- **Test Gate (`WP2A`):** `research/tests/test_b04_daily_scheduler_and_coexistence.py` — **4/4 PASSED**.

### 1.3 Full Suite & Isolation Status
- **Full Research Suite:** `27 passed in 44.59s` (`POLARS_MAX_THREADS=2`, `bt7h-research-venv`).
- **Architecture Check:** `python harness/scripts/arch_check.py` -> `PASSED` (`scanned=200 active=0 baselined=0`).
- **Live Warehouse Verify (`D:`):** `ok = true`, `verified_files = 13`, `errors = []`.
- **Zero Contamination:** `backend/`, `frontend/`, `data/`, `backend/.venv/`, and `../lightweight-charts/` remain completely untouched.

---

## 2. Gate Matrix Snapshot

| Gate | Scope | Status | Notes |
| :--- | :--- | :---: | :--- |
| **`IG-01`** | `V01-WP1A`, `V01`, `V01-RES`, `V02`, `V03` | **PASSED** | `18/18` WP1 tests passing |
| **`IG-02`** | `V03-HEAL` (`HEAL_DEFERRED_NO_SHARED_BUDGET`) | **PASSED** | Verified in `daily_sync` and `healer` |
| **`IG-03`** | `V04`, `V04-REMOTE` | **PASSED** | `D: -> E:` + Google Drive `REMOTE_CONFIRMED` |
| **`IG-04`** | `V05` (`WP2B`) + `V07` (`WP3A`) | **PARTIAL (`V05` PASSED)** | `V07` next in `WP3A` |
| **`IG-09`** | `B04` Windows live coexistence (`21:00 VN`) | **PASSED** | Live probe `0` drops, `-27.65%` p95 delta, task installed |
| **`IG-05`** | `V06-R5A/R5B/EQUITY`, `V08`, `S03a` | **NOT_RUN** | `WP3B` |
| **`IG-06`** | `V09` parallel historical replay | **NOT_RUN** | `WP3C` |
| **`IG-07`** | `S02`, `S03b` + owner margins & selectors | **NOT_RUN** | `WP5A-Harness` |
| **`IG-08`** | `S04`, `S05` conditional ML & CUSUM | **NOT_RUN** | `WP5B/5C` |

---

## 3. Next Planned Work Package (`WP3A`)

Per `SPEC Candidate-v4 §6.0, §6.3, §8` and `PLAN Candidate-v4 §2 WP3A`:
- **Schema Migration (`SPEC §8`):** Add `policy_definitions` and `causal_signal_features` to DuckDB (keeping `WP3B+` tables uncreated until `WP3B`).
- **Policy Definitions (`R5-B`):** Serialize JSON specs + `policy_spec_sha256` explicitly marking `CHAMPION_PURE_135M`, `CHAMPION_ADAPT_TF`, and `CHALLENGER_C3_BAR45_IDX` (`MGC` `DESCRIPTIVE_NON_EXECUTABLE`) complete/enabled while marking `CHALLENGER_C3_BAR45_4ROOT` `INCOMPLETE_POLICY_SPEC` and barred from execution.
- **Causal Feature Store (`R2`, `F24`, `V07`):** Enforce `100%` required expected open-session support buckets (`INELIGIBLE_SUPPORT_GAP`), `feature_allowlist_v1` isolating `bt7h_dataset_service:963-1007` forward excursions, fail-closed backward `MGC` joins (`INELIGIBLE_STALE_MGC`), and exact nullable `zone.invalidated_at_close_utc` bounds (`bt7h.py:535-540`).
- **Acceptance Gate:** `IG-04 / V07` tests passing 100% + `arch_check.py` exit `0`.
