# BT_7H Handoff: WP1A + WP1B Complete — Next Up: WP2A & WP2B (Candidate-v4)

> **Date:** `2026-12-05` (`Asia/Ho_Chi_Minh`)  
> **Repository:** `d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app` (`LonguniBIM/htu-chart`)  
> **Branch:** `main` (pushed to `origin/main`)  
> **WP1A Commit SHA:** `fc5ba9f451a5c9debb789b651dc034ee8d515004`  
> **WP1B Commit SHA:** `acc0a7b33259db1b5b130acd82049e509db5f64f`  
> **Governing Candidate-v4 Authorities (Unchanged):**  
> - SPEC: `docs/research/bt7h-local-archive-ml-spec.candidate-v4.md` (SHA-256 `e5dfdf93a26cab65069cbd20b3066af5652298cb01cdb7fa8581e5d8b8a634de`)  
> - PLAN: `docs/research/bt7h-local-archive-ml-implementation-plan.candidate-v4.md` (SHA-256 `626818e79040fd4441a1cf8acdd392034d66ab5f969c8d4429925e0528db2abf`)  
> - Runbook: `docs/research/wp1b-backup-recovery-runbook.md`

---

## 1. Completed Work & Live Verification Evidence (`WP1A` + `WP1B`)

### 1.1 Isolated Runtime Environment
- **Venv (`BT7H_RESEARCH_VENV`):** `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-venv\Scripts\python.exe` (Python `3.12.10`, `duckdb 2.0.1`, `pyarrow 26.0.1`, `polars 2.2.0`, `httpx 0.29.0`, `psutil 7.2.2`, `pytest 9.2.0`).
- **Lockfile:** `research/requirements.lock.txt` (SHA-256 `cc65c8f20dbe64c91065580d9fa24d12e4932b2c4fb3ffdc4508c2b076e99bde`).
- **Thread Control (`V01-RES`):** `POLARS_MAX_THREADS=2` enforced prior to any `polars` import (`polars.thread_pool_size() == 2`); deprecated `PL_MAX_THREADS` fails fast.
- **Zero Contamination:** `backend/.venv/`, `backend/`, `frontend/`, `data/`, and `../lightweight-charts/` remain completely untouched.

### 1.2 Live 3-Tier Preservation State (Pre-`2026-12-10` Snapshot)
- **Active Generation ID (`AUTO_LATEST`):** `gen_20261204T191514Z_0001`
- **Capture Horizon UTC:** `1796410800`
- **Manifest SHA-256:** `1a3cae46f60d7e632432efae6092ef89048765a2524794c1d394403cebaa0c7e`
- **Datasets Committed:** `13` (`286,573` total closed bars, `0` OHLCV integrity failures):
  - `CON.F.US.MES.Z26`: `1m` (`61,455` native), `5m` (`9,530` native), `15m` (`4,097` native)
  - `CON.F.US.MNQ.Z26`: `1m` native (`6,720`) + `1m` `healed_merged` (`60,399` — `53,739` staging bars merged with `60` overlapping bars and `0` mismatches, `100.0%` coverage `1791214560..1796410740`), `5m` (`9,530` native), `15m` (`4,097` native)
  - `CON.F.US.MYM.Z26`: `1m` (`61,282` native), `5m` (`9,530` native), `15m` (`4,097` native)
  - `CON.F.US.MGC.G27`: `1m` (`42,485` native), `5m` (`9,249` native), `15m` (`4,102` native)
- **Scratch Provenance:** `provenance/scratch_provenance.json` (`16` files, SHA-256 `3f9e7db54a1323d051073dfcb63baa3d4dd0fe4fe84219908af349fa68eef98c`).
- **Primary Warehouse (`BT7H_WAREHOUSE_DIR`):** `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse` (`verify`: `ok=true`, `verified_files=13`, 9 archive-only DuckDB tables).
- **Logical Local Mirror (`BT7H_MIRROR_DIR`):** `E:\Backups\bt7h-research-warehouse` (`LOGICAL_LOCAL_MIRROR_SAME_PHYSICAL_FAILURE_DOMAIN`, `verify`: `ok=true`, `verified_files=13`, `V04` clean-dir restore verified).
- **Tier-3 Google Drive Off-Device Backup (`BT7H_GDRIVE_BACKUP_DIR`):** `G:\My Drive\bt7h-research-backups` (persisted via `setx`):
  - State: **`REMOTE_CONFIRMED`** (`off_device_protected=true`)
  - `remote_object_id`: `1RbQ_7ZXyDsAGTzCADn3Z5X9wyALSMos_`
  - `remote_version_id`: `current-version-2026-12-05T05:59+07:00`
  - `bundle_sha256`: `fe7a2c192a13b8fd64db5a8041956bce1051e2dad65bc8b6057b652ba0fceb45` (`contains_duckdb=false`)
  - Independent download from Google Drive web + clean-dir restore verified `ok=true`, `verified_files=13`.

### 1.3 Gate & Suite Status Matrix
| Gate | Scope | Current Status | Notes |
| :--- | :--- | :---: | :--- |
| **`IG-01`** | `V01-WP1A`, `V01` (5-boundary recovery + finalization), `V01-RES`, `V02`, `V03` | **PASSED** | `18 passed in 12.41s`; `arch_check.py` exit `0` (`scanned=192 active=0`) |
| **`IG-02`** | `V03-HEAL` (`HEAL_DEFERRED_NO_SHARED_BUDGET`, `429` retry, caps) | **PASSED** | Live app detection active; non-concurrent healing verified |
| **`IG-03`** | `V04` (`D: -> E:` clean restore), `V04-REMOTE` (`LOCAL_EXPORT_READY -> REMOTE_CONFIRMED`) | **PASSED** | Verified in both automated tests and live `E:` + Google Drive `G:` |
| **`IG-04`** | `V05` (same-time Panama roll), `V07` (`100%` support features) | **NOT_RUN** | Next (`WP2B` + `WP3A`) |
| **`IG-05`** | `V06-R5A/R5B/EQUITY`, `V08`, `S03a` | **NOT_RUN** | `WP3B` |
| **`IG-06`** | `V09` parallel historical replay | **NOT_RUN** | `WP3C` |
| **`IG-07`** | `S02`, `S03b` + owner margins & selectors | **NOT_RUN** | `WP5A-Harness` |
| **`IG-08`** | `S04`, `S05` conditional ML & CUSUM | **NOT_RUN** | `WP5B/5C` |
| **`IG-09`** | `B04` Windows live coexistence (`21:00 VN`) | **NOT_RUN** | Next (`WP2A`) |

---

## 2. Next Planned Work Packages (`WP2A` & `WP2B`)

Per `PLAN Candidate-v4 §1–§2`, `WP1B` unlocks **parallel `WP2A` and `WP2B`**:

1. **`WP2A` — Daily Automation & Windows Coexistence (`IG-09 / B04`)**
   - **Deliverables (`research/ops/` or `research/archive/`):**
     - `install_scheduler.ps1` (`21:00 Asia/Ho_Chi_Minh`, `StartWhenAvailable = true`, runs inside `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-venv\Scripts\python.exe` with `POLARS_MAX_THREADS=2`, exclusive `warehouse.lock`, `1` writer, `2 GiB` DuckDB memory limit, `4 GiB` monitored RSS stop threshold, separate local-sync vs heal timing receipts, chained local mirror + Drive export).
     - `B04` coexistence benchmark & telemetry harness measuring live chart app disconnect/drop count (`0` added disconnects/drops) and p95 API/render latency impact (`<= 10%` p95 increase on Windows 11 laptop).
   - **Gate:** `IG-09 / B04` real Windows coexistence evidence before unattended `21:00 VN` activation.

2. **`WP2B` — Contract Lifecycle Calendar & Causal Same-Time Panama Rollover (`R3`, `F07`, `F08`, `V05`)**
   - **Schema Migration (`SPEC §8`):** Add `calendar_events` and `contract_rollover_ledger` to DuckDB catalog (`research/archive/` / `research/roll/`), preserving strict `WP1+WP2B` phasing (still zero `WP3+` strategy/ML tables until `WP3A`).
   - **Deliverables:** `calendar_seed.py` & `rollover.py` (dated `~60d` TopstepX observation tagging, same-time `basis = close_new(t*) - close_old(t*)` overlap requiring **both** `bar_close_utc <= roll_decision_utc` AND `source_available_at_utc <= roll_decision_utc`, invertible raw mapping `raw_price = adjusted_price - cumulative_offset`, genuine price-move preservation, raw-reset fallback when overlap missing, and invariance of earlier frozen decisions under future roll edits).
   - **Gate:** `IG-04 / V05` tests passing 100% + `arch_check.py` exit `0`.

---

## 3. Ready-to-Paste Starter Prompt for the Next Session

```text
Hãy tiếp tục triển khai theo bộ thiết kế Candidate-v4 đã phê duyệt tại repo `d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`:
1. Đọc handoff `docs/research/bt7h-wp1-complete-handoff-2026-12-05.md`, `docs/research/bt7h-local-archive-ml-spec.candidate-v4.md` và `docs/research/bt7h-local-archive-ml-implementation-plan.candidate-v4.md`.
2. Xác minh `git rev-parse HEAD` trên `main`, kiểm tra `pytest research/tests/ -v` (hiện 18 passed) trong venv `D:\01_DCMvn\Workspace\Lightchart\bt7h-research-venv\Scripts\python.exe` với `POLARS_MAX_THREADS=2`, và `python harness/scripts/arch_check.py`.
3. Triển khai **WP2B** (Lifecycle Calendar & Causal Same-Time Panama Rollover: `calendar_events`, `contract_rollover_ledger`, `V05` gate) và/hoặc **WP2A** (Daily `21:00 VN` Scheduler + `B04 / IG-09` Windows coexistence gate).
4. Tuân thủ nghiêm ngặt: trao đổi bằng tiếng Việt; code/comment/doc/commit bằng tiếng Anh; KHÔNG chạm vào `backend/`, `frontend/`, `data/`, `backend/.venv/`, hay `../lightweight-charts/`; dừng báo cáo kết quả và bằng chứng trước khi commit/push hoặc chuyển sang `WP3A`.
```
