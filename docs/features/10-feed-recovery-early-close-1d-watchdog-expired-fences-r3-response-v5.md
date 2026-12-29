# Focused Return Packet — Final Review Round 3 Response (`TP-20261229-01`, Candidate v5)

- **Cycle ID:** `TP-20261229-01`
- **Scope:** Owner-authorized single focused final review round **strictly limited to `DR-002` and `DR-003`** (`DR-001`, `DR-004`, and `DR-NEW-001` remain closed and unchanged)
- **Responding To:** `E:\Download\Data Analysis\TP-20261229-01-Lightchart-Final-Design-Review-R3-Candidate-v4.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65` (verified unchanged; zero tracked code edits; v1–v4 documents preserved untouched)
- **Candidate v5 Package:**
  - Return Packet (this file): `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r3-response-v5.md`
  - Candidate SPEC v5: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v5.md`
  - Candidate PLAN v5: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v5.md`

---

## 1. Exact Focused Amendments

### `DR-002` — Closed (`SPEC v5 §3.2, §3.4, §5.2`; `PLAN v5 Slice 2`)
1. **Strictly evidence-bounded eligibility (no unproven scope generalization):**
   - Restricted `_supported_1d_publication_not_before_utc()` strictly to `_VERIFIED_1D_EARLY_CLOSE_NOT_BEFORE_SCOPES`, initialized solely with the empirically verified Gate V1 scope (`live_mode=False`, canonical root `"6A"`, EST winter early-close holiday where `b_e < 23:00:00Z`).
   - **Every other root (`MES`, `MNQ`, `MYM`, `6B`, `6E`, `MGC`), all `live_mode=True`, all EDT sessions, and all ordinary sessions return `None` → conservative `"non_deferrable"`** (normal `15s` watchdog cadence / shared 429 breaker). No unverified provider-timing claim remains, and no owner risk acceptance for broad throttling is needed.
2. **Exact wake-up cadence semantics (removing the immediate-retry contradiction):**
   - Removed the claim of immediate re-fetch at `23:00:01Z`.
   - Stated accurately: when `now_utc > degraded_barrier_wait_until_utc`, **no extra cutoff wait remains**; the contract launches on the **first normal eligible watchdog tick** satisfying the existing `(now_mono - last_deg) >= self._degraded_retry_interval_sec` (`15s` default) and shared 429 breaker gates (e.g., demotion at `22:59:59Z` → extra deferral expires at `23:00:01Z` → normal `15s` gate dispatches at `23:00:14Z`, with expired bucket cooldown evicted when that pass runs).
   - Added explicit tests for unsupported sim roots/sessions and the `22:59:59Z → 23:00:14Z` cutoff edge under default `15s` cadence.

### `DR-003` — Closed (`SPEC v5 §4.2, §4.3, §5.3`; `PLAN v5 Slice 3`)
1. **Orderly shutdown authority handoff bridging `main.py:388–424` and inline `stop(write_clean_marker=True)` (`live_feed_service.py:4573–4618`):**
   - Inside `stop()`: first freeze scanner work (`self._stopping = True`, bump `self._scanner_generation += 1`), then under `self._hub_lifecycle_lock` capture an immutable `MappingProxyType` snapshot `self._shutdown_authoritative_fronts` bound to `self._boot_id` (only when `not self._storage_unhealthy` and `not self._journal_unreadable`), and immediately clear the live mutable `self._authoritative_front_contracts.clear()`.
   - In `finalize_clean_shutdown_marker()` (whether called inline by `stop(write_clean_marker=True)` at `L4617–4618` or after `QUIESCED_CLEAN` executor drain in `main.py:421`): evaluate `_is_stream_provably_retired` against `_shutdown_authoritative_fronts` (verifying `boot_id` match) and clear both snapshot fields to `None` in `finally`.
   - `start()` unconditionally clears both live and shutdown authority fields.
   - Pre-stop loss of authority (failed refresh, inactive singleton, auth logout, mode change, scanner disabled) already invalidates `_authoritative_front_contracts` before `stop()`, yielding an empty snapshot (fail-closed). Failed executor drain (`drain_res.status != "QUIESCED_CLEAN"`) never calls `finalize_clean_shutdown_marker()` (no marker written).
2. **Actual lifespan tests added (`SPEC v5 §5.3`, `PLAN v5 Slice 3`):**
   - Full `main.py` lifespan order (`stop(write_clean_marker=False)` → `QUIESCED_CLEAN` drain → `finalize_clean_shutdown_marker()` → reboot #2), inline `stop(write_clean_marker=True)`, failed drain, and lost-authority-before-stop negative cases.

---

## 2. Complete Document List for Reviewer Verification (Full Paths)

1. **R3 Response & Closure Packet (v5 — this file):**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r3-response-v5.md`
2. **Candidate SPEC v5:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v5.md`
3. **Candidate Implementation PLAN v5:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v5.md`

---

## 3. Readiness Status
- **Status:** **`READY_FOR_FINAL_REVIEW`** (Owner-authorized focused final round — `DR-002` & `DR-003` only)
- Zero tracked code modifications.
