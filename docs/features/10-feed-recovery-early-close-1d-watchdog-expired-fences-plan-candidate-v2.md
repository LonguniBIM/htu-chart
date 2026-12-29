# CANDIDATE REVISION v2 (Pending Approval) — Implementation PLAN: Fix `DEGRADED`/`RECOVERING` Deadlock

- **Status:** `READY_FOR_FINAL_REVIEW` (Owner Decision `DR-004` Locked; Gate V1 `DR-001` Passed; Does NOT overwrite original `implementation_plan.md`)
- **Cycle ID:** `TP-20261229-01`
- **Aligned With:** `docs/features/10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v2.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`

---

## 0. Pre-Implementation Gates Status

1. **Owner Decision Gate (`DR-004`) — LOCKED (`2026-12-29`):**
   - Owner approved **Slice 3 = Retention + Suppression** (preserving `R04` fail-closed and `test_htf_batch_recovery_and_dirty_scope.py` unmodified with zero destructive SQLite mutations; durable deletion deferred/excluded).
2. **Validation Gate V1 (`DR-001` — Provider Boundary Capture) — PASSED (`2026-12-29`):**
   - Executed isolated read-only `/api/History/retrieveBars` probe on `CON.F.US.DA6.H27` (`live=False`, `startTime=2026-12-23T23:00:00Z`, `unit=4/unitNumber=1`, `includePartialBar=False`): `22:15:00Z` → `0` bars, `22:59:59Z` → `0` bars, `23:00:00Z` → `0` bars, `23:00:01Z` → `1` bar (`2026-12-24T00:00:00+00:00`), `01:00:00Z` → `1` bar (`2026-12-24T00:00:00+00:00`). Locks `_1D_UTC_MIDNIGHT_BUFFER_SEC = 3600` (+2h EST / +3h EDT safety margin above exact cutoff).
3. **Independent Reviewer Final Gate — PENDING:**
   - Submit Candidate v2 package for final sign-off closing `DR-001`–`DR-004` prior to code edits.

---

## 1. Implementation Sequence (Small, Independently Verifiable Slices)

### Slice 1 — Session-Anchored `1d` REST Padding (`DR-001`)
- **Files:** `backend/app/engine/session_calendar.py`, `backend/tests/test_daily_alignment_and_orphan_repair.py`
- **RED First:** Add failing unit tests for Christmas Eve (`18:15Z`), all 9 CME early-close holidays (non-metals & `MGC`), full `eff_now` admissibility table (`< span_e`, `< C`, `== C`, `C..T`, `>= T`), non-session-close `02:00Z` range (asserting `06:00Z`, not `+23h`), and deterministic Dec 24 recovery fixture.
- **GREEN:** Update `pad_open_1d_rest_end_ts()` (`session_calendar.py:428-439`) to anchor `session_midnight_plus_buffer` strictly to the last open CME session in `[span_s, span_e)` with `close_utc <= span_e`, returning `max(span_e, min(eff_now, target_end))`.
- **Verify:** Run `pytest backend/tests/test_daily_alignment_and_orphan_repair.py backend/tests/test_1d_omitted_tail_rest_recovery.py` — confirm all existing + new tests pass.

### Slice 2 — Cooldown-Proven Watchdog Deferral (`DR-002`)
- **Files:** `backend/app/services/live_feed_service.py`, new/extended watchdog recovery tests
- **RED First:** Add fake-clock tests covering:
  - Sole-cooldown `DEGRADED` contract deferred past `15s` until `min(active_cooldowns)` (single & multi-contract),
  - Budget-exhausted eligible bucket NOT deferred,
  - Fresh AND coalesced intraday gap arriving during an `await` invalidating deferral via `work_revision`,
  - Non-429 error / timeout / truncation / validation issue / persistence failure NOT deferred,
  - Real HTTP `429` still governed by `_rate_limit_cooldown_until_mono`,
  - Reconnect / generation change / stranded batch target clearing deferral,
  - Healthy contracts unaffected and `per_contract_recovery_enabled=False` retaining existing global behavior.
- **GREEN:**
  - Add `work_revision`, `degraded_barrier_wait_until_mono`, `degraded_barrier_wait_work_rev`, `degraded_barrier_wait_gen_pair` to `ContractFeedRuntime`.
  - Bump `work_revision` on every gap/interval/journal/fence/overflow/reconnect mutation (including coalesced intervals).
  - Return structured fetch outcome (`"ok"` / `"provider_not_ready"` / `"error"`) from `_fetch_1d_bucket()`.
  - Compute positive-proof `has_actionable_non_cooldown_work` across single, scoped (`_run_contract_recovery_impl`), and batch (`_launch_degraded_batch_recovery`) finalization paths; clear on all exception/reconnect/takeover/generation-mismatch paths.
  - Gate `watchdog_degraded_retry` (`L16964-16985`) on valid `(work_revision, gen_pair, now_mono < deadline)`.
- **Verify:** Run targeted recovery & watchdog `pytest` suites; assert separate counts for watchdog launches, REST attempts, and paired repairs.

### Slice 3 — Authoritative Retired-Contract Scoping (`DR-003`, `DR-004`)
- **Files:** `backend/app/engine/instruments.py`, `backend/app/services/live_feed_service.py`, `backend/tests/test_htf_batch_recovery_and_dirty_scope.py`
- **RED First:** Add tests (fixed `2026-12-29` clock via public `run_startup_integrity_barrier()` and `finalize_clean_shutdown_marker()`):
  - `parse_contract_expiry_ym`, `is_contract_definitely_expired`, `is_contract_superseded_in_same_scope` (including FX aliases `EU6/BP6/DA6`, malformed IDs, cross-mode, cross-provider, historical-only `meta_rows`),
  - Empty cold start followed by `set_active_contracts()`,
  - `finalize_clean_shutdown_marker()` succeeds when only provably retired `Z26` fences exist, and still returns `False` when an untracked *current/unexpired* or *ambiguous* managed fence exists or `journal_unreadable=True`,
  - `run_startup_integrity_barrier()` suppresses new `omitted_tail`/`dirty_startup_horizon_verify` rows for provably retired `Z26`, preserves existing `Z26` rows for `R04` & mode-matched reactivation, and converges across 2 boots.
- **GREEN:**
  - Add pure helpers in `instruments.py`.
  - Add unified `_is_stream_provably_retired(...)` helper in `live_feed_service.py` using only `self._contracts` (never `meta_rows` or cross-mode).
  - Update `finalize_clean_shutdown_marker()` (`L3337-3342`) and `run_startup_integrity_barrier()` (`L2983-3274`) using Retention + Suppression (zero SQLite fence deletion).
- **Verify:** Run `pytest backend/tests/test_htf_batch_recovery_and_dirty_scope.py` (existing `Z26` `R04` & reactivation assertions must pass **unmodified**).

### Slice 4 — Documentation Sync, Full Suite & Governance Gates
- Update `docs/statecharts.md` and `docs/features/README.md` in the same commit as required by `AGENTS.md`.
- Run full applicable backend `pytest` suite + repository static/lint/arch checks (`verify-topstep-app`).
- Obtain mandatory exact-commit 2-pass independent code review and receipt (`codex-room-review`).

---

## 2. Live Verification Gate (Post-Review, Separate Authorization)

1. Restart backend service on port `8001`.
2. Confirm `startup_pending_fences` drops to `0` for `BP6.H27`, `DA6.H27`, `EU6.H27`, `MYM.H27`.
3. Confirm `http://127.0.0.1:8001/` transitions to `Feed: LIVE` and `Scanner: LIVE (7/7)`.
4. Perform a clean shutdown + second boot cycle to verify `clean_shutdown.marker` is written and zero new `Z26` fence rows are generated.
5. Over a 15-minute observation window, record watchdog launch count, `metadata.db-wal` growth rate, `stale_local_bucket` count, and WS `4008` count.

---

## 3. Rollback Strategy

- **Slice 1–3 (Locked Retention + Suppression):** Zero DB schema changes and zero destructive SQLite mutations. A single `git revert` cleanly restores prior behavior with zero data loss.
