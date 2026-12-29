# CANDIDATE REVISION v6 (Final Narrowed Scope — DR-002 Deferred, DR-003 Stop-Completion Receipt Added) — Implementation PLAN

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v6; preserves original `implementation_plan.md` and v2–v5 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Aligned With:** `docs/features/10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v6.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`

---

## 0. Pre-Implementation Gates

1. **Owner Scope Decisions (`2026-12-29` — LOCKED):**
   - `DR-004`: Retention + Suppression approved; durable deletion excluded.
   - `DR-002`: Watchdog cooldown deferral **explicitly deferred** to a future cycle (zero watchdog/cooldown edits in this cycle).
   - Follow-up UI/alert diagnostics (`Retry Recovery` button + stuck-degraded Telegram alert) tracked as a separate post-fix cycle.
2. **Gate V1 (`DR-001`) — PASSED (`2026-12-29`):** Redacted historical probe on `CON.F.US.DA6.H27` (`live=False`, `2026-12-24`, `1d`, `includePartialBar=False`) verified request-end threshold (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`).
3. **Final Design Sign-Off — PENDING:** Confirm `DR-002` deferral and `DR-003` stop-completion receipt on Candidate v6 prior to code edits.

---

## 1. Implementation Sequence (3 Focused Slices)

### Slice 1 — Session-Anchored `1d` REST Padding (`DR-001` — Settled)
- **Files:** `backend/app/engine/session_calendar.py`, `backend/tests/test_daily_alignment_and_orphan_repair.py`
- **RED → GREEN:** All 9 early-close holidays (EST/EDT + `MGC`), admissibility table, non-session-close `02:00Z`, multiday spans, and real pagination/normalization/adjacent-bar-filtering Dec 24 fixture.
- **Gate:** `pytest backend/tests/test_daily_alignment_and_orphan_repair.py backend/tests/test_1d_omitted_tail_rest_recovery.py`.

### Slice 2 — Active-Only Selection, Fail-Closed Stop-Completion Receipt & Scoped Post-Expiry Cap (`DR-003`, `DR-004`, `DR-NEW-001`)
- **Files:** `backend/app/engine/instruments.py`, `backend/app/services/live_feed_service.py`, `backend/app/main.py`, `backend/tests/test_htf_batch_recovery_and_dirty_scope.py`
- **RED:** Add tests using full canonical IDs (`CON.F.US.MES.Z26`, `CON.F.US.MES.H27`, `CON.F.US.EU6.H27`, rejecting `BAD.MES.Z26`):
  - **Cancelled/timed-out feed stop + `QUIESCED_CLEAN` executor drain (`DR-003`):** Pause `stop()` on an async seam after local capture, force timeout/cancellation in `main.py:398–409` while executor reports `QUIESCED_CLEAN` and queue/journal guards are clean → assert **0 marker writes** and `_shutdown_authority_receipt is None`,
  - **Clean `main.py` lifespan shutdown:** `stop(write_clean_marker=False)` completes + `QUIESCED_CLEAN` → `finalize_clean_shutdown_marker()` writes `clean_shutdown.marker` with pre-expiry `CON.F.US.MES.Z26` and committed active `CON.F.US.MES.H27` → reboot #2 sees `marker_valid=True` (`0` new rows), `Z26` fences retained, `R04` refuses `Z26`,
  - **Inline `stop(write_clean_marker=True)`:** writes marker and clears receipt on completion; leaves receipt `None` and writes no marker on teardown exception,
  - **Negative authority & scope cases:** failed executor drain, inactive singleton (`activeContract=False`), abandoned async resolution, lost authority before `stop()` (failed refresh / logout / mode change), non-TopstepX provider with `CON.F.US.MES.Z26` text NOT capped, first-time historical protection fixture (`DR-NEW-001`), post-Jan 1 dirty boot (`0` post-terminal `omitted_tail` rows), and existing `test_htf_batch_recovery_and_dirty_scope.py` unmodified.
- **GREEN:**
  - Add `parse_canonical_topstepx_contract`, `contract_terminal_horizon_utc`, `is_contract_definitely_expired` in `instruments.py`.
  - Stage `staged_auth_fronts` in `_resolve_scanner_contracts_map` requiring `matched.get("activeContract") is True`; commit & fail-closed invalidate `_authoritative_front_contracts` under `_hub_lifecycle_lock` at both commit points (`L3637-3665`, `L4133-4155`) and on mode/disable/logout transitions.
  - Implement `ShutdownAuthorityReceipt(boot_id, stop_seq, stop_completed, fronts)` published **only after** `stop()` teardown succeeds (cleared on `BaseException`, in `finalize_clean_shutdown_marker()` `finally`, in `discard_shutdown_authority_receipt()`, and in `start()`).
  - Gate `main.py:421` on `live_stop_completed and drain_res.status == "QUIESCED_CLEAN"` (calling `discard_shutdown_authority_receipt()` otherwise).
  - Apply strictly scoped post-expiry `omitted_tail` cap in `run_startup_integrity_barrier()` (`L3181-3267`). Zero SQLite deletion.
- **Gate:** `pytest backend/tests/test_htf_batch_recovery_and_dirty_scope.py`.

### Slice 3 — Documentation Sync, Full Suite & Governance Gates
- Update `docs/statecharts.md` and `docs/features/README.md` in the implementation commit.
- Run full applicable backend `pytest` suite + `verify-topstep-app`.
- Complete exact-commit 2-pass independent code review (`codex-room-review`) and receipt.

---

## 2. Live Verification Gate (Post-Review, Separate Authorization)

1. Restart backend on port `8001`.
2. Verify `startup_pending_fences` drops to `0` for `CON.F.US.BP6.H27`, `CON.F.US.DA6.H27`, `CON.F.US.EU6.H27`, `CON.F.US.MYM.H27`; record exact retained `Z26` counts by `reason`.
3. Verify `http://127.0.0.1:8001/` transitions to `Feed: LIVE` and `Scanner: LIVE (7/7)`.
4. Verify orderly shutdown (`main.py` lifespan) writes `clean_shutdown.marker`, orderly reboot #2 adds `0` new `Z26` rows, and `R04` on retired `Z26` remains fail-closed.
5. Over a separate 15-minute window, record WAL growth rate, `stale_local_bucket` count, and WS `4008` count.

---

## 3. Rollback Strategy

Zero DB schema migrations, zero destructive SQLite mutations, and zero watchdog changes. A single `git revert` restores prior behavior losslessly.
