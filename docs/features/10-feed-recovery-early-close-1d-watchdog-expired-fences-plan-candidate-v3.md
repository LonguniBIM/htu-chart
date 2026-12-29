# CANDIDATE REVISION v3 (Final Review Round 2) — Implementation PLAN

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v3; preserves original `implementation_plan.md` and v2 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Aligned With:** `docs/features/10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v3.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`

---

## 0. Pre-Implementation Gates

1. **Owner Decision (`DR-004`) — LOCKED (`2026-12-29`):** Retention + Suppression approved; durable deletion of existing `startup_pending_fences` rows is excluded from this cycle.
2. **Gate V1 (`DR-001`) — PASSED (`2026-12-29`):** Redacted read-only probe on `CON.F.US.DA6.H27` (`live=False`, `2026-12-24`, `1d`, `includePartialBar=False`) verified historical request-end threshold (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`).
3. **Independent Reviewer Final Gate (Round 2) — PENDING:** Close `DR-002`, `DR-003`, and `DR-NEW-001` on Candidate v3 before starting implementation.

---

## 1. Implementation Sequence

### Slice 1 — Session-Anchored `1d` REST Padding (`DR-001`)
- **Files:** `backend/app/engine/session_calendar.py`, `backend/tests/test_daily_alignment_and_orphan_repair.py`
- **RED:** Add failing tests for all 9 CME early-close holidays (EST/EDT + `MGC`), full admissibility table (`< span_e`, `span_e..T`, `>= T`), non-session-close open-day `02:00Z` (`max(span_e, min(eff_now, span_e + 4h))`), multiday spans, and real pagination/normalization/adjacent-bar-filtering Dec 24 fixture.
- **GREEN:** Update `pad_open_1d_rest_end_ts()` (`session_calendar.py:428-439`) to anchor `session_midnight_plus_buffer` strictly to the latest open session in `[span_s, span_e)` with `close_utc <= span_e`.
- **Gate:** `pytest backend/tests/test_daily_alignment_and_orphan_repair.py backend/tests/test_1d_omitted_tail_rest_recovery.py`.

### Slice 2 — Reason-Preserving Watchdog Cooldown Deferral (`DR-002`)
- **Files:** `backend/app/services/live_feed_service.py`, dedicated watchdog deferral tests
- **RED:** Add fake-clock tests covering every row of the SPEC §3.3 Cross-Pass Truth Table:
  - True pre-cutoff empty response (`len(raw_bars)==0`, `eff_now < target_end`) deferred on Pass 1 and carried through Pass 2,
  - Empty response post-cutoff (`eff_now >= target_end`) NOT deferred,
  - Older-only / adjacent-only nonempty response NOT deferred,
  - Direct intent component with unattempted ready member NOT deferred,
  - Carried timeout / non-429 transport / truncation / validation / certified write failure NOT deferred on Pass 1 or Pass 2,
  - Fresh and coalesced intraday gap arriving via normal ingestion during `await` invalidates deferral via `work_revision`,
  - Generation change, reconnect, stranded batch target, real HTTP `429` (shared breaker), healthy contracts unaffected, and `per_contract_recovery_enabled=False` global fallback unchanged,
  - Separate counts for watchdog launches, REST attempts, and paired repairs.
- **GREEN:**
  - Introduce `BarrierCooldownEntry(expires_mono, reason, expected_ready_utc)` in `derived_15m_barrier_cooldowns`.
  - Add `work_revision`, `degraded_barrier_wait_until_mono`, `degraded_barrier_wait_work_rev`, `degraded_barrier_wait_gen_pair` to `ContractFeedRuntime`.
  - Split `_fetch_1d_bucket()` into structured outcome distinguishing genuinely empty pre-cutoff `"publication_pending"` from `"error"` / `"non_deferrable"`.
  - Enforce direct-component unattempted-member check (`L13121-13156`), cross-pass reason preservation (`L12980`), single/scoped/batch finalization, exception/reconnect/takeover clearing, and `watchdog_degraded_retry` gating (`L16964-16985`).
- **Gate:** Targeted recovery/watchdog `pytest` suite green.

### Slice 3 — Strict Grammar, Authoritative Front Selection & Terminal-Horizon Capping (`DR-003`, `DR-004`, `DR-NEW-001`)
- **Files:** `backend/app/engine/instruments.py`, `backend/app/services/live_feed_service.py`, `backend/tests/test_htf_batch_recovery_and_dirty_scope.py`
- **RED:** Add tests covering:
  - Strict `parse_canonical_topstepx_contract()` (accepting `MES.Z26`, `EU6/BP6/DA6`, rejecting `BAD.MES.Z26` and malformed IDs),
  - `_authoritative_front_contracts` populated only by fresh non-error `_resolve_scanner_contracts_map` resolutions (excluding stale error fallbacks, manual `_explicit_contracts`, `_ws_contracts`, `meta_rows`, cross-mode),
  - Full lifespan trajectories: Dec 29 dirty boot #1 → auth/fresh scanner resolution → clean shutdown marker → orderly reboot #2 (0 new `Z26` rows); Dec 29 repeated dirty boot (conservative); post-Jan 1 dirty boot #1 & #2 (0 post-delivery rows),
  - **First-time historical protection fixture (`DR-NEW-001`):** retired dataset with no prior fence and a pre-retirement deficit (`wm_end < terminal_utc`, or `unknown_floor`/`partial_parquet`) → dirty boot writes fence → `R04` (`context_service.py`) refuses evaluation and same-mode reactivation activates dirty startup even after a clean process marker,
  - Existing `test_htf_batch_recovery_and_dirty_scope.py` unmodified.
- **GREEN:**
  - Add `parse_canonical_topstepx_contract`, `contract_terminal_horizon_utc`, `is_contract_definitely_expired` in `instruments.py`.
  - Track `_authoritative_front_contracts` in `_resolve_scanner_contracts_map` (fresh successes only).
  - Add `_is_stream_provably_retired(...)` used by `finalize_clean_shutdown_marker()` (`L3337-3342`).
  - Cap ONLY `omitted_tail` upper bound to `min(expected_horizon, terminal_utc)` in `run_startup_integrity_barrier()` (`L2983-3274`) for definitely-expired untracked streams with no journal intent; never suppress `unknown_floor`, `partial_parquet`, `dirty_startup_horizon_verify`, or pre-retirement `omitted_tail`.
  - Zero SQLite fence deletion.
- **Gate:** `pytest backend/tests/test_htf_batch_recovery_and_dirty_scope.py` (existing + new tests green).

### Slice 4 — Documentation Sync, Full Suite & Repository Governance Gates
- Update `docs/statecharts.md` and `docs/features/README.md` in the implementation commit.
- Run full applicable backend `pytest` suite + `verify-topstep-app` checks.
- Complete mandatory exact-commit 2-pass independent code review (`codex-room-review`) and receipt.

---

## 2. Live Verification Gate (Post-Review, Separate Authorization)

1. Restart backend on port `8001`.
2. Verify `startup_pending_fences` drops to `0` for `BP6.H27`, `DA6.H27`, `EU6.H27`, `MYM.H27`; record exact retained `Z26` counts by `reason`.
3. Verify `http://127.0.0.1:8001/` transitions to `Feed: LIVE` and `Scanner: LIVE (7/7)`.
4. Verify orderly shutdown writes `clean_shutdown.marker` and orderly reboot #2 adds `0` new `Z26` rows while `R04` on retired `Z26` remains fail-closed.
5. Over a separate 15-minute observation window, record watchdog launch rate, `metadata.db-wal` growth rate, `stale_local_bucket` count, and WS `4008` count.

---

## 3. Rollback Strategy

Zero DB schema migrations and zero destructive SQLite mutations across Slices 1–4. A single `git revert` restores prior behavior losslessly.
