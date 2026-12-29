# CANDIDATE REVISION v5 (Final Focused Review — DR-002 & DR-003 Only) — Implementation PLAN

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v5; preserves original `implementation_plan.md` and v2–v4 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Aligned With:** `docs/features/10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v5.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`

---

## 0. Pre-Implementation Gates

1. **Owner Decision (`DR-004`) — LOCKED (`2026-12-29`):** Retention + Suppression approved; durable deletion excluded.
2. **Gate V1 (`DR-001`) — PASSED (`2026-12-29`):** Redacted historical probe on `CON.F.US.DA6.H27` (`live=False`, `2026-12-24`, `1d`, `includePartialBar=False`) verified request-end threshold (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`).
3. **Owner-Authorized Focused Final Review (DR-002 & DR-003 only) — PENDING:** Close `DR-002` and `DR-003` on Candidate v5 before code edits.

---

## 1. Implementation Sequence

### Slice 1 — Session-Anchored `1d` REST Padding (`DR-001` — Settled)
- **Files:** `backend/app/engine/session_calendar.py`, `backend/tests/test_daily_alignment_and_orphan_repair.py`
- **RED → GREEN:** All 9 early-close holidays (EST/EDT + `MGC`), admissibility table, non-session-close `02:00Z`, multiday spans, and real pagination/normalization/adjacent-bar-filtering Dec 24 fixture.
- **Gate:** `pytest backend/tests/test_daily_alignment_and_orphan_repair.py backend/tests/test_1d_omitted_tail_rest_recovery.py`.

### Slice 2 — Conservative, UTC-Bounded Watchdog Cooldown Deferral (`DR-002`)
- **Files:** `backend/app/services/live_feed_service.py`, dedicated watchdog deferral tests
- **RED:** Fake-clock tests covering:
  - Verified scope (`CON.F.US.DA6.H27`, `live_mode=False`, EST early-close `2026-12-24`): clean empty at `20:00Z` deferred on Pass 1 & Pass 2; clean empty at `00:30Z` (`> 23:00:00Z`) NOT deferred,
  - Unsupported sim roots (`CON.F.US.MES.H27`, `MNQ`, `MYM`, `6B`, `6E`, `MGC`), `live_mode=True`, EDT early-close, and ordinary sessions → strictly `"non_deferrable"` (normal `15s` cadence),
  - Cutoff edge under default `15s` cadence: demotion at `22:59:59Z` → extra deferral ends at `23:00:01Z` (no 59s overhang), normal `15s` degraded gate dispatches at `23:00:14Z`, bucket cooldown evicted when that pass runs,
  - Repeat direct-component pass with uncovered ready member NOT deferred; unattempted component member on fetch path, older-only/adjacent-only response, timeout/write-failure, coalesced in-flight gap (`work_revision`), reconnect, generation change, real HTTP `429`, and `per_contract_recovery_enabled=False` global fallback,
  - Separate counts for watchdog launches, bucket REST attempts, and paired repairs.
- **GREEN:**
  - Migrate all `derived_15m_barrier_cooldowns` readers/writers (`L11924–12332`, `L12754–13329`) to `BarrierCooldownEntry(expires_mono, reason, not_before_utc, work_rev)`.
  - Implement `_supported_1d_publication_not_before_utc()` strictly limited to `_VERIFIED_1D_EARLY_CLOSE_NOT_BEFORE_SCOPES` (initially `("6A", False, EST early-close)` only; `None` everywhere else).
  - Add UTC-bounded extra deferral (`degraded_barrier_wait_until_mono` + `degraded_barrier_wait_until_utc`) preserving existing `15s` degraded-elapsed and shared 429 gates; evict expired `"publication_pending"` entries before skip checks; enforce all-members-covered check on direct-component skip (`L12913-12919`).
- **Gate:** Targeted recovery/watchdog `pytest` suite green.

### Slice 3 — Active-Only Selection, Shutdown Authority Handoff & Scoped Post-Expiry Cap (`DR-003`, `DR-004`, `DR-NEW-001`)
- **Files:** `backend/app/engine/instruments.py`, `backend/app/services/live_feed_service.py`, `backend/tests/test_htf_batch_recovery_and_dirty_scope.py`
- **RED:** Add tests using full canonical IDs (`CON.F.US.MES.Z26`, `CON.F.US.MES.H27`, `CON.F.US.EU6.H27`, rejecting `BAD.MES.Z26`):
  - **Actual `main.py` lifespan shutdown:** `stop(write_clean_marker=False)` → `executor_arbiter.shutdown()` (`QUIESCED_CLEAN`) → `finalize_clean_shutdown_marker()` with pre-expiry `CON.F.US.MES.Z26` and committed active `CON.F.US.MES.H27` → marker written → reboot #2 sees `marker_valid=True` (`0` new rows), `Z26` fences retained, `R04` refuses `Z26`,
  - **Inline `stop(write_clean_marker=True)`:** writes marker and clears `_shutdown_authoritative_fronts` afterward,
  - **Negative shutdown & authority cases:** failed executor drain (no marker); lost authority before `stop()` (failed refresh, inactive singleton `activeContract=False`, auth logout, mode change → empty snapshot → `Z26` vetoes marker); abandoned async resolution (generation/stop mismatch → never commits),
  - Non-TopstepX provider with `CON.F.US.MES.Z26` text NOT capped; first-time historical protection fixture (`DR-NEW-001`); post-Jan 1 dirty boot (`0` post-terminal `omitted_tail` rows); existing `test_htf_batch_recovery_and_dirty_scope.py` unmodified.
- **GREEN:**
  - Add `parse_canonical_topstepx_contract`, `contract_terminal_horizon_utc`, `is_contract_definitely_expired` in `instruments.py`.
  - Stage `staged_auth_fronts` in `_resolve_scanner_contracts_map` requiring `matched.get("activeContract") is True`; commit & fail-closed invalidate `_authoritative_front_contracts` under `_hub_lifecycle_lock` at both commit points (`L3637-3665`, `L4133-4155`) and on mode/disable/logout transitions.
  - Implement immutable `_shutdown_authoritative_fronts` (`MappingProxyType`, bound to `self._boot_id`) captured inside `stop()` after freezing scanner generation (and clearing live `_authoritative_front_contracts`), consumed and cleared in `finalize_clean_shutdown_marker()` (`finally`), and cleared at `start()`.
  - Apply strictly scoped post-expiry `omitted_tail` cap in `run_startup_integrity_barrier()` (`L3181-3267`). Zero SQLite deletion.
- **Gate:** `pytest backend/tests/test_htf_batch_recovery_and_dirty_scope.py`.

### Slice 4 — Documentation Sync, Full Suite & Governance Gates
- Update `docs/statecharts.md` and `docs/features/README.md` in the implementation commit.
- Run full applicable backend `pytest` suite + `verify-topstep-app`.
- Complete exact-commit 2-pass independent code review (`codex-room-review`) and receipt.

---

## 2. Live Verification Gate (Post-Review, Separate Authorization)

1. Restart backend on port `8001`.
2. Verify `startup_pending_fences` drops to `0` for `CON.F.US.BP6.H27`, `CON.F.US.DA6.H27`, `CON.F.US.EU6.H27`, `CON.F.US.MYM.H27`; record exact retained `Z26` counts by `reason`.
3. Verify `http://127.0.0.1:8001/` transitions to `Feed: LIVE` and `Scanner: LIVE (7/7)`.
4. Verify orderly shutdown (`main.py` lifespan) writes `clean_shutdown.marker`, orderly reboot #2 adds `0` new `Z26` rows, and `R04` on retired `Z26` remains fail-closed.
5. Over a separate 15-minute window, record watchdog launch rate, `metadata.db-wal` growth rate, `stale_local_bucket` count, and WS `4008` count.

---

## 3. Rollback Strategy

Zero DB schema migrations and zero destructive SQLite mutations across Slices 1–4. A single `git revert` restores prior behavior losslessly.
