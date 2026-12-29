# CANDIDATE REVISION v4 (Final Review Round 3) — Implementation PLAN

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v4; preserves original `implementation_plan.md`, v2, and v3 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Aligned With:** `docs/features/10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v4.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`

---

## 0. Pre-Implementation Gates

1. **Owner Decision (`DR-004`) — LOCKED (`2026-12-29`):** Retention + Suppression approved; durable deletion of existing `startup_pending_fences` rows is excluded.
2. **Gate V1 (`DR-001`) — PASSED (`2026-12-29`):** Redacted read-only probe on `CON.F.US.DA6.H27` (`live=False`, `2026-12-24`, `1d`, `includePartialBar=False`) verified historical request-end threshold (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`).
3. **Independent Reviewer Final Gate (Round 3) — PENDING:** Close `DR-002` and `DR-003` on Candidate v4 before starting implementation.

---

## 1. Implementation Sequence

### Slice 1 — Session-Anchored `1d` REST Padding (`DR-001`)
- **Files:** `backend/app/engine/session_calendar.py`, `backend/tests/test_daily_alignment_and_orphan_repair.py`
- **RED:** Failing tests for all 9 CME early-close holidays (EST/EDT + `MGC`), full admissibility table, non-session-close open-day `02:00Z` (`max(span_e, min(eff_now, span_e + 4 * 3600))`), multiday spans, and real pagination/normalization/adjacent-bar-filtering Dec 24 fixture.
- **GREEN:** Update `pad_open_1d_rest_end_ts()` (`session_calendar.py:428-439`) to anchor `next_utc_midnight + 3600` strictly to the latest open session in `[span_s, span_e)` with `close_utc <= span_e`.
- **Gate:** `pytest backend/tests/test_daily_alignment_and_orphan_repair.py backend/tests/test_1d_omitted_tail_rest_recovery.py`.

### Slice 2 — Decoupled, UTC-Bounded Watchdog Cooldown Deferral (`DR-002`)
- **Files:** `backend/app/services/live_feed_service.py`, dedicated watchdog deferral tests
- **RED:** Fake-clock tests covering every row of SPEC v4 §3.3:
  - Clean empty pre-cutoff (`20:00Z` on Dec 24 `CON.F.US.DA6.H27` sim) deferred on Pass 1 & Pass 2,
  - Clean empty at `00:30Z` on Dec 24 (`> 23:00:00Z`, despite `01:00Z` Part A padding target) NOT deferred,
  - Unsupported mode/root (`MGC`, `live_mode=True`) at `20:00Z` NOT deferred,
  - Wait set at `22:59:59Z` (1s before `23:00:00Z`) expires at `23:00:01Z` (UTC-bounded; bucket evicted & retried immediately),
  - Repeat direct-component pass with uncovered ready member NOT deferred,
  - Direct component with unattempted member on fetch path, older-only / adjacent-only nonempty response, carried timeout/write-failure deadline, budget-exhausted bucket, coalesced in-flight gap (`work_revision`), reconnect, generation change, stranded batch target, real HTTP `429`, and `per_contract_recovery_enabled=False` global fallback,
  - Separate assertions for watchdog launches, bucket REST attempts, and paired repairs.
- **GREEN:**
  - Migrate all readers/writers of `derived_15m_barrier_cooldowns` (intraday `L11924–12332` and daily `L12754–13329`) to `BarrierCooldownEntry(expires_mono, reason, not_before_utc, work_rev)`.
  - Implement `_supported_1d_publication_not_before_utc(b_s, b_e, *, root_symbol, live_mode)` decoupled from `pad_open_1d_rest_end_ts`.
  - Add UTC-bounded wait (`degraded_barrier_wait_until_mono` capped by `(min_ready_utc + 1) - now_utc` + `degraded_barrier_wait_until_utc`) and `work_revision` / `gen_pair` invalidation across single, scoped, batch, exception, reconnect, and takeover paths.
  - Evict expired `"publication_pending"` entries (`eff_now > not_before_utc`) before direct-component and finite-bucket skip checks; enforce all-members-covered check on direct-component skip (`L12913-12919`).
- **Gate:** Targeted recovery/watchdog `pytest` suite green.

### Slice 3 — Active-Only Authoritative Selection, Committed Lifecycle & Scoped Post-Expiry Cap (`DR-003`, `DR-004`, `DR-NEW-001`)
- **Files:** `backend/app/engine/instruments.py`, `backend/app/services/live_feed_service.py`, `backend/tests/test_htf_batch_recovery_and_dirty_scope.py`
- **RED:** Add tests using full canonical IDs (`CON.F.US.MES.Z26`, `CON.F.US.EU6.H27`, rejecting `BAD.MES.Z26`):
  - Inactive singleton (`activeContract=False` from `resolve_contract`) rejected from `_authoritative_front_contracts` and cannot waive `clean_shutdown.marker` veto,
  - Fresh resolution abandoned by generation/stop/mode change does not publish authority,
  - Previously valid selection followed by failed/inactive refresh invalidates authority (fail-closed),
  - Non-TopstepX provider with `CON.F.US.MES.Z26` text is NOT capped by the post-expiry `omitted_tail` rule,
  - First-time historical protection fixture (`DR-NEW-001`): retired `CON.F.US.MES.Z26` with no prior fence and pre-terminal deficit writes fence → `R04` refuses and same-mode reactivation activates dirty startup even after clean marker,
  - Dec 29 dirty boot → active `CON.F.US.MES.H27` resolution → clean shutdown marker → orderly reboot #2 (`0` new rows); Dec 29 repeated dirty boot (conservative); post-Jan 1 dirty boot (`0` post-terminal `omitted_tail` rows),
  - Existing `test_htf_batch_recovery_and_dirty_scope.py` passes **unmodified**.
- **GREEN:**
  - Add `parse_canonical_topstepx_contract`, `contract_terminal_horizon_utc`, `is_contract_definitely_expired` in `instruments.py`.
  - Stage `staged_auth_fronts` in `_resolve_scanner_contracts_map` requiring `matched.get("activeContract") is True`; commit and fail-closed invalidate `_authoritative_front_contracts` strictly under `_hub_lifecycle_lock` at both commit points (`L3637-3665`, `L4133-4155`) and on mode/disable/disconnect/stop transitions.
  - Scope `run_startup_integrity_barrier()` `omitted_tail` cap strictly to `key.provider == "topstepx"`, `not journal_unreadable`, normalized `(contract_id, live_mode)` not in `tracked_pairs`, normalized `(provider, live_mode, contract_id)` not in `journal_stream_scopes`, and `is_contract_definitely_expired(key.contract_id, startup_now)`. Zero SQLite deletion.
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
4. Verify orderly shutdown writes `clean_shutdown.marker`, orderly reboot #2 adds `0` new `Z26` rows, and `R04` on retired `Z26` remains fail-closed.
5. Over a separate 15-minute window, record watchdog launch rate, `metadata.db-wal` growth rate, `stale_local_bucket` count, and WS `4008` count.

---

## 3. Rollback Strategy

Zero DB schema migrations and zero destructive SQLite mutations across Slices 1–4. A single `git revert` restores prior behavior losslessly.
