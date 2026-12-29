# Targeted Return Packet — Final Review Round 2 Response (`TP-20261229-01`, Candidate v4)

- **Cycle ID:** `TP-20261229-01`
- **Responding To:** `E:\Download\Data Analysis\TP-20261229-01-Lightchart-Final-Design-Review-R2-Candidate-v3.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65` (verified unchanged; zero tracked code edits; v1, v2, and v3 documents preserved untouched)
- **Candidate v4 Package:**
  - Return Packet (this file): `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r2-response-v4.md`
  - Candidate SPEC v4: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v4.md`
  - Candidate PLAN v4: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v4.md`

---

## 1. Exact Resolution of Remaining Round 2 Blockers

### `DR-002` — Closed (`SPEC v4 §3`, `PLAN v4 Slice 2`)
1. **Decoupled from Part A request padding:** Introduced `_supported_1d_publication_not_before_utc(b_s, b_e, *, root_symbol, live_mode)` completely independent of `pad_open_1d_rest_end_ts()`.
   - Supported scope strictly restricted to `live_mode is False` and `root_symbol in _UTC_MIDNIGHT_ELIGIBLE_ROOTS = {"MES", "MNQ", "MYM", "6E", "6B", "6A"}` (`MGC`, `live_mode=True`, and unknown roots return `None` → conservative non-deferrable fallback).
   - Cutoff is `next_globex_open_utc = globex_day_open_utc(b_e) + 86400` (`23:00:00Z` EST / `22:00:00Z` EDT — matching Gate V1's exact exclusive threshold `23:00:00Z` on Dec 24 `DA6.H27` sim, NOT Part A's `01:00:00Z` buffer).
   - At `2026-12-25T00:30:00Z` on Dec 24 (`> 23:00:00Z`), a clean empty response is strictly `"non_deferrable"` (normal watchdog cadence).
2. **UTC-bounded cached watchdog wait:** `degraded_barrier_wait_until_mono` is capped by `now_mono + max(0.0, float((min_ready_utc + 1) - now_utc))` AND `watchdog_degraded_retry` checks `now_utc <= degraded_barrier_wait_until_utc`. A deferral minted at `22:59:59Z` expires at `23:00:01Z` (never outliving the cutoff by 59s), and expired `"publication_pending"` bucket entries (`eff_now > entry.not_before_utc`) are immediately evicted before skip checks.
3. **Direct-component preselection uncovered-member check (`live_feed_service.py:12913-12919`):** Skipping a component is deferrable **only if every** member in `comp_buckets` has an active `"publication_pending"` entry with `eff_now <= not_before_utc` and `work_rev == pass_start_work_rev`; any uncovered ready member sets `has_actionable_non_cooldown_work = True`.
4. **Shared map migration:** Explicitly migrates all readers and writers of `derived_15m_barrier_cooldowns` across both intraday (`L11924–12332`) and daily (`L12754–13329`) lanes to `BarrierCooldownEntry(expires_mono, reason, not_before_utc, work_rev)`.

### `DR-003` — Closed (`SPEC v4 §4`, `PLAN v4 Slice 3`)
1. **Source-confirmed active-only selection (`rest_client.py:105-123`):** `_resolve_scanner_contracts_map` (`live_feed_service.py:3579-3605`) stages `staged_auth_fronts` **only** when `matched.get("activeContract") is True` and `parse_canonical_topstepx_contract(cid)` matches `canonical_root` — strictly rejecting the inactive-singleton fallback (`rest_client.py:118-119`).
2. **Committed publication & fail-closed invalidation lifecycle:** `_resolve_scanner_contracts_map` mutates zero instance state. `_authoritative_front_contracts` is updated **only** inside `async with self._hub_lifecycle_lock:` at both scanner commit points (`L3637-3665`, `L4133-4155`) after generation, running/stopping, enabled, and auth-mode checks. Any symbol that fails refresh, returns an inactive singleton, or is missing/ambiguous is **popped (invalidated)** from `_authoritative_front_contracts` for that mode (while live subscription fallback remains decoupled). Mode changes, scanner disable, auth disconnect, and `stop()` clear affected entries.
3. **Exact post-expiry `omitted_tail` cap predicate (`live_feed_service.py:3181-3267`):** Explicitly requires `key.provider == "topstepx"`, `not journal_unreadable`, normalized `(contract_id, live_mode)` not in `tracked_pairs`, normalized `(provider, live_mode, contract_id)` not in `journal_stream_scopes`, and `is_contract_definitely_expired(key.contract_id, startup_now)`. Applied solely inside the `omitted_spans` calculation before open-session/range checks, promising zero redundant post-terminal **`omitted_tail`** additions only.
4. **Canonical IDs in tests:** Updated PLAN Slice 3 test labels to full canonical IDs (`CON.F.US.MES.Z26`, `CON.F.US.EU6.H27`).

### Unchanged Closed Tracks
- `DR-001` (shared session-anchored `pad_open_1d_rest_end_ts`), `DR-004` (existing-row retention, durable deletion excluded), and `DR-NEW-001` (first-time historical protection) remain intact without redesign.

---

## 2. Complete Document List for Reviewer Verification (Full Paths)

1. **R2 Response & Closure Packet (v4 — this file):**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r2-response-v4.md`
2. **Candidate SPEC v4:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v4.md`
3. **Candidate Implementation PLAN v4:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v4.md`

---

## 3. Readiness Status
- **Status:** **`READY_FOR_FINAL_REVIEW`** (Final Round 3)
- Zero tracked code modifications; ready for Independent Reviewer sign-off on Candidate v4.
