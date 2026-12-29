# Feature / Fix Spec 10: Feed Recovery Stability — Early-Close `1d` Padding, Watchdog Cooldown Deferral & Expired Contract Fence Pruning

- **Status:** Proposed — Ready for Independent Review
- **Date:** 2026-12-29
- **Incident Reference:** Live `Feed: RECOVERING` / `Scanner: DEGRADED (3/7)` deadlock observed on `2026-12-28` (`6A/DA6`, `6B/BP6`, `6E/EU6`, `MYM`)
- **Affected Modules:**
  - `backend/app/engine/session_calendar.py`
  - `backend/app/engine/instruments.py`
  - `backend/app/services/live_feed_service.py`
  - `backend/tests/test_daily_alignment_and_orphan_repair.py` (and live feed recovery/startup tests)

---

## 1. Problem Statement & Verified Root Causes

On `2026-12-28`, the terminal (`http://127.0.0.1:8001/`) remained permanently stuck in `Feed: RECOVERING` and `Scanner: DEGRADED (3/7)`. Three healthy contracts (`MES.H27`, `MNQ.H27`, `MGC.G27`) stayed `LIVE`, while four contracts (`DA6.H27`, `BP6.H27`, `EU6.H27`, `MYM.H27`) cycled indefinitely between `RECOVERING` and `DEGRADED`.

Forensic inspection of `topstep-chart-app/data/metadata.db`, `%TEMP%\topstep-chart-backend\stderr.log`, and backend source code confirmed **three coupled defects**:

### Defect 1 (Primary): `pad_open_1d_rest_end_ts` (+4h) fails to cross `00:00 UTC` on CME early-close holidays
- `pad_open_1d_rest_end_ts()` (`backend/app/engine/session_calendar.py#L428-L439`) pads open `1d` REST requests with `span_e + 4 * 3600`.
- On normal days (`17:00 ET` = `22:00 UTC` EST / `21:00 UTC` EDT), `+4h` yields `02:00 UTC` / `01:00 UTC` next day, crossing TopstepX's `00:00 UTC` daily bar close boundary.
- On Christmas Eve (`2026-12-24`), `_cme_holidays_for_year()` (`session_calendar.py#L206-L278`) sets early close at `13:15 ET` (`18:15 UTC`) for non-metals and `13:45 ET` (`18:45 UTC`) for metals (`MGC`).
- `18:15 UTC + 4h = 2026-12-24 22:15:00 UTC` — **1h45m short of `2026-12-25 00:00:00 UTC`**. TopstepX `/api/History/retrieveBars` (`includePartialBar=False`) returns `0` bars (`provider_gap=True`).
- **Scope:** All **9 CME early-close holidays** (non-metals `17:00–18:15 UTC` and metals `MGC` `18:30–19:30 UTC`) fail `+4h` padding.
- **Live DB state:** `BP6.H27`, `DA6.H27`, `EU6.H27`, `MYM.H27` each hold an unhealable `1d` row `[2026-12-23 23:00:00 → 2026-12-24 18:15:00]` in `startup_pending_fences`, blocking `_can_release_contract_to_live()` (`live_feed_service.py#L3409-L3421`) and locking `write_owner_mode = "RECOVERY_OWNED"`.

### Defect 2 (Amplifier): `watchdog_degraded_retry` ignores 60s barrier cooldowns
- When `_fetch_1d_bucket()` (`live_feed_service.py#L13020-L13062`) returns `None`, recovery records a `60s` cooldown in `c_state.derived_15m_barrier_cooldowns` (`L13277-L13279`) and marks `any_remaining_barriers = True`.
- Every `15.0s`, `watchdog_degraded_retry` (`L16964-L16985`) ignores `derived_15m_barrier_cooldowns` and re-launches `_launch_degraded_batch_recovery()`.
- **Cascading impact:** `metadata.db-wal` swelled to **113.5 MB** (`coverage_fence_log > 40,600` rows), event-loop/DB contention delayed live ticks past `late_tick_grace_sec = 2s` triggering `stale_local_bucket` / `CORRUPTED` cascades even on healthy `MES`/`MNQ`, and WebSocket clients repeatedly hit `WebSocketDisconnect(4008, 'resync_required: queue overflow')`.

### Defect 3 (Independent Bug): Expired `Z26` fences permanently prevent `clean_shutdown.marker`
- `startup_pending_fences` accumulated **942 rows** (314 each) for expired contracts `MES.Z26`, `MNQ.Z26`, `MYM.Z26`.
- `_refresh_dirty_startup_active()` (`live_feed_service.py#L2753-L2783`) scopes fence checks to `tracked_pairs` (`self._contracts`), but `finalize_clean_shutdown_marker()` (`L3337-L3342`) scans **all** rows in `startup_pending_fences` unfiltered.
- Because expired `Z26` contracts are never subscribed/healed, `clean_shutdown.marker` can never be written on shutdown; every restart enters `run_startup_integrity_barrier()` (`L2983-L3274`) dirty and appends fresh `omitted_tail` fences up to `startup_now` indefinitely.

---

## 2. Locked Product Decisions

1. **Auto-prune expired/rolled-over `startup_pending_fences` on startup:** `run_startup_integrity_barrier()` will automatically prune stale `startup_pending_fences` for expired or superseded (rolled-over) untracked contracts that have no active `journal_close_intent`. Historical `coverage_intervals`, `watermarks`, and Parquet bars remain untouched so Backtest and Replay continue working without data loss.
2. **Post-implementation live restart & verification:** After implementation and `pytest` pass, restart the live backend on port `8001` and verify `BP6.H27`, `DA6.H27`, `EU6.H27`, `MYM.H27` self-heal Dec 24 `1d` and transition to `Feed: LIVE`, `Scanner: LIVE (7/7)`.

---

## 3. Technical Design

### 3.1. `pad_open_1d_rest_end_ts` — Guarantee Crossing `00:00 UTC` on All Early-Close Holidays

**File:** `backend/app/engine/session_calendar.py` (`L428-L439`)

```python
def pad_open_1d_rest_end_ts(
    tf: str,
    span_s: int,
    span_e: int,
    eff_now: int,
    *,
    root_symbol: str | None = None,
) -> int:
    """Pad 1d REST end_ts past both +4h and next UTC midnight (+1h), clamped to eff_now."""
    if tf == "1d" and has_open_session_in_range(span_s, span_e, root_symbol=root_symbol):
        next_utc_midnight_plus_1h = ((span_e - 1) // 86400 + 1) * 86400 + 3600
        target_end = max(span_e + 4 * 3600, next_utc_midnight_plus_1h)
        return max(span_e, min(eff_now, target_end))
    return span_e
```

**Properties:**
- **Exact backward compatibility on normal days:** EST (`22:00Z` → `02:00Z`), EDT (`21:00Z` → `01:00Z`), matching `test_followup_f1_pad_helper_boundaries` identically.
- **All 9 CME early-close holidays (future years included):** Non-metals (`17:00Z`/`18:00Z`/`18:15Z`) and metals `MGC` (`18:30Z`–`19:30Z`) all pad to `01:00Z` next UTC day once `eff_now >= 01:00Z`, crossing TopstepX's `00:00 UTC` daily close boundary.
- **Closed spans unchanged:** Maintenance breaks, weekends, full-close holidays, empty spans, and non-`1d` timeframes return `span_e`.
- **Single-point fix for all 5 call sites:** `history_service.py#L556`, `live_feed_service.py#L7173, L7230, L10848, L13021`.

### 3.2. `watchdog_degraded_retry` — Cooldown-Aware Deferral

**File:** `backend/app/services/live_feed_service.py`

1. Add `degraded_barrier_wait_until_mono: float | None = None` to `ContractFeedRuntime`.
2. When per-contract or batch recovery concludes with `c_state.state == "DEGRADED"`:
   - Collect active cooldowns: `[exp for exp in c_state.derived_15m_barrier_cooldowns.values() if exp > now_mono]`.
   - If `c_state` has no unhealed `affected_intervals` / `unhealed_gap_starts` outside active barrier cooldowns, no transient transport/rate-limit failure, and `active_cooldowns` is non-empty:
     - Set `c_state.degraded_barrier_wait_until_mono = min(active_cooldowns)`.
   - Otherwise set `c_state.degraded_barrier_wait_until_mono = None`.
3. **Immediate wake-up on real incidents:**
   - Clear `c_state.degraded_barrier_wait_until_mono = None` whenever new `affected_intervals` or `unhealed_gap_starts` arrive, on hub reconnect / global recovery, or on transition out of `DEGRADED`.
4. In `watchdog_degraded_retry` (`L16964-L16985`):
   - Skip `c_state` while `c_state.degraded_barrier_wait_until_mono is not None and now_mono < c_state.degraded_barrier_wait_until_mono`.

**Why this matters for future holidays:** During the afternoon of an early-close holiday (`18:15–23:59 UTC`, before `eff_now` crosses `00:00 UTC`), TopstepX cannot yet return a closed `1d` bar. Watchdog deferral prevents 15s WAL/WS storms during those hours while preserving 15s recovery responsiveness for any real disconnect or intraday gap.

### 3.3. Expired & Rolled-Over Contract Fence Scoping & Pruning

**File 1:** `backend/app/engine/instruments.py`
- `parse_contract_expiry_ym(contract_id: str) -> tuple[int, int] | None`: parses CME month code (`F..Z`) + 2-digit year (`YY`) suffix. Unknown formats return `None`.
- `is_contract_definitely_expired(contract_id: str, now_utc: int) -> bool`: returns `True` iff `now_utc >= first_of_next_month_utc(year, month)` (conservative bound so no active contract is ever flagged during its delivery month).
- `is_contract_superseded_by_newer(contract_id: str, active_contract_ids: Collection[str]) -> bool`: returns `True` iff an active contract with the same canonical `root_symbol` has a strictly newer `(year, month)` (e.g., `MES.Z26` superseded by `MES.H27` even in late December).

**File 2:** `backend/app/services/live_feed_service.py`
1. **`finalize_clean_shutdown_marker()` (`L3337-L3342`):**
   - Align with `_refresh_dirty_startup_active()` (`L2760-L2783`): only block writing `clean_shutdown.marker` on `startup_pending_fences` rows whose `(contract_id, live_mode)` is in `tracked_pairs` (or, when `self._contracts` is empty, rows that are not definitely expired).
2. **`run_startup_integrity_barrier()` (`L2983-L3274`):**
   - Identify retired/untracked streams: not in `tracked_pairs`, no active `journal_keys`, and (`is_contract_definitely_expired(cid, startup_now)` or `is_contract_superseded_by_newer(cid, active_cids)`).
   - Skip generating new `omitted_tail`, `unknown_floor`, or `dirty_startup_horizon_verify` fences for retired/untracked streams.
   - Auto-prune existing `startup_pending_fences` rows for those retired/untracked streams (leaving `coverage_intervals`, `watermarks`, and Parquet completely untouched).

---

## 4. Invariants & Rollback

- **Read-Only Prop Firm:** Zero order/position endpoints touched.
- **Replay & Backtest (`F08`):** Full historical Parquet and `coverage_intervals` for retired contracts (`Z26`, etc.) remain intact.
- **Unexpired Temporarily-Unsubscribed Contracts:** Not pruned; only expired or superseded-by-rollover contracts are pruned.
- **Zero DB Schema Migrations:** Pure logic changes across 3 backend files; clean git revert restores prior behavior.

---

## 5. Verification Plan & Acceptance Criteria

### 5.1. Automated Tests (`pytest`)
- `session_calendar.py` / `test_daily_alignment_and_orphan_repair.py`:
  - Existing `test_followup_f1_pad_helper_boundaries` and `test_followup_f1_history_and_live_1d_rest_end_pad` pass without modification.
  - New tests covering all 9 CME early-close holidays (non-metals EST/EDT + metals `MGC`) and pre-/post-`00:00 UTC` clamping.
  - Recovery test for `2026-12-24` early-close `1d` fence verifying REST fetch crosses `2026-12-25 00:00 UTC` and clears the fence.
- Watchdog deferral tests:
  - Cooldown-only `DEGRADED` contract is deferred past `15s` until `min(active_cooldowns)`.
  - Fresh `affected_intervals` / `unhealed_gap_starts` or reconnect clears deferral and retries at `15s`.
- Expired/rolled-over contract tests:
  - Unit tests for `parse_contract_expiry_ym`, `is_contract_definitely_expired`, `is_contract_superseded_by_newer`.
  - `finalize_clean_shutdown_marker()` writes `clean_shutdown.marker` when only `Z26` untracked/expired fences exist.
  - `run_startup_integrity_barrier()` prunes stale `Z26` fences, emits zero new `omitted_tail` rows for `Z26`, preserves `Z26` Parquet/coverage, and preserves normal dirty-startup fencing for active `H27` contracts.

### 5.2. Live Verification (Port `8001`)
1. Restart backend cleanly after `pytest` passes.
2. Verify `startup_pending_fences` has `0` rows for `BP6.H27`, `DA6.H27`, `EU6.H27`, `MYM.H27` and `0` stale `Z26` rows.
3. Verify browser UI (`http://127.0.0.1:8001/`) transitions to `Feed: LIVE` and `Scanner: LIVE (7/7)`.
4. Verify `metadata.db-wal` stabilizes and `stderr.log` shows no recurring WS `4008` overflow loop.
