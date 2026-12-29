# CANDIDATE REVISION v2 (Pending Approval) — Spec 10: Feed Recovery Stability (Early-Close `1d` Padding, Cooldown-Proven Watchdog Deferral & Authoritative Retired-Contract Scoping)

- **Status:** `READY_FOR_FINAL_REVIEW` (Owner Decision `DR-004` Locked; Gate V1 `DR-001` Passed; Does NOT overwrite original v1 SPEC)
- **Cycle ID:** `TP-20261229-01`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`
- **Supersedes (upon approval):** `docs/features/10-feed-recovery-early-close-1d-watchdog-expired-fences.md`
- **Affected Modules:**
  - `backend/app/engine/session_calendar.py`
  - `backend/app/engine/instruments.py`
  - `backend/app/services/live_feed_service.py`
  - `backend/tests/test_daily_alignment_and_orphan_repair.py`
  - `backend/tests/test_htf_batch_recovery_and_dirty_scope.py` (preserved; new tests added)
  - `docs/statecharts.md` & `docs/features/README.md` (updated in implementation commit per `AGENTS.md`)

---

## 1. Problem Statement & Verified Codebase Evidence

Observed live on `2026-12-28`: `Feed: RECOVERING`, `Scanner: DEGRADED (3/7)` with `DA6.H27`, `BP6.H27`, `EU6.H27`, `MYM.H27` cycling indefinitely while `MES.H27`, `MNQ.H27`, `MGC.G27` remained `LIVE`.

1. **Defect 1 (Early-Close `1d` Padding — `DR-001`):** `pad_open_1d_rest_end_ts()` (`session_calendar.py:428-439`) adds `+4h` to `span_e`. For all 9 CME early-close holidays (`17:00–18:15 UTC` non-metals; `18:30–19:30 UTC` metals `MGC`), `span_e + 4h` falls short of `00:00 UTC` next day. On `2026-12-24` (`18:15 UTC` close), `fetch_end = 22:15 UTC` fails to retrieve the closed daily bar.
2. **Defect 2 (Watchdog Ignores Barrier Cooldowns — `DR-002`):** `watchdog_degraded_retry` (`live_feed_service.py:16964-16985`) re-launches recovery every `15.0s` without checking whether a `DEGRADED` contract's remaining work is solely blocked by active `60s` barrier cooldowns (`derived_15m_barrier_cooldowns`).
3. **Defect 3 (Retired Contracts Poison `clean_shutdown.marker` — `DR-003`, `DR-004`):** `finalize_clean_shutdown_marker()` (`live_feed_service.py:3337-3342`) checks all rows in `startup_pending_fences` globally without excluding provably retired contracts (`Z26`), permanently preventing `clean_shutdown.marker` creation and causing `run_startup_integrity_barrier()` (`L2983-3274`) to append new `omitted_tail` rows for retired contracts on every restart.

---

## 2. Requirements & Owner-Gated Decisions

### Locked Requirements
- **Read-Only Prop Firm:** Zero `/api/Order/*`, `/api/Position/*`, or `/hubs/user` usage.
- **Historical Fidelity & `R04` Fail-Closed:** Preserve Parquet bars, `coverage_intervals`, `watermarks`, Replay/Backtest (`F08`), and `ChartContextService._require_no_startup_pending_fences()` (`R04`) fail-closed indicator admission for retired contracts (`context_service.py:1240-1269`, `test_htf_batch_recovery_and_dirty_scope.py:1049-1125`).
- **Normal-Day Compatibility:** Preserve existing `pad_open_1d_rest_end_ts()` outputs for normal EST (`22:00Z → 02:00Z`), normal EDT (`21:00Z → 01:00Z`), closed spans, and non-`1d` timeframes.
- **Post-Implementation Live Gate:** Restart backend on port `8001` only after `pytest`, repo verifier, and exact-commit independent code review pass.

### Locked Owner Decision (`DR-004`, Approved `2026-12-29`)
- **Slice 1 — Retention + Suppression (APPROVED & LOCKED):** Exclude provably retired contracts from `finalize_clean_shutdown_marker()` veto and suppress generating new redundant fences in `run_startup_integrity_barrier()`, while **retaining** existing `startup_pending_fences` rows in SQLite so `R04` and mode-matched reactivation remain 100% intact with lossless `git revert`. Durable deletion of existing `Z26` rows is **deferred/excluded** from this cycle.

---

## 3. Revised Technical Specification

### 3.1. Part A — Session-Anchored `pad_open_1d_rest_end_ts` (`DR-001`)

**File:** `backend/app/engine/session_calendar.py` (`L428-L439`)

#### Rule
When `tf == "1d"` and `has_open_session_in_range(span_s, span_e, root_symbol=root_symbol)`:
1. Start with baseline `target_end = span_e + 4 * 3600`.
2. Inspect the CME Globex sessions intersecting `[span_s, span_e)` (via the existing calendar schedule for `root_symbol`). Find the latest open session whose `schedule.close_utc <= span_e` (if any).
3. If such a closed session exists, compute:
   `session_midnight_plus_buffer = ((last_closed_close_utc - 1) // 86400 + 1) * 86400 + _1D_UTC_MIDNIGHT_BUFFER_SEC`
   (with `_1D_UTC_MIDNIGHT_BUFFER_SEC = 3600`, subject to Gate V1 provider boundary capture confirmation).
   Set `target_end = max(target_end, session_midnight_plus_buffer)`.
4. Return `max(span_e, min(eff_now, target_end))`.
5. Otherwise (non-`1d`, degenerate `span_e <= span_s`, or no open session in `[span_s, span_e)`), return `span_e`.

#### Admissibility Table (Explicit Contract for All `eff_now` Regimes)
Let `C` = empirically verified provider `1d` close availability cutoff (`> next Globex day open`: `23:00:00Z` EST / `22:00:00Z` EDT; verified via Gate V1 redacted probe on `CON.F.US.DA6.H27`, `2026-12-24`: `23:00:00Z` → `0` bars, `23:00:01Z` → `1` bar `2026-12-24T00:00:00+00:00`) and `T = target_end` (`next_utc_midnight + 3600s` = `2026-12-25 01:00:00 UTC` for `span_e = 2026-12-24 18:15:00 UTC`, verified `1` bar with zero adjacent extra bar):

| `eff_now` Regime | Returned `req_end` | Invariant / Expected Behavior |
|---|---|---|
| `eff_now < span_e` | `span_e` | Helper **never** shrinks below `span_e`. |
| `span_e <= eff_now <= C` (e.g., `20:00Z`–`23:00:00Z` on Dec 24) | `eff_now` | Clamped to `eff_now` (no future query). Provider returns 0 bars (`provider_not_ready`); handled by Part B deferral. |
| `C < eff_now < T` (e.g., `23:00:01Z`–`00:30:00Z`) | `eff_now` | Strictly crosses `C` (provider returns closed Dec 24 bar) while remaining clamped to `eff_now`. |
| `eff_now >= T` (`>= 01:00:00Z`) | `T` (`01:00:00Z`) | Full buffered request window (+2h EST / +3h EDT safety margin above `C`). |
| Non-session-close open-day end (e.g., `span_e = 02:00Z`, no session with `close_utc <= span_e` in span) | `min(eff_now, span_e + 4h)` (`06:00Z`) | **Zero +23h overfetch** on arbitrary/multiday ranges. |

- **Storage & Normalization Boundary:** Request padding affects only REST `end_ts` and `_validate_rest_bars(..., interval_end=req_end)`. Existing `MGC`/live-mode fail-closed normalization rules, `closed_bars` filtering (`span_s <= b.time < span_e`), and `TRUNCATED`/malformed-bar fail-closed checks remain completely unchanged.

---

### 3.2. Part B — Explicit Current-Generation Watchdog Cooldown Deferral (`DR-002`)

**File:** `backend/app/services/live_feed_service.py`

#### State Additions (`ContractFeedRuntime`)
- `work_revision: int = 0` — Monotonic counter incremented on **every** arrival of actionable work for `c_state`, including:
  - Recording/coalescing any `affected_intervals` or `unhealed_gap_starts` (even if the new interval merges into an existing span),
  - New `close_intent_journal` entry or startup fence added for `c_state`,
  - `local_overflowed` set,
  - Hub disconnect/reconnect or subscription reset.
- `degraded_barrier_wait_until_mono: float | None = None`
- `degraded_barrier_wait_work_rev: int | None = None`
- `degraded_barrier_wait_gen_pair: tuple[int, int] | None = None`

#### Typed 1d Fetch Result (Eliminating `None` Ambiguity)
- Split `_fetch_1d_bucket()` return into a structured result with explicit `kind`:
  - `"ok"` — valid single closed bar matching `[b_s, b_e)`.
  - `"provider_not_ready"` — clean REST response (`not truncated`, `0` validation issues, `0` matching bars / `provider_gap=True` with no transport exception). **Eligible for deferral.**
  - `"error"` — non-429 transport/timeout exception, `truncated=True`, validation `issues` non-empty, or `len(matching) > 1`. **Not eligible for deferral** (still sets local bucket cooldown if required, but marks `has_actionable_non_cooldown_work = True`).
  - HTTP `429` continues raising `UpstreamHTTPError(429)` to trigger the shared `_rate_limit_cooldown_until_mono` circuit breaker.

#### Positive-Proof Deferral Predicate (Single, Scoped, and Batch Finalization)
1. Capture `pass_start_work_rev = c_state.work_revision` and `gen_pair = (expected_global_gen, expected_contract_gen)` at the start of recovery for `c_state`.
2. During the recovery pass, track `has_actionable_non_cooldown_work: bool` and `eligible_cooldown_deadlines: list[float]`.
   - `has_actionable_non_cooldown_work` MUST be `True` if ANY of the following occurred:
     - Any non-barrier gap/error (`1m` or HTF REST failure, timeout, truncation, validation issue, persistence failure, `corrupt_commit_pending`),
     - Any budget-exhausted eligible bucket (`_MAX_1D_BARRIER_REPAIRS_PER_PASS` or `_MAX_15M_DERIVED_REPAIRS` cap left additional ready non-cooldown buckets unprocessed),
     - Any unmatched fence, active non-cooldown close intent, `local_overflowed`, drain/readiness failure, or stranded batch target,
     - Any `"error"` result from `_fetch_1d_bucket()` or failed certified paired repair,
     - `can_release` returned `False` for a reason other than the verified `eligible_cooldown_deadlines`.
3. At finalization when `c_state.state == "DEGRADED"`:
   - Set deferral **ONLY IF**:
     - `not has_actionable_non_cooldown_work`,
     - `bool(eligible_cooldown_deadlines)`,
     - `c_state.work_revision == pass_start_work_rev`, AND
     - `(self._generation, c_state.generation) == gen_pair`.
   - Then set:
     - `c_state.degraded_barrier_wait_until_mono = min(eligible_cooldown_deadlines)`
     - `c_state.degraded_barrier_wait_work_rev = pass_start_work_rev`
     - `c_state.degraded_barrier_wait_gen_pair = gen_pair`
   - On **every** exception path, cancellation, stranded batch target, generation change, reconnect, takeover, or transition to `LIVE`/`DISCONNECTED`: clear all three fields to `None`.

#### Watchdog Predicate (`watchdog_degraded_retry`, `L16964-16985`)
- For `per_contract_recovery_enabled=True`: skip `c_state` while:
  - `c_state.degraded_barrier_wait_until_mono is not None`,
  - `c_state.degraded_barrier_wait_work_rev == c_state.work_revision`,
  - `c_state.degraded_barrier_wait_gen_pair == (self._generation, c_state.generation)`, AND
  - `now_mono < c_state.degraded_barrier_wait_until_mono`.
- **Eligible wake-up:** First watchdog tick after `max(last_degraded + retry_interval, degraded_barrier_wait_until_mono, rate_limit_cooldown)`.
- **Global Rollback Mode (`per_contract_recovery_enabled=False`):** Explicitly retains existing global watchdog behavior (documented scope boundary; avoids coupling global recovery to per-contract deferral).

---

### 3.3. Part C — Authoritative Same-Scope Retired-Contract Scoping (`DR-003`, `DR-004`)

#### Strict Expiry & Same-Scope Rollover Helpers (`backend/app/engine/instruments.py`)
1. `parse_contract_expiry_ym(contract_id: str) -> tuple[int, int] | None`:
   - Strict grammar: final `.`-separated segment matches `^[FGHJKMNQUVXZ][0-9]{2}$` (`F=1..Z=12`, `year = 2000 + YY`). Any malformed or unrecognized ID returns `None` (fail-safe).
2. `is_contract_definitely_expired(contract_id: str, now_utc: int) -> bool`:
   - Returns `True` iff `parse_contract_expiry_ym` returns `(year, month)` and `now_utc >= first_of_next_month_utc(year, month)` (conservative: never flags a contract during its delivery month).
3. `is_contract_superseded_in_same_scope(provider: str, live_mode: bool, contract_id: str, authoritative_active_keys: Collection[tuple[str, bool, str]]) -> bool`:
   - Returns `True` iff `contract_id` has a valid `(canonical_root, (y, m))` AND there exists `(p2, m2_live, cid2)` in `authoritative_active_keys` with **`p2 == provider`**, **`m2_live is live_mode`**, **`infer_root_symbol(cid2) == canonical_root`**, and **`(y2, m2) > (y, m)`**.
   - **Never** uses persisted `dataset_metadata` (`meta_rows`), Parquet directory scans, or opposite `live_mode` contracts as rollover proof.

#### Unified Retirement Predicate (`live_feed_service.py`)
A normalized stream `(provider, live_mode, contract_id)` is **provably retired** iff ALL hold:
1. `not self._journal_unreadable` and no active entry in `self._journal_entries` matches `(provider, live_mode, contract_id)`.
2. `(contract_id, live_mode)` is **not** currently tracked in `self._contracts`.
3. `parse_contract_expiry_ym(contract_id)` is not `None` and `infer_root_symbol(contract_id)` is not `None`.
4. `is_contract_definitely_expired(contract_id, now_utc)` OR `is_contract_superseded_in_same_scope(provider, live_mode, contract_id, authoritative_tracked_keys)`.

#### Application Points
1. **`finalize_clean_shutdown_marker()` (`L3337-3342`):**
   - Preserves all existing checks (`_storage_unhealthy`, `_journal_unreadable`, `_journal_entries`, `_pending_close_ack`, active writers, queues, overflow).
   - Filters `self._sqlite._get_startup_pending_fences_sync()` over `managed_tfs`, excluding **only** rows that satisfy the **provably retired** predicate above.
   - Untracked *current*, *ambiguous*, *malformed*, or *unconfirmed* managed fences continue to conservatively veto `clean_shutdown.marker`.
2. **`run_startup_integrity_barrier()` (`L2983-3274`):**
   - **Cold-start safety (`main.py:361`):** When `self._contracts` is empty at cold boot, `authoritative_tracked_keys` is empty — only conservative calendar expiry (`now_utc >= first_of_next_month_utc`) applies; rollover classification waits until authoritative selection populates `self._contracts` (e.g., at `set_active_contracts()` / shutdown).
   - **Valid-marker early return & `journal_unreadable`:** Both preserve existing fail-closed behavior unchanged.
   - **Fence-only keys:** Normalized with the same `(provider, live_mode, contract_id)` key and included in classification.
   - **Suppression (Locked — Owner Approved `2026-12-29`):** For provably retired streams, skip generating new `omitted_tail`, `unknown_floor`, and `dirty_startup_horizon_verify` rows. Existing historical rows in `startup_pending_fences` remain untouched in SQLite so `R04` (`context_service.py:1240-1269`) and mode-matched reactivation (`test_htf_batch_recovery_and_dirty_scope.py:1049-1125`) stay 100% intact with zero destructive DB mutations.

---

## 4. Invariants, Governance & Rollback

- **Statecharts & Feature Map (`AGENTS.md` / E07):** Update `docs/statecharts.md` and `docs/features/README.md` in the implementation commit to document session-anchored `1d` padding, cooldown-proven watchdog deferral, and retired-contract marker scoping.
- **Rollback:** Under Slice 1, zero SQLite rows are deleted and zero schema changes occur; `git revert` restores prior behavior losslessly.

---

## 5. Verification & Acceptance Criteria

### 5.1. Mandatory Automated Tests (`pytest`, isolated fixtures)
1. **Part A (`DR-001`):**
   - Existing `test_followup_f1_pad_helper_boundaries` & `test_followup_f1_history_and_live_1d_rest_end_pad` pass unchanged.
   - Admissibility table tests for `eff_now < span_e`, `span_e <= eff_now < C`, `eff_now == C`, `C < eff_now < T`, `eff_now >= T`.
   - Calendar-derived tests across all 9 CME early-close holidays (non-metals EST/EDT + metals `MGC`), non-session-close open-day end (`02:00Z` → `06:00Z`, zero +23h overfetch), multiday end, and `MGC`/live-mode fail-closed normalization.
   - Deterministic Dec 24 provider fixture asserting exact request args independently of the helper, clearing only the target fence, and preserving adjacent-bar filtering and malformed/truncated fail-closed behavior.
2. **Part B (`DR-002`):**
   - Fake-clock tests for: single & multi-contract cooldown deferral, differing bucket deadlines (`min`), budget-exhausted eligible bucket (no deferral), fresh & coalesced intraday gap arriving during an `await` (`work_revision` invalidation), generation change, reconnect, stranded batch target, timeout/non-429 error, invalid/truncated response, persistence failure, real HTTP `429`, healthy contracts unaffected, and `per_contract_recovery_enabled=False` global fallback behavior.
   - Separate assertions for watchdog launch counts, REST attempts, and paired repairs.
3. **Part C (`DR-003`, `DR-004`):**
   - Fixed Dec 29 clock via public `run_startup_integrity_barrier()` and `finalize_clean_shutdown_marker()`: historical-only newer `meta_rows`, cross-provider/cross-mode contracts, FX aliases (`EU6/BP6/DA6`), malformed IDs, empty cold start followed by `set_active_contracts()`, tracked vs temporarily untracked current series, fence-only key, valid marker, corrupt/active journal, and two-boot convergence.
   - Existing `test_htf_batch_recovery_and_dirty_scope.py` (`Z26` `R04` rejection + mode-matched reactivation) passes **unmodified** under Slice 1.

### 5.2. Live Verification Gate (Post-Implementation, Separate Authorization)
1. Restart backend on port `8001` after `pytest`, verifier, and exact-commit independent code review pass.
2. Verify `startup_pending_fences` drops to `0` for `BP6.H27`, `DA6.H27`, `EU6.H27`, `MYM.H27`; record exact remaining `Z26` row count by `reason` (retained under Slice 1, zero new rows added across 2 boot cycles).
3. Verify `http://127.0.0.1:8001/` transitions to `Feed: LIVE` and `Scanner: LIVE (7/7)`.
4. Over a 15-minute observation window, record watchdog launch rate, WAL growth rate, `stale_local_bucket` count, and WS `4008` count (measuring hypotheses H1–H3).
