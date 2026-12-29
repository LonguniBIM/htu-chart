# CANDIDATE REVISION v5 (Final Focused Review — DR-002 & DR-003 Only) — Spec 10: Feed Recovery Stability

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v5; Owner-authorized single focused final round strictly on `DR-002` and `DR-003`; preserves v1–v4 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`
- **Settled & Unchanged Tracks:** `DR-001` (Part A shared session-anchored `1d` padding), `DR-004` (existing-row retention, durable deletion excluded), `DR-NEW-001` (first-time historical integrity protection + scoped post-expiry `omitted_tail` cap)
- **Focused Amendments in v5:**
  - `DR-002` (§3.2, §3.4, §5.2): Restricts positive `"publication_pending"` eligibility strictly to the empirically verified Gate V1 scope (conservative `"non_deferrable"` everywhere else) and corrects wake-up semantics to the first normal eligible watchdog tick with no extra cutoff wait.
  - `DR-003` (§4.2, §4.3, §5.3): Adds an immutable shutdown authority handoff snapshot (`_shutdown_authoritative_fronts`) bridging `stop(write_clean_marker=False) -> executor_arbiter.shutdown() -> finalize_clean_shutdown_marker()` (`main.py:388–424`) and inline `stop(write_clean_marker=True)` (`live_feed_service.py:4617–4618`).
- **Affected Modules:**
  - `backend/app/engine/session_calendar.py`
  - `backend/app/engine/instruments.py`
  - `backend/app/services/live_feed_service.py`
  - `backend/tests/test_daily_alignment_and_orphan_repair.py`
  - `backend/tests/test_htf_batch_recovery_and_dirty_scope.py` (existing assertions preserved unmodified; new tests added)
  - `docs/statecharts.md` & `docs/features/README.md` (updated in implementation commit per `AGENTS.md`)

---

## 1. Problem Statement & Locked Scope Boundaries

*(Unchanged from v4.)*
- **Read-Only Prop Firm:** Zero `/api/Order/*`, `/api/Position/*`, or `/hubs/user` usage.
- **Retention & Exclusion of Durable Deletion (`DR-004`, Owner Approved `2026-12-29`):** Existing SQLite fence rows, `coverage_intervals`, `watermarks`, and Parquet bars remain 100% intact; durable deletion is excluded.
- **Gate V1 Scope (`DR-001` / `V2-07`):** Empirically established the **historical request-end threshold** for `CON.F.US.DA6.H27`, `live=False`, `2026-12-24` EST early-close (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`). Real-time publication latency, EDT, other roots, live mode, and adjacent ordinary sessions are NOT claimed from Gate V1.

---

## 2. Part A — Session-Anchored `pad_open_1d_rest_end_ts` (`DR-001` — Settled, Unchanged from v4)

**File:** `backend/app/engine/session_calendar.py` (`L428-L439`)

When `tf == "1d"` and `has_open_session_in_range(span_s, span_e, root_symbol=root_symbol)`:
1. Baseline `target_end = span_e + 4 * 3600`.
2. Inspect CME Globex sessions intersecting `[span_s, span_e)` for `root_symbol` and find the latest open session with `schedule.close_utc <= span_e` (if any).
3. If found, set `target_end = max(target_end, ((last_closed_close_utc - 1) // 86400 + 1) * 86400 + 3600)`.
4. Return `max(span_e, min(eff_now, target_end))`.
5. Otherwise (non-`1d`, `span_e <= span_s`, or no open session in `[span_s, span_e)`), return `span_e`.

| `eff_now` / Range Regime | Returned `req_end` | Invariant |
|---|---|---|
| `eff_now < span_e` | `span_e` | Never shrinks below `span_e`. |
| `span_e <= eff_now < target_end` | `eff_now` | Clamped to `eff_now`. |
| `eff_now >= target_end` | `target_end` | Full buffered window (`01:00Z` next UTC day for early closes; `02:00Z` EST / `01:00Z` EDT for normal closes). |
| Non-session-close open-day end (no session with `close_utc <= span_e` in span, e.g., `span_e = 02:00Z`) | `max(span_e, min(eff_now, span_e + 4 * 3600))` | Preserves original `+4h` bound and original-range floor; zero +23h overfetch. |
| Closed span (break, weekend, full holiday, empty) or `tf != "1d"` | `span_e` | Unpadded no-op. |

---

## 3. Part B — Conservative, UTC-Bounded Watchdog Cooldown Deferral (`DR-002`)

**File:** `backend/app/services/live_feed_service.py`

### 3.1. Reason-Carrying Cooldown Model (Shared Map Migration)
Migrate all readers and writers of `c_state.derived_15m_barrier_cooldowns` (both intraday `15m`-derived lane `L11924–12332` and `1d` REST lane `L12754–13329`) to store:
```python
@dataclass(frozen=True, slots=True)
class BarrierCooldownEntry:
    expires_mono: float
    reason: Literal["publication_pending", "non_deferrable"]
    not_before_utc: int | None  # exclusive UTC cutoff for publication_pending; None otherwise
    work_rev: int               # c_state.work_revision when minted
```
- All intraday `15m`-derived barrier cooldowns are tagged `reason="non_deferrable"`, `not_before_utc=None`.
- On any recovery pass where `eff_now > entry.not_before_utc` for a `"publication_pending"` entry, that bucket entry is evicted so the bucket is eligible to be fetched in that pass (note: eviction only takes effect when a recovery pass actually runs; it does NOT independently trigger or advance a watchdog tick).

### 3.2. Strictly Evidence-Bounded Eligibility Policy (Zero Unproven Scope Generalization)
Define an explicit, conservative policy table `_VERIFIED_1D_EARLY_CLOSE_NOT_BEFORE_SCOPES` and helper `_supported_1d_publication_not_before_utc(b_s: int, b_e: int, *, contract_id: str, root_symbol: str | None, live_mode: bool) -> int | None`:
1. **Strictly limited to empirically supported scope:** Returns a cutoff **ONLY** when ALL of the following hold:
   - `live_mode is False`,
   - `parse_canonical_topstepx_contract(contract_id)` resolves to a canonical root in `_VERIFIED_1D_EARLY_CLOSE_NOT_BEFORE_ROOTS` — initially **`{"6A"}`** (the exact Gate V1 verified root/mode; **all other roots including `MES`, `MNQ`, `MYM`, `6B`, `6E`, `MGC`, all `live_mode=True`, all EDT sessions, and all ordinary non-early-close sessions return `None` → conservative `"non_deferrable"`!**),
   - The session closing at `b_e` is a **winter (EST, UTC-5) CME early-close holiday session** (`schedule.is_early_close` and `b_e < next_globex_open_utc` where `next_globex_open_utc = globex_day_open_utc(b_e) + 86400 == 23:00:00Z` on that trading date).
2. When all conditions above match, returns `next_globex_open_utc` (`23:00:00Z` exclusive).
3. **Conservative fallback everywhere else:** Any unverified root/mode/season/ordinary session returns `None`, so its empty responses remain strictly `"non_deferrable"` and continue on the normal `15s` watchdog cadence (or existing shared 429 breaker). Additional `(root, mode, season)` entries may be added to `_VERIFIED_1D_EARLY_CLOSE_NOT_BEFORE_SCOPES` in future cycles **only** after prospective read-only capture or verified provider contract.

### 3.3. Positive Eligibility, Direct-Component Uncovered-Member Rule & Cross-Pass Truth Table
A `1d` fetch result is classified `"publication_pending"` **iff ALL hold**:
1. No exception, `not page_res.truncated`, `len(issues) == 0`, AND `len(page_res.raw_bars) == 0`.
2. `cutoff := _supported_1d_publication_not_before_utc(b_s, b_e, contract_id=cid, root_symbol=c_state.root_symbol, live_mode=c_state.live_mode)` is not `None` AND `eff_now <= cutoff`.
3. For a direct intent component `comp_buckets` (`L13121-13156`), no unattempted member remains (`idx == len(comp_buckets) - 1`). If `idx + 1 < len(comp_buckets)`, stamp all component buckets `"non_deferrable"` and set `has_actionable_non_cooldown_work = True`.

**Direct-Component Preselection Skip (`L12913-12919`):**
- Before checking `any(bucket has active cooldown)`, evict any `"publication_pending"` entry where `eff_now > entry.not_before_utc`.
- If the component is still skipped due to active cooldown(s): it is deferrable **ONLY IF EVERY** bucket `(bs, be)` in `comp_buckets` has an active entry with `entry.reason == "publication_pending"` AND `eff_now <= entry.not_before_utc` AND `entry.work_rev == pass_start_work_rev`. Any uncovered ready member, `"non_deferrable"` entry, or stale `work_rev` sets `has_actionable_non_cooldown_work = True`.

| Observed Condition (Pass 1 or Repeat Pass 2+) | Stored / Carried Cooldown | `has_actionable_non_cooldown_work` | Watchdog Deferral? |
|---|---|---|---|
| Pass 1: Verified scope (`6A`, sim, EST early-close), `len(raw_bars)==0`, clean, `eff_now <= 23:00:00Z`, no unattempted component member | `("publication_pending", exp, 23:00:00Z, work_rev)` | `False` (if no other blocker) | **YES** (UTC-bounded) |
| Pass 1: Clean empty at `00:30Z` (`eff_now > 23:00:00Z`) | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** |
| Pass 1: Unverified sim root (`MES`, `MNQ`, `MYM`, `6B`, `6E`, `MGC`), `live_mode=True`, EDT session, or ordinary session | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** (conservative normal cadence) |
| Pass 1: Nonempty `raw_bars` (older-only / adjacent-only / duplicate), transport error, timeout, truncation, validation issue, or write failure (`rc is None`) | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** |
| Pass 1: Direct component with `idx + 1 < len(comp_buckets)` unattempted | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** |
| Pass 2+: Skipped finite bucket OR skipped component where **every** member has `"publication_pending"`, `eff_now <= not_before_utc`, `work_rev == pass_start_work_rev` | Preserved | `False` (if no other blocker) | **YES** (UTC-bounded) |
| Pass 2+: Skipped direct component where >=1 member has **no** cooldown (uncovered ready member) or `"non_deferrable"` | Preserved | **`True`** | **NO** |
| Pass 2+: `"publication_pending"` entry whose `eff_now > not_before_utc` | **Evicted** (bucket runs in this pass) | N/A | **NO** |
| Pass 1/2+: Budget-exhausted bucket, unmatched fence, non-cooldown close intent, `local_overflowed`, drain/readiness failure, stranded batch target, or HTTP `429` | N/A (`429` uses shared breaker) | **`True`** | **NO** |
| In-flight arrival (fresh OR coalesced) during `await` | `c_state.work_revision` bumped | Invalidates deferral | **NO** |

### 3.4. UTC-Bounded Extra Deferral & Exact Watchdog Wake-Up Cadence
- `ContractFeedRuntime` stores: `work_revision: int = 0`, `degraded_barrier_wait_until_mono: float | None = None`, `degraded_barrier_wait_until_utc: int | None = None`, `degraded_barrier_wait_work_rev: int | None = None`, `degraded_barrier_wait_gen_pair: tuple[int, int] | None = None`.
- On finalization (`DEGRADED`, `not has_actionable_non_cooldown_work`, `bool(eligible_entries)`, matching `work_rev` and `gen_pair`):
  - `min_ready_utc = min(e.not_before_utc for e in eligible_entries)`
  - `remaining_utc_sec = max(0.0, float((min_ready_utc + 1) - now_utc))`
  - `degraded_barrier_wait_until_mono = min(min(e.expires_mono for e in eligible_entries), now_mono + remaining_utc_sec)`
  - `degraded_barrier_wait_until_utc = min_ready_utc`
  - Bind `work_rev` and `gen_pair`.
- Clear all four wait fields to `None` on every exception, cancellation, stranded batch target, generation change, reconnect, takeover, or transition to `LIVE`/`DISCONNECTED`.
- **Exact Watchdog Dispatch Semantics (`watchdog_degraded_retry`, `L16964-16985`, `per_contract_recovery_enabled=True`):**
  - Existing gates (`(now_mono - last_deg) >= self._degraded_retry_interval_sec` and `not cooldown_active`) are **preserved unchanged**.
  - Extra deferral skips `c_state` **only while** all bindings match AND `now_mono < degraded_barrier_wait_until_mono` AND `now_utc <= degraded_barrier_wait_until_utc`.
  - **Wake-up guarantee (exact):** When `now_utc > degraded_barrier_wait_until_utc` (e.g., `23:00:01Z`), **no extra cutoff wait remains**; the contract launches on the **first normal eligible watchdog tick** after `max(last_deg + self._degraded_retry_interval_sec, shared_429_cooldown)` (for example, if demoted at `22:59:59Z` under default `15s` cadence, extra deferral expires at `23:00:01Z` and the normal `15s` gate dispatches at `23:00:14Z` — no extra 59s wait is imposed, and normal cadence is preserved without modifying scheduler intervals).
- **Global Rollback Mode (`per_contract_recovery_enabled=False`):** Retains existing global watchdog behavior unchanged.

---

## 4. Part C — Active-Only Selection, Shutdown Authority Handoff & Scoped Post-Expiry Cap (`DR-003`, `DR-004`, `DR-NEW-001`)

### 4.1. Strict Canonical TopstepX ID Grammar (`backend/app/engine/instruments.py`)
*(Unchanged from v4: exact 5-segment regex `^CON\.F\.US\.([A-Z0-9]+)\.([FGHJKMNQUVXZ])([0-9]{2})$`, canonical root via `INSTRUMENTS`/`ROOT_SYMBOL_ALIASES`, `contract_terminal_horizon_utc`, `is_contract_definitely_expired`.)*

### 4.2. Active-Only Staged Authority, Committed Invalidation & Orderly Shutdown Handoff (`backend/app/services/live_feed_service.py`)
1. **Staged Resolution in `_resolve_scanner_contracts_map(eff_live)` (`L3579-3605`):**
   - Mutates zero instance state. Stages local `staged_auth_fronts[canonical_root] = cid` **ONLY** when `resolve_symbol(sym, live=eff_live)` succeeded without error, **`matched.get("activeContract") is True`** (rejecting `rest_client.py:118-119` inactive singleton), and `parse_canonical_topstepx_contract(cid)` matches `canonical_root`.
2. **Committed Publication & Fail-Closed Invalidation Under `self._hub_lifecycle_lock`:**
   - Committed **ONLY** at both generation-checked scanner commit points (`L3637-3665`, `L4133-4155`) after verifying generation, running/stopping, enabled, and auth-mode checks.
   - Any configured symbol that fails refresh, returns an inactive singleton, or is missing/ambiguous is **popped** from `self._authoritative_front_contracts` for that mode (fail-closed; subscription fallback stays decoupled).
   - Mode changes (`_reset_contracts_live_mode_locked`), scanner disable (`set_scanner_enabled(False)`), and auth disconnect/logout immediately clear affected entries in `self._authoritative_front_contracts`.
3. **Orderly Shutdown Authority Handoff (`stop()` `L4573-4618` → `finalize_clean_shutdown_marker()` `L3308-3343`, matching `main.py:388-424`):**
   - Add `self._shutdown_authoritative_fronts: Mapping[tuple[str, bool, str], str] | None = None` and `self._shutdown_authoritative_boot_id: str | None = None`.
   - At `start()`: unconditionally clear `self._authoritative_front_contracts.clear()`, `self._shutdown_authoritative_fronts = None`, `self._shutdown_authoritative_boot_id = None`.
   - Inside `stop(write_clean_marker: bool = ...)`:
     1. Freeze scanner work first (`self._stopping = True`, bump `self._scanner_generation += 1` so no in-flight async scanner resolution can commit).
     2. Under `self._hub_lifecycle_lock`, capture an **immutable snapshot** of still-valid authority:
        - If `not self._storage_unhealthy` and `not self._journal_unreadable`:
          `self._shutdown_authoritative_fronts = MappingProxyType(dict(self._authoritative_front_contracts))`
          `self._shutdown_authoritative_boot_id = self._boot_id`
        - Else: set both to `None`.
        - Immediately clear the live mutable `self._authoritative_front_contracts.clear()` so no post-stop runtime path can reuse it.
     3. Continue existing `stop()` teardown (hub stop, tick tasks, corrupt commits, quarantine worker).
     4. **Inline path (`stop(write_clean_marker=True)`, `L4617-4618`):** calls `await self.finalize_clean_shutdown_marker()`, which consumes `_shutdown_authoritative_fronts` (verifying `_shutdown_authoritative_boot_id == self._boot_id`) and clears both fields to `None` in a `finally` block.
     5. **App lifespan path (`main.py:388-424`):** `main.py` runs `stop(write_clean_marker=False)`, then `drain_res = await executor_arbiter.shutdown(...)`:
        - If `drain_res.status == "QUIESCED_CLEAN"`: `main.py` calls `await live_feed_service.finalize_clean_shutdown_marker()`, which consumes `_shutdown_authoritative_fronts` (bound to `self._boot_id`), enforces all existing storage/journal/writer/queue/active-fence checks, writes `clean_shutdown.marker` if clean, and clears both snapshot fields to `None` in `finally`.
        - If `drain_res.status != "QUIESCED_CLEAN"` (failed/abandoned drain): `finalize_clean_shutdown_marker()` is never called → no marker written.
        - If authority was lost before `stop()` (failed refresh, inactive singleton, auth logout, mode change, scanner disabled), `_authoritative_front_contracts` was already cleared/popped prior to `stop()`, so `_shutdown_authoritative_fronts` has no entry for that scope → `Z26` conservatively vetoes `clean_shutdown.marker`.

### 4.3. Unified Retirement Predicate & Scoped Post-Expiry `omitted_tail` Cap (`DR-003`, `DR-004`, `DR-NEW-001`)
- **`_is_stream_provably_retired(provider, live_mode, contract_id, now_utc, *, auth_fronts)`:** Uses `auth_fronts` (`_shutdown_authoritative_fronts` when `self._stopping` and `_shutdown_authoritative_boot_id == self._boot_id`, else `_authoritative_front_contracts`). Requires `provider == "topstepx"`, `not self._journal_unreadable`, no active matching journal entry, not in `tracked_pairs`, canonical parse succeeds, and (`is_contract_definitely_expired` OR `auth_fronts` has strictly newer same-`(provider, live_mode, canonical_root)` contract).
- **`run_startup_integrity_barrier()` (`L3181-3267`):** *(Unchanged from v4 — settled under `DR-NEW-001` & `DR-003`)* Caps ONLY `omitted_spans` upper bound to `min(expected_horizon, terminal_utc)` when `key.provider == "topstepx"`, `not journal_unreadable`, normalized `(contract_id, live_mode)` not in `tracked_pairs`, normalized `(provider, live_mode, contract_id)` not in `journal_stream_scopes`, and `is_contract_definitely_expired(key.contract_id, startup_now)`. Zero SQLite fence deletion; `R04` and mode-matched reactivation remain 100% fail-closed.

---

## 5. Verification & Acceptance Criteria

1. **Part A (`DR-001` — Unchanged):** Existing padding tests unchanged; all 9 early-close holidays (EST/EDT + `MGC`), admissibility table, non-session-close `02:00Z`, multiday span, and real pagination/normalization/adjacent-bar-filtering Dec 24 fixture.
2. **Part B (`DR-002`):** Fake-clock tests verifying:
   - Verified scope (`CON.F.US.DA6.H27`, `live_mode=False`, EST early-close `2026-12-24`) clean empty at `20:00Z` (`<= 23:00:00Z`) → deferred on Pass 1 & Pass 2; clean empty at `00:30Z` (`> 23:00:00Z`) → NOT deferred,
   - Unsupported sim roots (`CON.F.US.MES.H27`, `MNQ`, `MYM`, `6B`, `6E`, `MGC`), `live_mode=True`, EDT early-close, and ordinary sessions → strictly `"non_deferrable"` (normal `15s` cadence),
   - Cutoff edge with default `15s` cadence: demotion at `22:59:59Z` → extra deferral expires at `23:00:01Z` (no 59s overhang) and watchdog dispatches on the first normal eligible tick at `23:00:14Z` (with bucket cooldown evicted when that pass runs),
   - Repeat pass on direct component with an uncovered ready member → NOT deferred; coalesced in-flight gap (`work_revision`), timeout/write-failure, adjacent-only response, real HTTP `429`, and `per_contract_recovery_enabled=False` global fallback,
   - Separate counts for watchdog launches, bucket REST attempts, and paired repairs.
3. **Part C (`DR-003`, `DR-004`, `DR-NEW-001`):**
   - **Actual `main.py` lifespan shutdown test (`stop(write_clean_marker=False)` → `executor_arbiter.shutdown()` `QUIESCED_CLEAN` → `finalize_clean_shutdown_marker()`):** pre-expiry `CON.F.US.MES.Z26` + committed active `CON.F.US.MES.H27` → `clean_shutdown.marker` written → reboot #2 sees `marker_valid=True` (`0` new rows), `Z26` fences retained, `R04` refuses `Z26`.
   - **Inline `stop(write_clean_marker=True)` test:** writes `clean_shutdown.marker` and clears `_shutdown_authoritative_fronts` afterward.
   - **Negative shutdown tests:** failed executor drain (`drain_res.status != "QUIESCED_CLEAN"` → no marker); lost authority before `stop()` (failed refresh, inactive singleton, auth logout, mode change → empty snapshot → `Z26` vetoes marker); abandoned async resolution (generation/stop mismatch → never commits).
   - Non-TopstepX provider with `CON.F.US.MES.Z26` text NOT capped; first-time historical protection fixture (`DR-NEW-001`); existing `test_htf_batch_recovery_and_dirty_scope.py` unmodified.
4. **Governance & Live Gate:** Update `docs/statecharts.md` and `docs/features/README.md`, pass full `pytest` + `verify-topstep-app` + exact-commit 2-pass `codex-room-review`, then (under separate authorization) run port `8001` live verification.
