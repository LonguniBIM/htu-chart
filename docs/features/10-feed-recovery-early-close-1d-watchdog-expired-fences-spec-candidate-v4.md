# CANDIDATE REVISION v4 (Final Review Round 3) — Spec 10: Feed Recovery Stability

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v4; preserves v1, v2, and v3 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`
- **Closed Tracks Retained Unchanged:** `DR-001` (shared session-anchored `1d` padding), `DR-004` (existing-row retention, durable deletion excluded), `DR-NEW-001` (first-time historical integrity protection)
- **Resolves Remaining Blockers:** `DR-002` (decoupled supported `not_before_utc`, UTC-bounded cached wait, direct-component uncovered-member check), `DR-003` (`activeContract is True` requirement, staged commit/invalidation under `_hub_lifecycle_lock`, explicit `provider == "topstepx"` & normalized-key post-expiry `omitted_tail` cap)
- **Affected Modules:**
  - `backend/app/engine/session_calendar.py`
  - `backend/app/engine/instruments.py`
  - `backend/app/services/live_feed_service.py`
  - `backend/tests/test_daily_alignment_and_orphan_repair.py`
  - `backend/tests/test_htf_batch_recovery_and_dirty_scope.py` (existing assertions preserved unmodified; new tests added)
  - `docs/statecharts.md` & `docs/features/README.md` (updated in implementation commit per `AGENTS.md`)

---

## 1. Problem Statement & Locked Scope Boundaries

Observed live on `2026-12-28`: `Feed: RECOVERING`, `Scanner: DEGRADED (3/7)` (`MES.H27`, `MNQ.H27`, `MGC.G27` = `LIVE`; `DA6.H27`, `BP6.H27`, `EU6.H27`, `MYM.H27` cycling indefinitely between `RECOVERING` and `DEGRADED`).

1. **Part A (`DR-001` — Closed at Design Stage):** `pad_open_1d_rest_end_ts()` (`session_calendar.py:428-439`) adds `+4h`, which misses TopstepX's daily bar cutoff on all 9 CME early-close holidays.
2. **Part B (`DR-002`):** `watchdog_degraded_retry` (`live_feed_service.py:16964-16985`) re-launches recovery every `15.0s` even when every remaining blocker for a `DEGRADED` contract is a positively evidenced pre-cutoff publication-pending cooldown.
3. **Part C (`DR-003`, `DR-004`, `DR-NEW-001`):** `finalize_clean_shutdown_marker()` (`live_feed_service.py:3337-3342`) scans `startup_pending_fences` globally without excluding provably retired contracts, permanently blocking `clean_shutdown.marker` and causing repeated dirty boots to extend post-delivery `omitted_tail` fences indefinitely.

### Locked Scope & Owner Decisions
- **Read-Only Prop Firm:** Zero `/api/Order/*`, `/api/Position/*`, or `/hubs/user` usage.
- **Retention & Exclusion of Durable Deletion (`DR-004`, Owner Approved `2026-12-29`):** Durable deletion of existing `startup_pending_fences` rows is **excluded** from this cycle. Existing SQLite fence rows, `coverage_intervals`, `watermarks`, and Parquet bars remain 100% intact, preserving `R04` (`context_service.py:1240-1269`), Replay/Backtest (`F08`), mode-matched reactivation (`test_htf_batch_recovery_and_dirty_scope.py:1049-1125`), and lossless `git revert`.
- **Gate V1 Scope (`DR-001` / `V2-07`):** Gate V1 (`CON.F.US.DA6.H27`, `live=False`, `2026-12-24`, `startTime=2026-12-23T23:00:00Z`, `1d`, `includePartialBar=False`) empirically established the **historical request-end threshold** for that series/session (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`). Real-time publication latency, EDT, other roots, live mode, and adjacent ordinary sessions are not claimed as empirically proven by Gate V1.

---

## 2. Part A — Session-Anchored `pad_open_1d_rest_end_ts` (`DR-001` — Unchanged from v3)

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

- Request padding is strictly decoupled from Part B's watchdog eligibility cutoff (Section 3.2) and does not alter `MGC`/live-mode normalization, `span_s <= b.time < span_e` filtering, or fail-closed validation.

---

## 3. Part B — Decoupled, UTC-Bounded Watchdog Cooldown Deferral (`DR-002`)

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
- Bucket-local cooldown expiry checks (`now_mono < entry.expires_mono`) preserve existing per-bucket retry suppression; additionally, a `"publication_pending"` entry whose UTC validity has elapsed (`eff_now > entry.not_before_utc`) is **immediately evicted/expired** so the bucket is re-attempted without waiting out residual monotonic cooldown.

### 3.2. Decoupled Supported Not-Before Cutoff (Never Derived from Part A Request Padding)
Define a dedicated pure helper `_supported_1d_publication_not_before_utc(b_s: int, b_e: int, *, root_symbol: str | None, live_mode: bool) -> int | None`:
1. **Supported provider/contract scope:** Returns `None` (conservative non-deferrable fallback) unless:
   - `live_mode is False`, AND
   - `root_symbol` is in `_UTC_MIDNIGHT_ELIGIBLE_ROOTS = {"MES", "MNQ", "MYM", "6E", "6B", "6A"}` (`MGC`, `live_mode=True`, and unknown roots always return `None`).
2. **Exact session not-before boundary:** Computes `next_globex_open_utc = globex_day_open_utc(b_e) + 86400` (i.e., `18:00 ET` of the trading day closing at `b_e`: `23:00:00Z` EST / `22:00:00Z` EDT — matching the exact exclusive threshold `23:00:00Z` verified in Gate V1 for Dec 24 `DA6.H27` sim, NOT Part A's `01:00:00Z` buffered request target).
3. Returns `next_globex_open_utc` iff `b_e < next_globex_open_utc` (e.g., Dec 24 `18:15Z < 23:00:00Z`); otherwise `None`.

**Concrete Verification Against Gate V1 Dec 24 Session (`CON.F.US.DA6.H27`, sim, `b_e = 18:15:00Z`):**
- `not_before_utc = 2026-12-24T23:00:00Z` (exclusive).
- At `2026-12-24T20:00:00Z` (`eff_now <= 23:00:00Z`): clean empty response (`len(raw_bars) == 0`) → **ELIGIBLE** (`"publication_pending"`, `not_before_utc = 23:00:00Z`).
- At `2026-12-25T00:30:00Z` (`eff_now > 23:00:00Z`): clean empty response → **NOT eligible** (`"non_deferrable"`), even though Part A's request padding target is `01:00:00Z`.
- For `MGC` or `live_mode=True` at `20:00:00Z`: `not_before_utc is None` → **NOT eligible** (`"non_deferrable"`).

### 3.3. Positive Eligibility, Direct-Component Uncovered-Member Rule & Cross-Pass Truth Table
A `1d` fetch result is classified `"publication_pending"` **iff ALL hold**:
1. No exception, `not page_res.truncated`, `len(issues) == 0`, AND `len(page_res.raw_bars) == 0`.
2. `cutoff := _supported_1d_publication_not_before_utc(b_s, b_e, root_symbol=c_state.root_symbol, live_mode=c_state.live_mode)` is not `None` AND `eff_now <= cutoff`.
3. For a direct intent component `comp_buckets` (`L13121-13156`), no unattempted member remains (`idx == len(comp_buckets) - 1`). If `idx + 1 < len(comp_buckets)`, stamp all component buckets `"non_deferrable"` and set `has_actionable_non_cooldown_work = True`.

**Direct-Component Preselection Skip (`L12913-12919`):**
- Before skipping a component because `any(bucket has active cooldown)`, first evict any `"publication_pending"` entry where `eff_now > entry.not_before_utc`.
- If the component is still skipped due to active cooldown(s):
  - It is deferrable **ONLY IF EVERY** bucket `(bs, be)` in `comp_buckets` has an active entry with `entry.reason == "publication_pending"` AND `eff_now <= entry.not_before_utc` AND `entry.work_rev == pass_start_work_rev`.
  - If **ANY** bucket in `comp_buckets` has **no** active cooldown (an uncovered ready member), OR has `reason == "non_deferrable"`, OR has stale `work_rev` → set `has_actionable_non_cooldown_work = True` (watchdog does NOT defer).

| Observed Condition (Pass 1 or Repeat Pass 2+) | Stored / Carried Cooldown | `has_actionable_non_cooldown_work` | Watchdog Deferral? |
|---|---|---|---|
| Pass 1: Supported sim root, `len(raw_bars)==0`, clean, `eff_now <= not_before_utc`, no unattempted component member | `("publication_pending", exp, not_before_utc, work_rev)` | `False` (if no other blocker) | **YES** (UTC-bounded) |
| Pass 1: Clean empty at `00:30Z` (`eff_now > 23:00:00Z` on Dec 24) | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** |
| Pass 1: Unsupported root (`MGC`), `live_mode=True`, or unknown root | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** |
| Pass 1: Nonempty `raw_bars` (older-only / adjacent-only / duplicate), transport error, timeout, truncation, validation issue, or write failure (`rc is None`) | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** |
| Pass 1: Direct component with `idx + 1 < len(comp_buckets)` unattempted | `("non_deferrable", exp, None, work_rev)` | **`True`** | **NO** |
| Pass 2+: Skipped finite bucket OR skipped component where **every** member has `"publication_pending"`, `eff_now <= not_before_utc`, `work_rev == pass_start_work_rev` | Preserved | `False` (if no other blocker) | **YES** (UTC-bounded) |
| Pass 2+: Skipped direct component where >=1 member has **no** cooldown (uncovered ready member) or `"non_deferrable"` | Preserved | **`True`** | **NO** |
| Pass 2+: `"publication_pending"` entry whose `eff_now > not_before_utc` | **Evicted** (re-attempted immediately) | N/A (bucket runs normally) | **NO** |
| Pass 1/2+: Budget-exhausted bucket, unmatched fence, non-cooldown close intent, `local_overflowed`, drain/readiness failure, stranded batch target, or HTTP `429` | N/A (`429` uses shared breaker) | **`True`** | **NO** |
| In-flight arrival (fresh OR coalesced) during `await` | `c_state.work_revision` bumped | Invalidates deferral | **NO** |

### 3.4. UTC-Bounded Cached Wait & Watchdog Predicate
- `ContractFeedRuntime` stores: `work_revision: int = 0`, `degraded_barrier_wait_until_mono: float | None = None`, `degraded_barrier_wait_until_utc: int | None = None`, `degraded_barrier_wait_work_rev: int | None = None`, `degraded_barrier_wait_gen_pair: tuple[int, int] | None = None`.
- When finalization (single, scoped `_run_contract_recovery_impl`, or batch `_launch_degraded_batch_recovery`) sets deferral (`not has_actionable_non_cooldown_work`, `bool(eligible_entries)`, `c_state.work_revision == pass_start_work_rev`, `(self._generation, c_state.generation) == gen_pair`):
  - `min_ready_utc = min(e.not_before_utc for e in eligible_entries)` (exclusive cutoff; valid wake-up at `min_ready_utc + 1`).
  - `remaining_utc_sec = max(0.0, float((min_ready_utc + 1) - now_utc))`
  - `degraded_barrier_wait_until_mono = min(min(e.expires_mono for e in eligible_entries), now_mono + remaining_utc_sec)`
  - `degraded_barrier_wait_until_utc = min_ready_utc`
  - Bind `work_rev = pass_start_work_rev` and `gen_pair`.
  - *(Guarantee: A deferral minted 1 second before `23:00:00Z` expires at `23:00:01Z` — within `2s`, never outliving the UTC cutoff by 59s!)*
- Clear all four wait fields to `None` on every exception, cancellation, stranded batch target, generation change, reconnect, takeover, or transition to `LIVE`/`DISCONNECTED`.
- In `watchdog_degraded_retry` (`L16964-16985`, `per_contract_recovery_enabled=True`): defer `c_state` iff all bindings match AND `now_mono < degraded_barrier_wait_until_mono` AND `now_utc <= degraded_barrier_wait_until_utc`.
- **Global Rollback Mode (`per_contract_recovery_enabled=False`):** Retains existing global watchdog behavior unchanged.

---

## 4. Part C — Active-Only Authoritative Selection, Committed Lifecycle & Scoped Post-Expiry Cap (`DR-003`, `DR-004`, `DR-NEW-001`)

### 4.1. Strict Canonical TopstepX ID Grammar (`backend/app/engine/instruments.py`)
```python
_CANONICAL_TOPSTEPX_CONTRACT_RE = re.compile(
    r"^CON\.F\.US\.([A-Z0-9]+)\.([FGHJKMNQUVXZ])([0-9]{2})$"
)
```
- `parse_canonical_topstepx_contract(contract_id: str) -> tuple[str, int, int] | None`: exact 5-segment match + canonical root via `INSTRUMENTS` / `ROOT_SYMBOL_ALIASES` (`EU6->6E`, `BP6->6B`, `DA6->6A`). Rejects `BAD.MES.Z26`, malformed IDs, and unknown roots.
- `contract_terminal_horizon_utc(contract_id: str) -> int | None`: `first_of_next_month_utc(year, month)` (e.g., `CON.F.US.MES.Z26` → `2027-01-01 00:00:00Z`), or `None`.
- `is_contract_definitely_expired(contract_id: str, now_utc: int) -> bool`: `terminal is not None and now_utc >= terminal`.

### 4.2. Active-Only Staged Authority & Committed Invalidation Lifecycle (`backend/app/services/live_feed_service.py`)
1. **Staged Resolution in `_resolve_scanner_contracts_map(eff_live)` (`L3579-3605`):**
   - Does **NOT** mutate `self._authoritative_front_contracts` during the async REST loop.
   - Stages a local dict `staged_auth_fronts: dict[str, str] = {}` (keyed by `canonical_root -> cid`) containing `cid` **ONLY IF**:
     - `matched = await self._rest.resolve_symbol(sym, live=eff_live)` succeeded without error,
     - **`matched.get("activeContract") is True`** (strictly rejects the inactive-singleton fallback in `rest_client.py:118-119`, which returns an inactive contract when `len(active_matches) == 0 and len(exact_matches) == 1`!), AND
     - `parse_canonical_topstepx_contract(cid)` succeeds with `canonical_root == _canonical_root_symbol(sym)`.
   - Returns `(resolved, errors, staged_auth_fronts)`. Stale fallback entries (`L3597-3601`) remain in `resolved` solely for live subscription continuity and are **never** added to `staged_auth_fronts`.
2. **Committed Publication & Fail-Closed Invalidation Under `self._hub_lifecycle_lock`:**
   - Published **ONLY** at the exact same generation-checked commit points as `self._scanner_contracts` (`refresh_scanner_contracts` `L3637-3665` AND auth/reconnect handler `L4133-4155`), **AFTER** verifying `self._scanner_generation == expected_scanner_gen`, `self._generation == expected_feed_gen` (where applicable), `self._running` / `not self._stopping`, `self._scanner_enabled`, and `self._auth.is_connected and self._auth.live == eff_live`.
   - If any check fails (abandoned/stale resolution), `staged_auth_fronts` is **discarded untouched**.
   - On commit for `eff_live`: for every configured `sym` in `self._scanner_symbols` (`canonical_root = _canonical_root_symbol(sym)`):
     - If `canonical_root in staged_auth_fronts`: set `self._authoritative_front_contracts[("topstepx", bool(eff_live), canonical_root)] = staged_auth_fronts[canonical_root]`.
     - Else (failed refresh, inactive singleton, missing, or ambiguous): **`self._authoritative_front_contracts.pop(("topstepx", bool(eff_live), canonical_root), None)`** (fail-closed invalidation — a previously valid entry never survives a later failed/inactive refresh!).
   - On `live_mode` change (`_reset_contracts_live_mode_locked`), scanner disable (`set_scanner_enabled(False)`), auth disconnect/logout, or `stop()`: clear affected entries in `self._authoritative_front_contracts`.
   - Manual `_explicit_contracts`, `_ws_contracts`, `meta_rows`, and opposite `live_mode` entries **never** enter `_authoritative_front_contracts`.

### 4.3. Unified Retirement Predicate & Scoped Post-Expiry `omitted_tail` Cap
1. **`_is_stream_provably_retired(provider, live_mode, contract_id, now_utc)` (used by `finalize_clean_shutdown_marker()`, `L3337-3342`):**
   Returns `True` iff ALL hold:
   - `provider == "topstepx"`,
   - `not self._journal_unreadable` and no active entry in `self._journal_entries` matches normalized `(provider, bool(live_mode), contract_id.strip().upper())`,
   - `(contract_id.strip().upper(), bool(live_mode))` is NOT in `tracked_pairs`,
   - `parsed := parse_canonical_topstepx_contract(contract_id)` is not `None` → `(canonical_root, y, m)`, AND
   - Either `is_contract_definitely_expired(contract_id, now_utc)` OR (`auth_cid := self._authoritative_front_contracts.get(("topstepx", bool(live_mode), canonical_root))` parses to `(canonical_root, y2, m2)` with `(y2, m2) > (y, m)`).
2. **`run_startup_integrity_barrier()` (`L3181-3267`) — Strictly Scoped Post-Expiry `omitted_tail` Cap (`DR-003` + `DR-NEW-001`):**
   - Precompute `tracked_pairs = {(c.contract_id.strip().upper(), bool(c.live_mode)) for c in self._contracts.values()}` and `journal_stream_scopes = {(jk.provider, bool(jk.live_mode), jk.contract_id.strip().upper()) for jk in journal_keys}`.
   - Compute `omitted_tail_horizon = expected_horizon`.
   - Apply the terminal-horizon cap **ONLY** inside the `omitted_spans` calculation (before `wm_end < omitted_tail_horizon and has_open_session_in_range(wm_end, omitted_tail_horizon, root_symbol=eff_root)`), leaving `expected_horizon` completely unchanged for `unknown_floor`, `partial_parquet`, `journal_close_intent`, and `dirty_startup_horizon_verify`, **iff ALL hold**:
     1. **`key.provider == "topstepx"`**,
     2. `not journal_unreadable`,
     3. `(key.contract_id.strip().upper(), bool(key.live_mode)) not in tracked_pairs`,
     4. `(key.provider, bool(key.live_mode), key.contract_id.strip().upper()) not in journal_stream_scopes`, AND
     5. `is_contract_definitely_expired(key.contract_id, startup_now)` is `True` (`terminal_utc = contract_terminal_horizon_utc(key.contract_id)`).
   - Then `omitted_tail_horizon = min(expected_horizon, terminal_utc)`.
   - **Exact Guarantee:** Guarantees zero redundant post-terminal **`omitted_tail`** additions after the delivery month ends (other safety reasons remain untouched and can still write protective fences). Zero SQLite fence deletion; `R04` (`context_service.py:1240-1269`) and mode-matched reactivation remain 100% fail-closed.
   - **Dec 29 vs Post-Jan 1 Timeline:** Unchanged from v3 (Dec 29 dirty boot #1 conservative pre-auth → fresh active `H27` resolution → clean shutdown writes `clean_shutdown.marker` → orderly reboot #2 adds `0` new rows; repeated Dec 29 dirty crashes conservatively retain fencing; post-Jan 1 dirty boots cap `omitted_tail` at `2027-01-01 00:00Z`).

---

## 5. Verification & Acceptance Criteria

1. **Part A (`DR-001`):** Existing `test_followup_f1_pad_helper_boundaries` & `test_followup_f1_history_and_live_1d_rest_end_pad` unchanged; all 9 early-close holidays (EST/EDT + `MGC`), admissibility table, non-session-close `02:00Z` (`max(span_e, min(eff_now, span_e + 4h))`), multiday span, and real pagination/normalization/adjacent-bar-filtering Dec 24 fixture.
2. **Part B (`DR-002`):** Isolated fake-clock trajectory verifying:
   - Clean empty strictly before `not_before_utc` (`20:00Z` on Dec 24 `CON.F.US.DA6.H27` sim) → deferred on Pass 1 & Pass 2,
   - Clean empty at `00:30Z` on Dec 24 (`> 23:00:00Z`, even though Part A target is `01:00Z`) → **NOT** deferred,
   - Uncertain mode/root (`live_mode=True` or `MGC` at `20:00Z`) → **NOT** deferred,
   - Deferral minted at `22:59:59Z` (1s before `23:00:00Z`) → UTC-bounded wait expires at `23:00:01Z` (does NOT outlive cutoff by 59s) and bucket is re-fetched immediately after `23:00:00Z`,
   - Repeat pass on direct component with an uncovered ready member → **NOT** deferred,
   - Older-only / adjacent-only nonempty response, carried timeout/write-failure deadline, budget-exhausted bucket, coalesced in-flight gap (`work_revision`), reconnect, generation change, real HTTP `429` (shared breaker), and `per_contract_recovery_enabled=False` global fallback.
   - Separate counts for watchdog launches, bucket REST attempts, and paired repairs.
3. **Part C (`DR-003`, `DR-004`, `DR-NEW-001`):**
   - Full canonical ID tests (`CON.F.US.MES.Z26`, `CON.F.US.EU6.H27`, rejecting `BAD.MES.Z26`).
   - Inactive singleton (`activeContract=False` in `resolve_contract`) does NOT populate `_authoritative_front_contracts` and does NOT waive `clean_shutdown.marker` veto.
   - Fresh resolution abandoned by generation/stop/mode change does NOT publish authority.
   - Previously valid selection followed by failed/inactive refresh **invalidates** `_authoritative_front_contracts` (fail-closed).
   - Non-TopstepX provider with TopstepX-looking `CON.F.US.MES.Z26` ID is NOT capped by the post-expiry `omitted_tail` rule.
   - First-time historical protection fixture (`DR-NEW-001`): retired `CON.F.US.MES.Z26` with no prior fence and pre-terminal deficit writes fence → `R04` refuses and same-mode reactivation activates dirty startup.
   - Dec 29 dirty boot → active `H27` resolution → clean shutdown marker → orderly reboot #2 (`0` new rows) AND post-Jan 1 dirty boot (`0` post-terminal `omitted_tail` rows).
   - Existing `test_htf_batch_recovery_and_dirty_scope.py` passes **unmodified**.
4. **Governance & Live Gate:** Update `docs/statecharts.md` and `docs/features/README.md`, pass full `pytest` + `verify-topstep-app` + exact-commit 2-pass `codex-room-review`, then (under separate authorization) run port `8001` live verification.
