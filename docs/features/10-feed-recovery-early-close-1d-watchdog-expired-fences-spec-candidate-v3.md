# CANDIDATE REVISION v3 (Final Review Round 2) — Spec 10: Feed Recovery Stability

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v3; preserves v1 and v2 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`
- **Resolves:** `DR-001` (closed, wording tightened), `DR-002` (reason-preserving deferral + cross-pass truth table), `DR-003` (strict ID grammar + authoritative front selection + Dec 29 timeline), `DR-004` (closed, durable deletion excluded), `DR-NEW-001` (first-time historical integrity protection + terminal horizon cap)
- **Affected Modules:**
  - `backend/app/engine/session_calendar.py`
  - `backend/app/engine/instruments.py`
  - `backend/app/services/live_feed_service.py`
  - `backend/tests/test_daily_alignment_and_orphan_repair.py`
  - `backend/tests/test_htf_batch_recovery_and_dirty_scope.py` (existing assertions preserved unmodified; new tests added)
  - `docs/statecharts.md` & `docs/features/README.md` (updated in implementation commit per `AGENTS.md`)

---

## 1. Problem Statement & Scope Boundaries

Observed live on `2026-12-28`: `Feed: RECOVERING`, `Scanner: DEGRADED (3/7)` (`MES.H27`, `MNQ.H27`, `MGC.G27` = `LIVE`; `DA6.H27`, `BP6.H27`, `EU6.H27`, `MYM.H27` cycling indefinitely between `RECOVERING` and `DEGRADED`).

1. **Part A (`DR-001`):** `pad_open_1d_rest_end_ts()` (`session_calendar.py:428-439`) adds `+4h`, which misses TopstepX's daily bar cutoff on all 9 CME early-close holidays.
2. **Part B (`DR-002`):** `watchdog_degraded_retry` (`live_feed_service.py:16964-16985`) re-launches recovery every `15.0s` even when every remaining blocker for a `DEGRADED` contract is a proven publication-pending `60s` barrier cooldown.
3. **Part C (`DR-003`, `DR-004`, `DR-NEW-001`):** `finalize_clean_shutdown_marker()` (`live_feed_service.py:3337-3342`) scans `startup_pending_fences` globally without excluding provably retired contracts, permanently blocking `clean_shutdown.marker` and causing repeated dirty boots to extend `omitted_tail` fences indefinitely past contract delivery.

### Locked Scope & Owner Decisions
- **Read-Only Prop Firm:** Zero `/api/Order/*`, `/api/Position/*`, or `/hubs/user` usage.
- **Retention & Exclusion of Durable Deletion (`DR-004`, Owner Approved `2026-12-29`):** Durable deletion of existing `startup_pending_fences` rows is **excluded** from this cycle. Existing SQLite fence rows, `coverage_intervals`, `watermarks`, and Parquet bars remain 100% intact, preserving `R04` (`context_service.py:1240-1269`), Replay/Backtest (`F08`), mode-matched reactivation (`test_htf_batch_recovery_and_dirty_scope.py:1049-1125`), and lossless `git revert`.
- **Gate V1 Scope Clarification (`DR-001` / `V2-07`):** Gate V1 (`CON.F.US.DA6.H27`, `live=False`, `2026-12-24`, `startTime=2026-12-23T23:00:00Z`, `1d`, `includePartialBar=False`) empirically established the **historical request-end threshold** for that series/session (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`). Real-time publication latency, EDT, other roots, live mode, and adjacent ordinary sessions are NOT claimed as empirically proven by Gate V1 and remain covered by conservative fallback (Part B) and deterministic fixtures (Section 5).

---

## 2. Part A — Session-Anchored `pad_open_1d_rest_end_ts` (`DR-001`)

**File:** `backend/app/engine/session_calendar.py` (`L428-L439`)

### Algorithm
When `tf == "1d"` and `has_open_session_in_range(span_s, span_e, root_symbol=root_symbol)`:
1. Baseline `target_end = span_e + 4 * 3600`.
2. Inspect CME Globex sessions intersecting `[span_s, span_e)` for `root_symbol` and find the latest open session with `schedule.close_utc <= span_e` (if any).
3. If found, compute:
   `session_midnight_plus_buffer = ((last_closed_close_utc - 1) // 86400 + 1) * 86400 + 3600`
   and set `target_end = max(target_end, session_midnight_plus_buffer)`.
4. Return `max(span_e, min(eff_now, target_end))`.
5. Otherwise (non-`1d`, `span_e <= span_s`, or no open session in `[span_s, span_e)`), return `span_e`.

### Admissibility Table (Governing Contract)
Let `T = target_end` (e.g., `2026-12-25 01:00:00Z` for `span_e = 2026-12-24 18:15:00Z`) and `C_hist` = historical request-end threshold observed in Gate V1 for `DA6.H27` sim Dec 24 (`23:00:00Z` exclusive):

| `eff_now` / Range Regime | Returned `req_end` | Invariant |
|---|---|---|
| `eff_now < span_e` | `span_e` | Helper never shrinks below `span_e`. |
| `span_e <= eff_now < T` | `eff_now` | Clamped to `eff_now` (no future query). |
| `eff_now >= T` | `T` | Full buffered window (`01:00:00Z` next UTC day for early closes; `02:00Z` EST / `01:00Z` EDT for normal closes). |
| Non-session-close open-day end (no session with `close_utc <= span_e` in span, e.g., `span_e = 02:00Z`) | `max(span_e, min(eff_now, span_e + 4 * 3600))` | Preserves original `+4h` bound and original-range floor; zero +23h overfetch. |
| Closed span (break, weekend, full holiday, empty) or `tf != "1d"` | `span_e` | Unpadded no-op. |

- **Storage & Normalization Unchanged:** Only REST `end_ts` and `_validate_rest_bars(..., interval_end=req_end)` change. Existing `MGC`/live-mode fail-closed normalization, `span_s <= b.time < span_e` filtering, and `TRUNCATED`/malformed-bar fail-closed rules remain unchanged.

---

## 3. Part B — Reason-Preserving Watchdog Cooldown Deferral (`DR-002`)

**File:** `backend/app/services/live_feed_service.py`

### 3.1. Reason-Carrying Cooldown Model
Replace/augment bare `float` values in `c_state.derived_15m_barrier_cooldowns: dict[tuple[str, int, int], BarrierCooldownEntry]` with:
```python
@dataclass(frozen=True, slots=True)
class BarrierCooldownEntry:
    expires_mono: float
    reason: Literal["publication_pending", "non_deferrable"]
    expected_ready_utc: int | None  # target_end for publication_pending; None otherwise
```
*(All existing callers reading cooldown expiry inspect `entry.expires_mono`; all existing bucket-local cooldown suppression semantics remain unchanged.)*

### 3.2. Strict Positive Eligibility for `"publication_pending"`
A `1d` bucket `(b_s, b_e)` fetched via `_fetch_1d_bucket()` is classified as `"publication_pending"` **ONLY IF ALL 4 hold**:
1. **Clean genuinely empty response:** No exception, `not page_res.truncated`, `len(issues) == 0`, AND **`len(page_res.raw_bars) == 0`** (explicitly excludes nonempty pages containing only older bars, adjacent-only later bars, or malformed/mismatched bars).
2. **Pre-buffer timing predicate:** `target_end = pad_open_1d_rest_end_ts("1d", b_s, b_e, eff_now=10**12, root_symbol=c_state.root_symbol)` (the unclamped buffered target for `(b_s, b_e)`) satisfies **`eff_now < target_end`** (i.e., the request was clamped by `eff_now` prior to the buffered session cutoff). An empty response when `eff_now >= target_end` is **NEVER** `"publication_pending"` — it is classified `"non_deferrable"`.
3. **No unattempted ready members in a direct intent component (`L13121-13156`):**
   - For a single finite fence bucket `(b_s, b_e)`: tagged `"publication_pending"` with `expected_ready_utc = target_end`.
   - For a direct `1d` journal intent component `comp_buckets` (`len >= 1`): if bucket `idx` fails with `"publication_pending"`, ONLY bucket `idx` has been observed; if any **unattempted** member exists (`idx + 1 < len(comp_buckets)`), ALL buckets in `comp_buckets` are stamped `"non_deferrable"` and `has_actionable_non_cooldown_work = True` (watchdog does NOT slow down). Only when `len(comp_buckets) == 1` (or every preceding bucket succeeded and the final bucket `idx == len(comp_buckets) - 1` is `"publication_pending"`) may the component's cooldown carry `"publication_pending"`.
4. **All other failure modes are strictly `"non_deferrable"`:** Non-429 transport/timeout exceptions, `truncated=True`, `len(issues) > 0`, `len(page_res.raw_bars) > 0` with `len(matching) != 1` (older-only / adjacent-only / duplicate), empty response with `eff_now >= target_end`, failed certified write (`rc is None`), and all intraday `15m`-derived barrier cooldowns (unless proven empty pre-horizon; conservatively tagged `"non_deferrable"` by default).

### 3.3. Cross-Pass Outcome / Eligibility Truth Table

| Observed Condition During Recovery Pass (Pass 1 or Repeat Pass 2+) | Cooldown Stored / Carried | `has_actionable_non_cooldown_work` | Eligible for Watchdog Deferral? |
|---|---|---|---|
| Pass 1: `1d` fetch returns `len(raw_bars)==0`, clean, `eff_now < target_end`, no unattempted component members | `("publication_pending", exp, target_end)` | `False` (if no other blocker) | **YES** (deadline = `exp`) |
| Pass 2+: Skipped active cooldown with `reason == "publication_pending"` AND `eff_now < entry.expected_ready_utc` | Preserved unchanged | `False` (if no other blocker) | **YES** (deadline = `entry.expires_mono`) |
| Pass 2+: Skipped active cooldown with `reason == "publication_pending"` BUT `eff_now >= entry.expected_ready_utc` | Expired/cleared & re-attempted (or treated non-deferrable) | **`True`** | **NO** (normal watchdog cadence) |
| Pass 1: `len(raw_bars) == 0` when `eff_now >= target_end` (post-cutoff empty historical response) | `("non_deferrable", exp, None)` | **`True`** | **NO** |
| Pass 1: Nonempty `raw_bars` containing only older or adjacent later bar (`len(matching) == 0`) | `("non_deferrable", exp, None)` | **`True`** | **NO** |
| Pass 1: Direct component with `idx + 1 < len(comp_buckets)` unattempted | `("non_deferrable", exp, None)` | **`True`** | **NO** |
| Pass 1 or 2+: Non-429 transport/timeout, `truncated`, validation `issues`, or certified write failure (`rc is None`) | `("non_deferrable", exp, None)` | **`True`** | **NO** |
| Pass 2+: Skipped active cooldown with `reason == "non_deferrable"` | Preserved unchanged | **`True`** | **NO** *(bucket-local cooldown still applies inside stage; watchdog stays on normal `15s` cadence)* |
| Pass 1 or 2+: Budget-exhausted eligible bucket, unmatched fence, non-cooldown close intent, `local_overflowed`, drain/readiness failure, stranded batch target | N/A | **`True`** | **NO** |
| Pass 1 or 2+: Real HTTP `429` | N/A (shared `_rate_limit_cooldown_until_mono`) | **`True`** | **NO** (governed by shared 429 breaker) |
| In-flight arrival (fresh OR coalesced into existing `affected_intervals`/`unhealed_gap_starts`) during `await` | `c_state.work_revision` bumped | Invalidates deferral | **NO** (immediate wake-up on normal cadence) |

### 3.4. Lifecycle Ownership, Finalization & Watchdog Predicate
- `ContractFeedRuntime` adds `work_revision: int = 0`, `degraded_barrier_wait_until_mono: float | None = None`, `degraded_barrier_wait_work_rev: int | None = None`, `degraded_barrier_wait_gen_pair: tuple[int, int] | None = None`.
- `work_revision` increments on every gap/interval arrival (even when coalesced into an existing interval), journal/fence addition, `local_overflowed`, and reconnect/subscription reset.
- At single, scoped (`_run_contract_recovery_impl`), and batch (`_launch_degraded_batch_recovery`) finalization when `c_state.state == "DEGRADED"`: set `degraded_barrier_wait_until_mono = min(eligible_deadlines)` **iff** `not has_actionable_non_cooldown_work` AND `bool(eligible_deadlines)` AND `c_state.work_revision == pass_start_work_rev` AND `(self._generation, c_state.generation) == gen_pair`. Clear all three wait fields to `None` on every exception, cancellation, stranded batch target, generation change, reconnect, takeover, or transition to `LIVE`/`DISCONNECTED`.
- In `watchdog_degraded_retry` (`L16964-16985`), for `per_contract_recovery_enabled=True`: defer `c_state` while all three bindings match and `now_mono < degraded_barrier_wait_until_mono`. Earliest eligible retry is the first watchdog tick after `max(last_degraded + retry_interval, degraded_barrier_wait_until_mono, rate_limit_cooldown)`.
- **Global Rollback Mode (`per_contract_recovery_enabled=False`):** Explicitly retains existing global watchdog scheduling unchanged (no global deferral).
- **Expected Reduction:** Analytically up to ~4× fewer scheduled watchdog launch opportunities under default `60s / 15s` cadence when solely blocked by `"publication_pending"`. WAL, tick-latency, and WS `4008` effects remain live-gate hypotheses.

---

## 4. Part C — Strict Grammar, Authoritative Selection & First-Time Historical Protection (`DR-003`, `DR-004`, `DR-NEW-001`)

### 4.1. Strict Canonical TopstepX ID Grammar (`backend/app/engine/instruments.py`)
```python
_CANONICAL_TOPSTEPX_CONTRACT_RE = re.compile(
    r"^CON\.F\.US\.([A-Z0-9]+)\.([FGHJKMNQUVXZ])([0-9]{2})$"
)
```
1. `parse_canonical_topstepx_contract(contract_id: str) -> tuple[str, int, int] | None`:
   - Normalizes `cid = contract_id.strip().upper()`, matches `_CANONICAL_TOPSTEPX_CONTRACT_RE` (exact 5 segments; rejects `BAD.MES.Z26`, malformed prefixes, unknown roots, or extra segments).
   - Resolves `raw_root` strictly via `INSTRUMENTS` or `ROOT_SYMBOL_ALIASES` (`EU6 -> 6E`, `BP6 -> 6B`, `DA6 -> 6A`). Unknown roots return `None`.
   - Returns `(canonical_root, 2000 + int(yy), _CME_MONTH_CODE[month_char])`.
2. `contract_terminal_horizon_utc(contract_id: str) -> int | None`:
   - Returns `first_of_next_month_utc(year, month)` (UTC epoch seconds for `00:00:00Z` on the 1st of the month following delivery, e.g., `CON.F.US.MES.Z26` → `2027-01-01 00:00:00Z`), or `None` if `parse_canonical_topstepx_contract` returns `None`.
3. `is_contract_definitely_expired(contract_id: str, now_utc: int) -> bool`:
   - Returns `True` iff `terminal := contract_terminal_horizon_utc(contract_id)` is not `None` and `now_utc >= terminal`.

### 4.2. Authoritative Front-Selection Provenance (`backend/app/services/live_feed_service.py`)
- Add `self._authoritative_front_contracts: dict[tuple[str, bool, str], str] = {}` keyed by `(provider="topstepx", live_mode, canonical_root) -> cid`.
- **Provenance Rule:** Updated **ONLY** in `_resolve_scanner_contracts_map` (`L3579-3605`) for symbols where `await self._rest.resolve_symbol(sym, live=eff_live)` **succeeded without error** and returned a canonical `cid` whose `parse_canonical_topstepx_contract(cid)` matches `canonical_root`.
- **Excluded Sources:**
  - Stale fallback entries preserved on resolution error (`L3597-3601`) do **NOT** write to `_authoritative_front_contracts` (they stay in `self._contracts` solely for live subscription continuity).
  - Manual registrations (`_explicit_contracts`) and WS subscriptions (`_ws_contracts`) do **NOT** write to `_authoritative_front_contracts` (a manual far-month subscription never proves rollover of a still-current front contract).
  - Persisted `dataset_metadata` (`meta_rows`), Parquet scans, and opposite `live_mode` entries are **NEVER** used as rollover proof.
- **Unified Same-Scope Retirement Predicate `_is_stream_provably_retired(provider, live_mode, contract_id, now_utc)`:**
  Returns `True` iff ALL hold:
  1. `provider == "topstepx"`,
  2. `not self._journal_unreadable` and no active entry in `self._journal_entries` matches `(provider, live_mode, contract_id)`,
  3. `(contract_id, live_mode)` is NOT currently in `self._contracts`,
  4. `parsed := parse_canonical_topstepx_contract(contract_id)` is not `None` → `(canonical_root, y, m)`, AND
  5. Either:
     - `is_contract_definitely_expired(contract_id, now_utc)`, OR
     - `auth_cid := self._authoritative_front_contracts.get(("topstepx", bool(live_mode), canonical_root))` is not `None`, parses to `(canonical_root, y2, m2)`, and `(y2, m2) > (y, m)`.

### 4.3. First-Time Historical Integrity Protection Rule (`DR-NEW-001`) & Lifecyle Timeline (`DR-003`)

#### Rule 1: `run_startup_integrity_barrier()` (`L2983-3274`) — Terminal Horizon Cap (Zero First-Time Deficit Suppression)
- **NEVER suppress:** `unknown_floor`, `partial_parquet`, `journal_close_intent`, `dirty_startup_horizon_verify`, or any `omitted_tail` sub-span before `terminal_horizon_utc`.
- **Reason- and Range-Specific Rule for `omitted_tail`:**
  - For any stream where `is_contract_definitely_expired(key.contract_id, startup_now)` is `True` (and `key` is not in `self._contracts` and not in `journal_keys` and `not journal_unreadable`), compute `terminal_utc = contract_terminal_horizon_utc(key.contract_id)`.
  - Cap ONLY the `omitted_tail` upper bound to `tail_horizon = min(expected_horizon, terminal_utc)`.
  - **Consequence:**
    - If a retired dataset has an unverified **pre-retirement deficit** (`wm_end < terminal_utc`, with no prior fence), `[wm_end, terminal_utc)` is **STILL fenced** as `omitted_tail` → `R04` (`context_service.py:1240-1269`) and mode-matched reactivation fail closed!
    - If `wm_end >= terminal_utc` (all delivery-month bars already covered), `omitted_spans = []` → **0 redundant post-delivery rows** are ever generated on any future dirty boot.
    - If `wm_end < terminal_utc` and the `(wm_end, terminal_utc, "omitted_tail")` row already exists, `existing_by_key` deduplication (`L3264`) prevents adding duplicate rows on repeated dirty boots.
- **Valid-marker early return, fence-only keys, and `journal_unreadable`:** Preserved identically; fence-only keys use the same normalized `(provider, live_mode, contract_id)` key.

#### Rule 2: `finalize_clean_shutdown_marker()` (`L3337-3342`) — Conservative Marker Eligibility
- Preserves all existing checks (`_storage_unhealthy`, `_journal_unreadable`, `_journal_entries`, `_pending_close_ack`, active writers, queues, overflow).
- Evaluates managed-TF rows in `self._sqlite._get_startup_pending_fences_sync()`, excluding **only** rows where `_is_stream_provably_retired(f.provider, bool(f.live_mode), f.contract_id, now_utc)` is `True`.
- Untracked *current*, *ambiguous*, *malformed*, or *wrong-mode* managed fences continue to veto `clean_shutdown.marker`.
- Writing `clean_shutdown.marker` does **NOT** delete or bypass SQLite fences: historical `R04` readers (`context_service.py:1240-1269`) and same-mode reactivation (`_refresh_dirty_startup_active`) still inspect `startup_pending_fences` directly and fail closed.

#### Rule 3: Explicit Lifecycle Timeline (Dec 29 Before Expiry vs Post-Jan 1)
| Boot Trajectory | Auth / `_authoritative_front_contracts` State | `Z26` Behavior (Exact Guarantee) |
|---|---|---|
| **Dec 29 Dirty Boot #1** (cold boot before `main.py:371` auth) | Empty (`Z26` still inside Dec 2026) | Conservative: existing `run_startup_integrity_barrier()` runs normally (zero premature suppression without authority). |
| **Dec 29 Runtime Auth + Fresh Scanner Resolution** | Populated: `("topstepx", False, "MES") -> "CON.F.US.MES.H27"` | `Z26` is now provably superseded in same scope. |
| **Dec 29 Orderly Shutdown** (`finalize_clean_shutdown_marker`) | Populated | `Z26` fences excluded from marker veto → **`clean_shutdown.marker` written**. |
| **Dec 29 Orderly Reboot #2** | Valid marker (`marker_valid=True`) | Early return → **0 new `Z26` rows created**. |
| **Dec 29 Repeated Dirty Crash #2** (before Jan 1, no clean shutdown) | Empty at cold boot (`Z26` still inside Dec 2026) | **Explicitly narrowed conservative guarantee:** dirty boot before Jan 1 conservatively fences up to `startup_now` because no authoritative selection exists pre-auth. |
| **Post-Jan 1 (`>= 2027-01-01 00:00Z`) Dirty Boot #1 & #2** | Empty at cold boot, `is_contract_definitely_expired(Z26) == True` | `omitted_tail` capped at `2027-01-01 00:00Z`: pre-expiry deficits still fenced for `R04`; **0 post-delivery rows created** across repeated dirty boots. |

---

## 5. Verification & Acceptance Criteria

### 5.1. Automated Tests (`pytest`, isolated fixtures)
1. **Part A (`DR-001`):**
   - Existing `test_followup_f1_pad_helper_boundaries` & `test_followup_f1_history_and_live_1d_rest_end_pad` pass unchanged.
   - Admissibility table tests across `< span_e`, `span_e..T`, `>= T`, non-session-close open-day `02:00Z` (`max(span_e, min(eff_now, span_e + 4h))`), multiday spans, all 9 CME early-close holidays (EST/EDT + `MGC`), and `MGC`/live-mode fail-closed normalization.
   - Real pagination/normalization/adjacent-bar-filtering fixture for Dec 24 proving only the target fence clears while adjacent bars filter cleanly and malformed/truncated responses fail closed.
2. **Part B (`DR-002`):**
   - Same fake-clock trajectory covering: (a) true pre-cutoff empty response (`len(raw_bars)==0`, `eff_now < target_end`) → deferred across Pass 1 and Pass 2; (b) empty response after cutoff (`eff_now >= target_end`) → NOT deferred; (c) adjacent-only / older-only response → NOT deferred; (d) carried timeout / write-failure deadline → NOT deferred on Pass 1 or Pass 2; (e) direct component with ready unattempted member → NOT deferred; (f) fresh AND coalesced intraday gap arriving via normal ingestion during `await` → `work_revision` invalidates deferral; (g) generation change, reconnect, stranded batch target, real HTTP `429` (shared breaker), healthy contracts unaffected, and `per_contract_recovery_enabled=False` global fallback.
   - Separate assertions for watchdog launch count, REST attempts, and paired repairs.
3. **Part C (`DR-003`, `DR-004`, `DR-NEW-001`):**
   - Strict grammar tests rejecting `BAD.MES.Z26`, unknown roots, and malformed IDs while supporting `EU6/BP6/DA6`.
   - Lifespan ordering tests: Dec 29 dirty boot #1 → auth/fresh scanner resolution → clean shutdown marker → orderly reboot #2 (0 new `Z26` rows); Dec 29 dirty boot #1 → dirty boot #2 (conservative behavior documented); post-Jan 1 dirty boot #1 & #2 (0 post-delivery rows).
   - Negative authority tests: stale scanner error fallback, manual far-month subscription, historical-only `meta_rows`, wrong mode/provider, untracked current series, fence-only key, corrupt/active journal.
   - **First-time historical protection fixture (`DR-NEW-001`):** Retired `Z26` dataset with **no** prior fence and a pre-retirement deficit (`wm_end < terminal_utc`, or `unknown_floor`/`partial_parquet`) → dirty startup writes the integrity fence → `ChartContextService` (`R04`) refuses evaluation and mode-matched reactivation activates dirty startup, even after a clean process marker.
   - Existing `test_htf_batch_recovery_and_dirty_scope.py` passes **unmodified**.

### 5.2. Post-Implementation Gates
- Update `docs/statecharts.md` and `docs/features/README.md` in the implementation commit.
- Run full applicable `pytest`, `verify-topstep-app`, and exact-commit 2-pass `codex-room-review`.
- Separate authorized port `8001` live verification: confirm `BP6.H27`, `DA6.H27`, `EU6.H27`, `MYM.H27` fences drop to `0`, `Feed: LIVE` / `Scanner: LIVE (7/7)`, retained `Z26` row count unchanged across clean-marker reboot, and separate 15-minute observation of WAL/latency/4008.
