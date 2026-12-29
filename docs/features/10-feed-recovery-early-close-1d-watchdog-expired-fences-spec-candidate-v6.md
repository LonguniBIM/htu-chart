# CANDIDATE REVISION v6 (Final Narrowed Scope — DR-002 Deferred, DR-003 Stop-Completion Receipt Added) — Spec 10: Feed Recovery Stability

- **Status:** `READY_FOR_FINAL_REVIEW` (Candidate v6; preserves v1–v5 untouched)
- **Cycle ID:** `TP-20261229-01`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65`
- **Owner Scope Decision (`2026-12-29`):**
  - **In Scope:** Part A (`DR-001` — closed at design stage) and Part C (`DR-003` with fail-closed stop-completion receipt, `DR-004` — closed, `DR-NEW-001` — closed).
  - **Deferred Out of Cycle:** Part B (`DR-002` — watchdog cooldown deferral) is **explicitly deferred** to a future cycle. Existing `watchdog_degraded_retry`, `derived_15m_barrier_cooldowns`, shared HTTP `429` breaker, and global recovery semantics remain **100% untouched** in this cycle.
  - **Separate Follow-Up Cycle:** Stuck-degraded diagnostics, Telegram alert, and UI `Retry Recovery` button will be scoped as an independent follow-up task after this fix ships and passes port `8001` verification.
- **Affected Modules:**
  - `backend/app/engine/session_calendar.py`
  - `backend/app/engine/instruments.py`
  - `backend/app/services/live_feed_service.py`
  - `backend/app/main.py` (`L388–424` shutdown completion gate)
  - `backend/tests/test_daily_alignment_and_orphan_repair.py`
  - `backend/tests/test_htf_batch_recovery_and_dirty_scope.py` (existing assertions preserved unmodified; new tests added)
  - `docs/statecharts.md` & `docs/features/README.md` (updated in implementation commit per `AGENTS.md`)

---

## 1. Locked Scope & Invariants

- **Read-Only Prop Firm:** Zero `/api/Order/*`, `/api/Position/*`, or `/hubs/user` usage.
- **Retention & Exclusion of Durable Deletion (`DR-004`, Owner Approved `2026-12-29`):** Durable deletion of existing `startup_pending_fences` rows is **excluded**. Existing SQLite fence rows, `coverage_intervals`, `watermarks`, and Parquet bars remain 100% intact, preserving `R04` (`context_service.py:1240-1269`), Replay/Backtest (`F08`), mode-matched reactivation (`test_htf_batch_recovery_and_dirty_scope.py:1049-1125`), and lossless `git revert`.
- **Gate V1 Scope (`DR-001` / `V2-07`):** Empirically established the **historical request-end threshold** for `CON.F.US.DA6.H27`, `live=False`, `2026-12-24` EST early-close (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`). Real-time publication latency, EDT, other roots, live mode, and adjacent ordinary sessions are NOT claimed from Gate V1.
- **Watchdog Scheduling Unchanged (`DR-002` Deferred):** Zero changes to `watchdog_degraded_retry`, `derived_15m_barrier_cooldowns`, `_fetch_1d_bucket` retry cadence, or global recovery scheduling in this cycle.

---

## 2. Part A — Session-Anchored `pad_open_1d_rest_end_ts` (`DR-001` — Settled, Unchanged)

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

- Request padding affects only REST `end_ts` and `_validate_rest_bars(..., interval_end=req_end)`; existing `MGC`/live-mode normalization, `span_s <= b.time < span_e` filtering, and fail-closed validation remain unchanged.

---

## 3. Part B — Watchdog Cooldown Deferral (`DR-002` — Explicitly Deferred)

- **Status:** `DEFERRED_TO_FUTURE_CYCLE` by Owner decision (`2026-12-29`).
- **Rationale:** Part A (`DR-001`) eliminates the live early-close `1d` deadlock across all 5 callers and all 9 CME early-close holidays. Implementing watchdog deferral restricted to one historical date adds ~70 LOC of state-machine complexity without future holiday benefit; broader throttling requires prospective read-only captures or an explicit bounded backoff policy in a separate cycle.
- **Code Impact in This Cycle:** None. Existing watchdog scheduling, `derived_15m_barrier_cooldowns`, and shared HTTP `429` circuit breaker remain untouched.

---

## 4. Part C — Active-Only Selection, Fail-Closed Stop-Completion Receipt & Scoped Post-Expiry Cap (`DR-003`, `DR-004`, `DR-NEW-001`)

### 4.1. Strict Canonical TopstepX ID Grammar (`backend/app/engine/instruments.py`)
```python
_CANONICAL_TOPSTEPX_CONTRACT_RE = re.compile(
    r"^CON\.F\.US\.([A-Z0-9]+)\.([FGHJKMNQUVXZ])([0-9]{2})$"
)
```
- `parse_canonical_topstepx_contract(contract_id: str) -> tuple[str, int, int] | None`: exact 5-segment match + canonical root via `INSTRUMENTS` / `ROOT_SYMBOL_ALIASES` (`EU6->6E`, `BP6->6B`, `DA6->6A`). Rejects `BAD.MES.Z26`, malformed IDs, and unknown roots.
- `contract_terminal_horizon_utc(contract_id: str) -> int | None`: `first_of_next_month_utc(year, month)` (e.g., `CON.F.US.MES.Z26` → `2027-01-01 00:00:00Z`), or `None`.
- `is_contract_definitely_expired(contract_id: str, now_utc: int) -> bool`: `terminal is not None and now_utc >= terminal`.

### 4.2. Active-Only Staged Authority & Committed Invalidation (`backend/app/services/live_feed_service.py`)
1. **Staged Resolution in `_resolve_scanner_contracts_map(eff_live)` (`L3579-3605`):**
   - Mutates zero instance state. Stages local `staged_auth_fronts[canonical_root] = cid` **ONLY** when `resolve_symbol(sym, live=eff_live)` succeeded without error, **`matched.get("activeContract") is True`** (rejecting `rest_client.py:118-119` inactive singleton), and `parse_canonical_topstepx_contract(cid)` matches `canonical_root`.
2. **Committed Publication & Fail-Closed Invalidation Under `self._hub_lifecycle_lock`:**
   - Committed **ONLY** at both generation-checked scanner commit points (`L3637-3665`, `L4133-4155`) after verifying generation, running/stopping, enabled, and auth-mode checks.
   - Any configured symbol that fails refresh, returns an inactive singleton, or is missing/ambiguous is **popped** from `self._authoritative_front_contracts` for that mode (fail-closed; subscription fallback stays decoupled).
   - Mode changes (`_reset_contracts_live_mode_locked`), scanner disable (`set_scanner_enabled(False)`), and auth disconnect/logout immediately clear affected entries in `self._authoritative_front_contracts`.

### 4.3. Fail-Closed Stop-Completion Receipt (`stop()` `L4573-4618` + `main.py:388-424` + `finalize_clean_shutdown_marker()` `L3308-3343`)
```python
@dataclass(frozen=True, slots=True)
class ShutdownAuthorityReceipt:
    boot_id: str
    stop_seq: int
    stop_completed: bool
    fronts: Mapping[tuple[str, bool, str], str]
```
1. **Initialization & `start()`:** `self._stop_seq: int = 0`, `self._shutdown_authority_receipt: ShutdownAuthorityReceipt | None = None`. `start()` unconditionally clears `self._authoritative_front_contracts.clear()` and `self._shutdown_authority_receipt = None`.
2. **Inside `LiveFeedService.stop(write_clean_marker: bool = ...)`:**
   - **Step 1 (Invalidate prior receipt & freeze scanner):** Immediately set `self._shutdown_authority_receipt = None`, `self._stopping = True`, and bump `self._scanner_generation += 1` (preventing any in-flight async scanner resolution from committing).
   - **Step 2 (Stage locally only — NOT yet consumable):** Under `self._hub_lifecycle_lock`, capture a **local variable** `staged_fronts = dict(self._authoritative_front_contracts)` (only if `not self._storage_unhealthy` and `not self._journal_unreadable`, else `None`), and immediately clear the live mutable `self._authoritative_front_contracts.clear()`. At this point `self._shutdown_authority_receipt` is still **`None`**.
   - **Step 3 (Guarded teardown):** Run all existing `stop()` teardown steps (hub stop, tick tasks, corrupt commit tasks, quarantine worker) inside `try ... except BaseException: self._shutdown_authority_receipt = None; raise`.
   - **Step 4 (Publish completion receipt ONLY after teardown succeeds):** After all teardown completes normally with zero exception or cancellation:
     ```python
     self._stop_seq += 1
     if staged_fronts is not None and not self._storage_unhealthy and not self._journal_unreadable:
         self._shutdown_authority_receipt = ShutdownAuthorityReceipt(
             boot_id=self._boot_id,
             stop_seq=self._stop_seq,
             stop_completed=True,
             fronts=MappingProxyType(staged_fronts),
         )
     ```
   - **Step 5 (Inline path `stop(write_clean_marker=True)`, `L4617-4618`):** Calls `await self.finalize_clean_shutdown_marker()`, which validates and consumes `self._shutdown_authority_receipt` and clears it to `None` in `finally`.
3. **App Lifespan Path (`backend/app/main.py:388-424`):**
   - Compute `live_stop_completed = (live_stop_task in done_live and not live_stop_task.cancelled() and live_stop_task.exception() is None)`.
   - Gate marker finalization on **BOTH** feed-stop completion AND clean executor drain:
     ```python
     if live_stop_completed and drain_res.status == "QUIESCED_CLEAN":
         shared_executor.shutdown(wait=False, cancel_futures=False)
         await live_feed_service.finalize_clean_shutdown_marker()
         sqlite_store.close()
     else:
         live_feed_service.discard_shutdown_authority_receipt()
         ...
     ```
   - **Defense in Depth:** Even if `finalize_clean_shutdown_marker()` were invoked directly after a cancelled, timed-out, or failed `stop()`, `self._shutdown_authority_receipt` is `None` (never published before teardown finished), so `_is_stream_provably_retired` receives empty authority `{}` and `Z26` conservatively vetoes `clean_shutdown.marker`!
4. **Inside `finalize_clean_shutdown_marker()` (`L3308-3343`):**
   - In a `try ... finally: self._shutdown_authority_receipt = None` block:
   - Preserves all existing checks (`_storage_unhealthy`, `_journal_unreadable`, `_journal_entries`, `_pending_close_ack`, active writers, queues, overflow).
   - Obtains `auth_fronts`: uses `receipt.fronts` **ONLY** when `receipt := self._shutdown_authority_receipt` is not `None`, `receipt.stop_completed is True`, `receipt.boot_id == self._boot_id`, and `receipt.stop_seq == self._stop_seq`; otherwise `{}` (empty when called while stopped without a valid receipt; or live `_authoritative_front_contracts` only if called directly while `not self._stopping`).
   - Excludes a managed-TF fence row from the marker veto **only** when `_is_stream_provably_retired(f.provider, bool(f.live_mode), f.contract_id, now_utc, auth_fronts=auth_fronts)` returns `True`.

### 4.4. Scoped Post-Expiry `omitted_tail` Cap (`DR-003`, `DR-004`, `DR-NEW-001` — Settled, Unchanged)
- In `run_startup_integrity_barrier()` (`L3181-3267`), cap ONLY `omitted_spans` upper bound to `min(expected_horizon, terminal_utc)` when `key.provider == "topstepx"`, `not journal_unreadable`, normalized `(contract_id, live_mode)` not in `tracked_pairs`, normalized `(provider, live_mode, contract_id)` not in `journal_stream_scopes`, and `is_contract_definitely_expired(key.contract_id, startup_now)`.
- Zero SQLite fence deletion; `R04` (`context_service.py:1240-1269`) and mode-matched reactivation remain 100% fail-closed.

---

## 5. Verification & Acceptance Criteria

1. **Part A (`DR-001`):** Existing `test_followup_f1_pad_helper_boundaries` & `test_followup_f1_history_and_live_1d_rest_end_pad` unchanged; all 9 CME early-close holidays (EST/EDT + `MGC`), admissibility table, non-session-close `02:00Z`, multiday span, and real pagination/normalization/adjacent-bar-filtering Dec 24 fixture.
2. **Part C (`DR-003`, `DR-004`, `DR-NEW-001`):**
   - **App lifespan cancelled/timed-out feed-stop with clean executor drain (`DR-003` discriminating check):** Stage valid `CON.F.US.MES.H27` authority, pause `stop()` teardown on an async seam *after* local capture, force feed-stop timeout/cancellation (`main.py:398–409`) while `executor_arbiter` returns `QUIESCED_CLEAN` and queue/journal guards are clean → assert **0 marker writes** and `_shutdown_authority_receipt is None` (unusable).
   - **App lifespan clean shutdown success:** `stop(write_clean_marker=False)` completes + `QUIESCED_CLEAN` → `finalize_clean_shutdown_marker()` writes `clean_shutdown.marker` with pre-expiry `CON.F.US.MES.Z26` and committed active `CON.F.US.MES.H27` → reboot #2 sees `marker_valid=True` (`0` new rows), `Z26` fences retained, `R04` refuses `Z26`.
   - **Inline `stop(write_clean_marker=True)`:** writes marker and clears `_shutdown_authority_receipt` afterward; if teardown raises before completion, receipt stays `None` and no marker is written.
   - **Authority & scope checks:** inactive singleton (`activeContract=False`), abandoned async resolution (generation/stop mismatch), lost authority before `stop()` (failed refresh / logout / mode change), failed executor drain, non-TopstepX provider with `CON.F.US.MES.Z26` text NOT capped, first-time historical protection fixture (`DR-NEW-001`), post-Jan 1 dirty boot (`0` post-terminal `omitted_tail` rows), and existing `test_htf_batch_recovery_and_dirty_scope.py` unmodified.
3. **Governance & Live Gate:** Update `docs/statecharts.md` and `docs/features/README.md`, pass full `pytest` + `verify-topstep-app` + exact-commit 2-pass `codex-room-review`, then (under separate authorization) run port `8001` live verification.
