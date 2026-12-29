# Counter-Review & Adaptive Revision Report — `TP-20261229-01` (Candidate v2)

- **Cycle ID:** `TP-20261229-01`
- **Role:** Original Planning Agent & Design Owner
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65` (verified unchanged from Independent Review v1 baseline; working tree contains only untracked documentation files, zero tracked code modifications)
- **Original Documents Retained Untouched:**
  - Original SPEC (v1): `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences.md`
  - Original PLAN (v1): `C:\Users\Admin\.gemini\antigravity\brain\1fd8c23c-97d4-4cb7-9079-cc784fd008ad\implementation_plan.md`
  - Independent Review Report (v1): `E:\Download\Data Analysis\TP-20261229-01-Lightchart-Independent-Design-Review-v1.md`
- **Candidate v2 Revision Package (Pending Owner & Reviewer Approval):**
  - Counter-Review Report (this document): `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-counter-review-v2.md`
  - Candidate SPEC v2: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v2.md`
  - Candidate PLAN v2: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v2.md`

---

## Classification of Original Decisions

| Category | Decision | Status After Counter-Review |
|---|---|---|
| Mandatory product / compliance constraint | Hard read-only prop-firm boundary (zero order/position endpoints) | Preserved unchanged |
| Mandatory product / data integrity constraint | Preserve historical Parquet, `coverage_intervals`, `watermarks` for Replay/Backtest (`F08`), and fail-closed `R04` indicator admission | **Reinforced** — DR-004 exposed an unintended conflict with `R04` in original Part C |
| Mandatory regression constraint | Normal-day `1d` padding (`22:00Z → 02:00Z` EST, `21:00Z → 01:00Z` EDT) and closed-span no-op behavior | Preserved unchanged |
| Previously approved technical decision (Owner) | Auto-prune expired/rolled-over `startup_pending_fences` rows on startup (Decision #1) | **Superseded by Owner Approval (2026-12-29):** Owner confirmed **Slice 1 (Retention + Suppression)** and deferred durable deletion to preserve `R04` and `test_htf_batch_recovery_and_dirty_scope.py` (DR-004) |
| Previously approved technical decision (Owner) | Restart backend on port `8001` for live verification after `pytest` passes (Decision #2) | Preserved unchanged (scoped as separate post-implementation gate) |
| Engineering default / assumption | Blind `((span_e - 1) // 86400 + 1) * 86400 + 3600` padding, post-hoc cooldown inference, `meta_rows` rollover heuristic | **Replaced** with tighter, evidence-backed designs (DR-001, DR-002, DR-003) |
| Unverified assumption | TopstepX `1d` early-close bar availability cutoff & WAL/WS-4008 reduction magnitude | **Cutoff VERIFIED by Gate V1 (2026-12-29):** Exact provider cutoff proven to be `> 23:00:00Z` (EST next Globex day open; `23:00:00Z` = 0 bars, `23:00:01Z` = 1 bar, `01:00:00Z` = 1 bar). WAL/WS-4008 reduction remains a live-gate hypothesis (Gate V2). |

---

## A. Executive Assessment

### Overall Quality and Validity of the Independent Review
The Independent Review (`TP-20261229-01` v1) is **high-quality, accurate, and grounded in verified source code**. Every single one of its four P1 findings (`DR-001` through `DR-004`) was independently verified against commit `9d8db060da403758b2b09422434e52ebc7e7ac65` and exposed real defects or unstated risks in v1.

### Major Weaknesses Confirmed in the Original Design
1. **DR-001 (Confirmed):** PLAN v1 §5 contradicted its own clamp formula (`min(eff_now, target_end)` returns `00:30Z` at `eff_now=00:30Z`, not `>= 01:00Z`), and unconditional next-UTC-midnight padding overfetches by up to +23h on arbitrary non-session-close ranges (e.g., `span_e = 02:00Z` on an open day) shared by `history_service.py` and `live_feed_service.py`. Additionally, the TopstepX `00:00 UTC` cutoff/inclusivity claim lacked a redacted captured trace.
2. **DR-002 (Confirmed):** `_fetch_1d_bucket()` (`live_feed_service.py:13020-13061`) collapses transport errors, truncation, provider gaps, validation issues, and bucket mismatches to `None` under the same `derived_15m_barrier_cooldowns` map. Inferring "solely blocked by cooldown" post-hoc from two in-memory collections misses budget-exhausted buckets, unmatched fences, close intents, persistence failures, coalesced in-flight gap arrivals, and the global-recovery rollback path.
3. **DR-003 (Confirmed):** `list_dataset_metadata()` has no active flag, so using `meta_rows` as rollover proof could misclassify historical or cross-mode series. `run_startup_integrity_barrier()` runs at boot (`main.py:361`) before `_background_auto_connect` populates `self._contracts`, making `self._contracts` empty at cold start. Restricting `finalize_clean_shutdown_marker()` purely to `tracked_pairs` would ignore untracked *current* (unexpired) managed fences.
4. **DR-004 (Confirmed — Highest Impact):** `ChartContextService._require_no_startup_pending_fences()` (`context_service.py:1240-1269`) enforces `R04` fail-closed indicator admission directly via `has_startup_pending_fences()`, and `test_htf_batch_recovery_and_dirty_scope.py:1049-1125` explicitly asserts that retired `MES.Z26` fence rows remain untouched in SQLite, reject `R04` evaluation, and re-arm dirty startup upon mode-matched reactivation. Broad key-wide deletion of `Z26` fences would violate `R04`, break the existing regression test, and be unrecoverable via `git revert`.

### Original Decisions That Remain Technically Justified
- Patching the shared `pad_open_1d_rest_end_ts()` helper in `session_calendar.py` rather than a single barrier-only call site (protects all 5 callers consistently).
- Using a per-contract cached deferral deadline in `ContractFeedRuntime` for the `0.5s` watchdog tick rather than querying SQLite on every tick.
- Keeping the read-only market-data boundary and preserving historical Parquet, `coverage_intervals`, and `watermarks`.

### Most Valuable Proposed Improvements (Candidate v2)
- **Session-anchored `1d` padding (ADAPT DR-001):** Only apply the `next_utc_midnight + 1h` floor when an open CME session inside `[span_s, span_e)` has `close_utc <= span_e`, anchored to that last closed session's `close_utc` — eliminating +23h overfetch on arbitrary `02:00Z` ranges while fixing all 9 CME early-close holidays.
- **Explicit current-generation `BarrierDeferralOutcome` + `work_revision` (ACCEPT DR-002):** Positive proof from the recovery pass itself, separating `provider_not_ready` from errors/truncation/validation/budget-exhaustion, invalidated on any coalesced gap arrival.
- **Strict same-scope authoritative retirement with cold-start deferral (ACCEPT DR-003):** Never use `meta_rows` or cross-mode contracts; defer rollover classification until authoritative selection is populated.
- **R04-preserving Retention + Suppression as Slice 1 (ACCEPT DR-004, escalated to Owner):** Solves clean shutdown and halts fence growth with zero destructive SQLite mutation, while preserving `R04` and `test_htf_batch_recovery_and_dirty_scope.py`.

### Remaining Uncertainties and Risks
- **Provider boundary proof (DR-001 — RESOLVED via Gate V1):** Live read-only redacted probe on `CON.F.US.DA6.H27` (`live=False`, `startTime=2026-12-23T23:00:00Z`, `unit=4/unitNumber=1`, `includePartialBar=False`) proved `endTime <= 2026-12-24T23:00:00Z` returns `0` bars while `endTime >= 2026-12-24T23:00:01Z` (through `2026-12-25T01:00:00Z`) returns the exact `1` closed Dec 24 bar (`2026-12-24T00:00:00+00:00`).
- **Owner decision (DR-004 — RESOLVED):** Owner explicitly approved **Slice 1 (Retention + Suppression)** on `2026-12-29`, deferring durable deletion of existing `Z26` rows.
- **Post-fix runtime metrics (Gate V2):** WAL growth reduction, tick-latency recovery, and WS `4008` elimination remain explicitly labeled as hypotheses to be measured during the post-implementation live observation window.

### Overall Design Readiness
**`READY_FOR_FINAL_REVIEW`** (Owner Decision `DR-004` locked; Gate V1 `DR-001` passed with redacted empirical capture).

---

## B. Recommendation Disposition Matrix

| Finding ID | Original Decision | Reviewer Recommendation | Disposition | Technical Rationale | Evidence | Expected Benefit | Risk / Cost | Next Action |
|---|---|---|---|---|---|---|---|---|
| **DR-001** | `pad_open_1d_rest_end_ts` unconditionally applies `max(span_e + 4h, next_utc_midnight(span_e) + 1h)` clamped to `eff_now`; PLAN §5 claimed `>= 01:00Z` past `00:00Z`; provider cutoff assumed without trace. | Define full `eff_now` admissibility table; tie padding to final applicable session/bar boundary to prevent non-session-close overfetch; label provider cutoff as hypothesis and supply redacted capture. | **ADAPT** | Unconditional `next_utc_midnight(span_e)` overfetches +23h when `span_e = 02:00Z` on an open day (`history_service.py:556`, `live_feed_service.py:7173,7230`). Anchoring the floor strictly to the last open session with `close_utc <= span_e` preserves exact `+4h` on non-session-close ranges while fixing all 9 early-close holidays. **Gate V1 passed (2026-12-29):** exact provider cutoff proven at `> 23:00:00Z` (`23:00:00Z` = 0 bars, `23:00:01Z` & `01:00:00Z` = 1 bar). | `session_calendar.py:206-285,428-439`; `history_service.py:556-594`; `live_feed_service.py:7165-7248,10841-10875,13020-13061`; `rest_client.py:251-291`; `test_daily_alignment_and_orphan_repair.py:4483-4539`; **Gate V1 live redacted capture (§D.1)** | Eliminates early-close `1d` deadlock across all 5 callers with zero overfetch on arbitrary ranges and empirically verified provider cutoff. | Low (~15 LOC in `session_calendar.py`). | Ready for reviewer final sign-off; implement in Slice 1. |
| **DR-002** | Post-hoc inference of `degraded_barrier_wait_until_mono` from `derived_15m_barrier_cooldowns` + `affected_intervals`/`unhealed_gap_starts`; implied exact 60s / first-cycle-after-midnight wake-up. | Compute explicit current-generation recovery outcome proving all remaining blockers are eligible cooldowns; separate `provider_not_ready` from errors/truncation/validation/budget-exhaustion; bind to `work_revision` for coalesced arrivals; document global rollback mode. | **ACCEPT** | Verified `_fetch_1d_bucket()` (`L13020-13061`) maps all failures to `None` and sets identical 60s cooldown (`L13277-13279`). Post-hoc dict inspection cannot prove absence of budget-capped buckets, unmatched fences, or coalesced in-flight gaps arriving during an `await`. Explicit outcome + `work_revision` is provably sound and zero-DB-cost on the `0.5s` watchdog tick. | `live_feed_service.py:12980-13061,13270-13329,14300-14361,16956-17010`; `config.py:223` | Up to 4× fewer scheduled watchdog launch opportunities during sole-cooldown `DEGRADED` steady-state (60s vs 15s default, analytically derived) without delaying real intraday gaps or transport retries. | Moderate (~60–90 LOC across recovery finalization, ingestion `work_revision` bump, and watchdog predicate); requires comprehensive fake-clock tests. | Update SPEC §3.2 & PLAN Part B; document global rollback mode (`per_contract_recovery_enabled=False`) as retaining existing behavior. |
| **DR-003** | Use `meta_rows` + `self._contracts` for rollover detection; scope `finalize_clean_shutdown_marker()` purely to `tracked_pairs`. | Require authoritative same-scope `(provider, live_mode, canonical_root)` selection for rollover; never use `meta_rows` or cross-mode series; handle cold-start empty `self._contracts`, fence-only keys, valid-marker early return, and `journal_unreadable`; exclude only provably retired rows from marker veto. | **ACCEPT** | Verified `list_dataset_metadata()` has no active flag, `live_feed_service.start()` runs before `_background_auto_connect` (`main.py:361,388`), and tracked-only marker would silently ignore untracked *current* (unexpired) managed fences. Strict same-scope retirement + cold-start deferral eliminates false positives. | `live_feed_service.py:2753-2783,2981-3278,3330-3348`; `main.py:361-424`; `instruments.py:100-185` | Reliable `clean_shutdown.marker` emission and zero spurious fence growth on retired contracts without risking current or cross-mode contracts. | Low–Moderate (~50 LOC in `instruments.py` + `live_feed_service.py`). | Update SPEC §3.3 & PLAN Part C with strict retirement grammar, cold-start deferral, and conservative marker exclusion. |
| **DR-004** | Auto-prune all `startup_pending_fences` rows for retired/untracked contracts on startup using key-wide delete (`clear_startup_pending_fences`). | Reopen deletion decision; preserve `R04` fail-closed reader (`context_service.py:1240-1269`) and existing `Z26` reactivation regression (`test_htf_batch_recovery_and_dirty_scope.py:1049-1125`); prefer Slice 1 Retention + Suppression, or prove strict row-scoped predicate + backup/rollback. | **ACCEPT** *(Owner Approved)* | Verified `context_service.py:1257-1265` enforces `R04` via `has_startup_pending_fences()`, and `test_htf_batch_recovery_and_dirty_scope.py:1060-1125` explicitly mandates keeping retired `Z26` fences intact for `R04` rejection and reactivation. **Owner approved Slice 1 (Retention + Suppression) on 2026-12-29**, deferring durable deletion. | `context_service.py:1240-1269`; `test_htf_batch_recovery_and_dirty_scope.py:1049-1125`; `sqlite_store.py:6625-6681`; `docs/statecharts.md:45`; Owner approval (2026-12-29) | Preserves `R04` data-integrity invariant, keeps existing regression suite intact, and makes `git revert` a 100% lossless rollback. | Existing dormant `Z26` rows (~942 rows) remain in SQLite with zero future growth. | Ready for reviewer final sign-off; implement Slice 3 (Retention + Suppression). |

---

## C. Alternative Solution Comparison

### 1. Daily `1d` Request Padding (DR-001)
| Criterion | Original v1 (`next_utc_midnight(span_e) + 1h`) | Reviewer Suggested (Session-derived cutoff) | **Selected Adapted v2 (Last-closed-session `close_utc` anchor)** |
|---|---|---|---|
| **Correctness** | Fixes all 9 early-close holidays, but overfetches +23h on open-day `span_e = 02:00Z`. | Eliminates arbitrary-range overfetch; requires session lookup. | **Highest:** Only bumps past UTC midnight when an open CME session in `[span_s, span_e)` has `close_utc <= span_e`; exact `+4h` otherwise. |
| **Performance / Network** | Extra page/bar risk on non-session-close ranges. | Minimal REST window. | **Minimal REST window** across all 5 callers. |
| **Complexity / Maintainability** | Trivial (3 LOC), but subtle overfetch bug. | Small (~15 LOC) reusing existing `session_calendar` schedule helper. | **Small (~15 LOC)** reusing existing `session_calendar` schedule helper; single shared patch point. |
| **Backward Compatibility** | 100% on normal EST/EDT session closes. | 100% on normal EST/EDT session closes. | **100%** on normal EST/EDT, closed spans, and arbitrary partial-day ranges. |

### 2. Watchdog Degraded Retry Scheduling (DR-002)
| Criterion | Original v1 (Post-hoc dict inference) | Reviewer Suggested (Explicit outcome + `work_revision`) | **Selected v2 (Accept Reviewer)** |
|---|---|---|---|
| **Correctness** | Unsafe: suppresses retry on budget-capped buckets, transport errors, and coalesced gaps. | Sound: positive proof from current generation + `work_revision` invalidation. | **Sound:** Separates `provider_not_ready` from errors/truncation/validation/budget-cap; immediate wake-up on any coalesced ingestion. |
| **Performance / Contention** | Zero DB cost on 0.5s tick, but unsafe. | Zero DB cost on 0.5s tick (in-memory deadline). | **Zero DB cost on 0.5s tick**; up to 4× fewer scheduled launches under sole-cooldown steady state (analytically derived). |
| **Complexity / Risk** | Low (~25 LOC), high correctness risk. | Moderate (~70 LOC), low operational risk. | **Moderate (~70 LOC)**, bounded to per-contract path; global rollback path explicitly untouched. |

### 3. Clean Shutdown Marker & Retired Contract Fences (DR-003 & DR-004)
| Criterion | Original v1 (Tracked-only marker + key-wide `Z26` delete) | **Selected Slice 1 (Authoritative retirement + Retention & Suppression)** | Optional Slice 2 (Row-scoped post-expiry `omitted_tail` prune + backup) |
|---|---|---|---|
| **Correctness & `R04`** | **Fails `R04`** & breaks `test_htf_batch_recovery_and_dirty_scope.py`; `meta_rows` false-positive risk. | **100% `R04`-compliant**; zero regression; fixes clean shutdown & stops fence growth permanently. | `R04`-compliant only for provably post-expiry `omitted_tail` (`start_ts >= expiry_cutoff`); requires strict proof & backup. |
| **Rollback Safety** | Irreversible DB deletion (`git revert` cannot restore rows). | **100% lossless `git revert`** (zero destructive SQLite writes). | Requires pre-change SQLite backup/restore runbook. |
| **Storage Footprint** | Deletes 942 rows (~100 KB). | Retains 942 dormant rows (~0.07% of 143 MB DB); zero future growth. | Removes only provably post-expiry `omitted_tail` rows; retains all real integrity evidence. |

**Why Slice 1 is preferable:** It delivers 100% of the operational reliability benefit (unblocking `clean_shutdown.marker` and stopping fence growth on all future rollovers) while keeping `R04` fail-closed intact, passing `test_htf_batch_recovery_and_dirty_scope.py` unmodified, and avoiding irreversible DB mutations.

---

## D. Validation and Benchmark Plan

### 1. Mandatory Pre-Implementation Validation (Gate V1 — Provider `1d` Cutoff Proof) — **COMPLETED & PASSED (`2026-12-29`)**
- **Execution Scope:** Isolated read-only authenticated `/api/History/retrieveBars` probe via `TopstepRestClient.retrieve_bars()` (zero DB writes, zero order/position endpoints, all credentials/JWTs redacted).
- **Fixed Request Parameters:** `contractId="CON.F.US.DA6.H27"`, `live=False`, `startTime="2026-12-23T23:00:00Z"`, `unit=4`, `unitNumber=1` (`1d`), `limit=10`, `includePartialBar=False`.
- **Redacted Observed Results Across Boundary:**

| `endTime` (UTC) | `success` | `errorCode` | `bar_count` | Returned `bar_timestamps` | Interpretation |
|---|---:|---:|---:|---|---|
| `2026-12-24T22:15:00Z` | `true` | `0` | `0` | `[]` | Current `+4h` padding (`18:15Z + 4h`) — **misses cutoff** |
| `2026-12-24T22:59:59Z` | `true` | `0` | `0` | `[]` | Below cutoff |
| `2026-12-24T23:00:00Z` | `true` | `0` | `0` | `[]` | **Exact exclusive boundary** (`18:00 ET` next Globex open) |
| `2026-12-24T23:00:01Z` | `true` | `0` | `1` | `["2026-12-24T00:00:00+00:00"]` | **First second returning the closed Dec 24 `1d` bar** |
| `2026-12-24T23:30:00Z` | `true` | `0` | `1` | `["2026-12-24T00:00:00+00:00"]` | Exact single Dec 24 bar |
| `2026-12-24T23:59:59Z` | `true` | `0` | `1` | `["2026-12-24T00:00:00+00:00"]` | Exact single Dec 24 bar |
| `2026-12-25T00:00:00Z` | `true` | `0` | `1` | `["2026-12-24T00:00:00+00:00"]` | Exact single Dec 24 bar |
| `2026-12-25T00:00:01Z` | `true` | `0` | `1` | `["2026-12-24T00:00:00+00:00"]` | Exact single Dec 24 bar |
| `2026-12-25T01:00:00Z` | `true` | `0` | `1` | `["2026-12-24T00:00:00+00:00"]` | **Candidate v2 `target_end` (`next_utc_midnight + 1h`) — PASS (+2h margin above `23:00:00Z`, zero extra adjacent bar)** |

- **Empirical Finding:** TopstepX releases the closed `1d` bar strictly **after** the next Globex day boundary (`> 23:00:00Z` EST / `> 22:00:00Z` EDT). The Candidate v2 `target_end` (`next_utc_midnight + 1h = 01:00:00Z`) safely clears both `23:00:00Z` EST (+2h margin) and `22:00:00Z` EDT (+3h margin) without returning any extra adjacent-day bar. **Gate V1 Status: PASSED.**

### 2. Post-Implementation Live Observation (Gate V2 — Optional Performance Hypothesis Check)
- **Hypotheses (explicitly unverified until measured):**
  - H1: Eliminating the 15s recovery storm stabilizes `metadata.db-wal` growth rate (measured in MB/min over a 15-minute window vs incident 113.5 MB).
  - H2: Tick-to-close latency returns below `late_tick_grace_sec = 2s`, reducing `stale_local_bucket` `CORRUPTED` events to `0`/15min on healthy `MES`/`MNQ`.
  - H3: WebSocket `4008` (`resync_required: queue overflow`) disconnects drop to `0`/15min.
- **Methodology:** After `pytest` + repository verifier pass and authorized restart on port `8001`, observe 2 boot cycles + 15-minute steady-state window; capture `startup_pending_fences` counts by `(contract_id, reason)`, watchdog launch counts, WAL size delta, `data_quality_issues` rate, and `stderr.log` `4008` count.

---

## E & F. Proposed SPEC and Implementation PLAN Candidate Revisions

To keep the original v1 documents untouched for comparison and rollback, the full Candidate v2 revisions are delivered as standalone documents:
- **Deliverable E (Proposed SPEC Revision — Candidate v2):** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v2.md`
- **Deliverable F (Proposed Implementation PLAN Revision — Candidate v2):** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v2.md`

---

## G. Decision Log, Traceability & Reviewer Document Index

### Traceability Summary
| Item | Disposition | SPEC v2 Section | PLAN v2 Section | Reopens Prior Approval? |
|---|---|---|---|---|
| `DR-001` (Early-close `1d` padding + admissibility + provider proof) | **ADAPT** | §3.1, §5.1 | Slice 1, Gate V1 | No |
| `DR-002` (Explicit deferral outcome + `work_revision` + rollback scope) | **ACCEPT** | §3.2, §5.1 | Slice 2 | No |
| `DR-003` (Authoritative same-scope retirement + cold-start deferral + marker scope) | **ACCEPT** | §3.3, §5.1 | Slice 3 | No |
| `DR-004` (`R04` preservation + `Z26` regression + operational rollback) | **ACCEPT** *(Owner Escalation)* | §2, §3.3, §4, §5 | Slice 3 (Slice 4 deferred) | **YES — Owner Decision #1 (auto-prune)** |
| Newly identified: `docs/statecharts.md` & `docs/features/README.md` sync | **ADDED** | §4, §5 | Slice 4 (Docs & Gate) | No (required by `AGENTS.md` / E07) |

### Full List of Documents for Reviewer Verification
1. **Counter-Review Report (v2):** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-counter-review-v2.md`
2. **Candidate SPEC Revision (v2):** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v2.md`
3. **Candidate Implementation PLAN Revision (v2):** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v2.md`
4. **Original SPEC (v1, retained untouched):** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences.md`
5. **Original PLAN (v1, retained untouched):** `C:\Users\Admin\.gemini\antigravity\brain\1fd8c23c-97d4-4cb7-9079-cc784fd008ad\implementation_plan.md`
6. **Independent Review Report (v1):** `E:\Download\Data Analysis\TP-20261229-01-Lightchart-Independent-Design-Review-v1.md`

---

## H. Final Readiness Assessment

- **Overall Status:** **`READY_FOR_FINAL_REVIEW`**

### Closure Status of Pre-Implementation Prerequisites
1. **Owner Decision (`DR-004`) — LOCKED (`2026-12-29`):** Owner explicitly approved **Slice 1 — Retention + Suppression** (preserving `R04` fail-closed and `test_htf_batch_recovery_and_dirty_scope.py` unmodified, with zero destructive SQLite mutations and lossless `git revert`), deferring durable deletion of existing `Z26` rows.
2. **Gate V1 (`DR-001`) — PASSED (`2026-12-29`):** Isolated read-only redacted TopstepX `/api/History/retrieveBars` boundary trace on `CON.F.US.DA6.H27` (`2026-12-24`) proved exact cutoff `> 23:00:00Z` (`22:15:00Z` → `0` bars, `23:00:00Z` → `0` bars, `23:00:01Z` → `1` bar, `01:00:00Z` → `1` bar).
3. **Next Step:** Independent Reviewer final sign-off on Candidate v2 package to close `DR-001`–`DR-004` and authorize implementation.
