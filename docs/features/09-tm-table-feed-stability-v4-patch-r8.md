# Final Micro-Patch & Trace (Dirty-Exit Pending Fence Preserving Qualified Gaps) — Supplemental Round 8 (`TP-20261210-04`)

> **Scope:** Strictly limited to the **single remaining micro-defect** from Round 7: preserving prior qualified `PROVIDER_GAP` and `COMPLETE` coverage across dirty-exit startup fencing (Finding 4 only). Findings 1 (Checkpoint Sequencing), 2 (Publication & Cache), and 3 (Executor), plus r7's session-horizon omission extent, missing-inventory fallback, and sentinel-invalidation fence remain intact and untouched.
> **Overlay Stack:** Applied on top of `v4` + `r4` + `r5` + `r6` + `r7` (`6ea4b8c93b11276637d73032c23d0f82ab7f5dd9ab9637b9cf04ab5b4f5eda58`), superseding **only** r7's blanket `CORRUPTED(dirty_exit_reconcile)` mutation rule (r7 lines 21–33) and extending Trace R7-4A.
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (verified unchanged at `8a94d76962c25d629a1a537a5a63dfc7cd326278`).
> **Authority Scope:** Read-only design micro-patch only. Zero production code, database, or runtime changes performed.

---

## 1. Exact Micro-Patch Delta (Replaces r7 Blanket `CORRUPTED` Mutation Only)

### Patch R8-4 — Separate Durable `startup_pending_fences` Table & Selective Uncertain Subranges (`Finding 4`: `DR-004`, `DR-005`)

1. **Separate Durable Pending-Verification Fence (Never Overwrite `coverage_intervals` With Blanket `CORRUPTED`):**
   - Introduce a dedicated durable SQLite table **`startup_pending_fences(provider, live_mode, contract_id, timeframe, start_ts, end_ts, reason)`** completely orthogonal to `coverage_intervals`.
   - **Unified Fail-Closed Read & Scanner Admission Gate (Both Cached & `AGENT_CACHE_STRICT_STAT_BYPASS=true`):**
     - `_compute_quality_metadata`, `/api/agent/*` indicator reads, and `is_contract_live_alerts_enabled` check **BOTH**:
       1. `coverage_intervals` (`CORRUPTED` / `quarantine_bar` — preserved intact), **AND**
       2. `startup_pending_fences` (any active row for `(provider, live_mode, contract_id, tf)` refuses indicator reads with `DataQualityError` and disables Scanner live alerts for `(contract_id, live_mode)`).
2. **Selective Uncertain Subrange Discovery (Preserving Qualified `PROVIDER_GAP` and `COMPLETE`):**
   - On dirty startup (`clean_shutdown.marker` absent OR `close_intent_journal.json` non-empty/unreadable), for each stream `(provider, live_mode, contract_id, root_symbol, tf)` up to `expected_closed_horizon = latest_closed_bucket_end_utc(startup_now_utc, tf, root_symbol)`:
     - Collect **only genuinely uncertain subranges** as a set `U`:
       1. `[watermark_next_open, expected_closed_horizon)` (omitted tail after last watermark, e.g. `[18:15, 18:16)`),
       2. Readable `close_intent_journal.json` entries `[entry.start, entry.end)` for this stream,
       3. Partially persisted Parquet intervals ahead of watermark.
     - **Preserve Known Coverage Untouched:** Do **NOT** fold already-persisted `COMPLETE` intervals or already-qualified non-blocking `PROVIDER_GAP` intervals (matching `_persisted_non_blocking_1m_spans`: `status == "PROVIDER_GAP"`, `not truncated`, `end_ts <= expected_closed_horizon - 900s`, `0` overlapping `CORRUPTED`) into `U`, and **NEVER** write a blanket `CORRUPTED` row over them!
     - **Persist Only Pending Fence Rows:** Insert `U` into `startup_pending_fences` (or `(0, expected_closed_horizon, "unknown_floor")` when watermark/inventory is missing or journal is unreadable — strictly fail-closed!).
   - **Reconciliation & Release Invariant:**
     - REST reconciliation repairs every subrange in `U` (writing `COMPLETE` for restored bars). Because `coverage_intervals` was never overwritten with blanket `CORRUPTED`:
       - An ancient qualified `PROVIDER_GAP` (`[18:00, 18:01)`) stays `PROVIDER_GAP` in `coverage_intervals` (never misclassified as defective by `live_feed_service.py:3152-3174` when REST legitimately returns no bar for `18:00`).
       - Any genuinely `CORRUPTED` interval (e.g. `[18:05, 18:06)`) already present in `coverage_intervals` stays `CORRUPTED` and **remains strictly blocked** even if REST returns no bar!
     - Remove a stream's `startup_pending_fences` rows and release **only that `(contract_id, live_mode)`** iff every subrange in `U` is resolved to `COMPLETE` or qualified non-blocking `PROVIDER_GAP` AND `coverage_intervals` has **zero** unresolved `CORRUPTED` rows for that stream.

---

## 2. Corrected Discriminating Trace (Closing Round 7 Qualified-Gap Witness)

### Trace R8-4A — Dirty Exit (`18:16:10 ET`) With Qualified Gap `[18:00, 18:01)`, Omitted `18:15` Bar & Deliberate `CORRUPTED` Overlap Control
*Setup: `MES (live=True) 1m` at `expected_closed_horizon = 18:16:00 ET` (`recent_cutoff = 18:01:00 ET`). Disk has: persisted non-truncated `PROVIDER_GAP [18:00, 18:01)` (qualifies at equality `18:01 <= 18:01`), `COMPLETE [18:01, 18:15)`, watermark & Parquet at `18:14`. Bucket `18:15` was omitted on dirty crash (`clean_shutdown.marker` absent, journal empty).*

| Case | Startup Fence State (`startup_pending_fences` vs `coverage_intervals`) | REST Reconcile Response | Post-Reconcile `coverage_intervals` | Admission & Release Verdict (`MES live=True` only) |
| :--- | :--- | :--- | :--- | :--- |
| **Case 1 (Clean prior + qualified `[18:00, 18:01)` gap + omitted `18:15`)** | `startup_pending_fences` records **only `[18:15, 18:16)`**. `coverage_intervals` keeps **`PROVIDER_GAP [18:00, 18:01)`** and **`COMPLETE [18:01, 18:15)`** completely untouched (no blanket `CORRUPTED`). While fenced, `/api/agent/*` (incl. `STRICT_STAT_BYPASS=true`) returns `DataQualityError` and Scanner is disabled for `MES (live=True)` only. | REST returns `18:15` bar and returns **no bar** for `18:00`. | `[18:00, 18:01)` = **`PROVIDER_GAP`** (preserved, qualified); `[18:01, 18:16)` = **`COMPLETE`** (`0` `CORRUPTED`). | `[18:15, 18:16)` resolved → `startup_pending_fences` cleared → **`MES (live=True)` RELEASED** to `LIVE` (REST/WS/MTF & Scanner enabled); unrelated contracts/modes untouched. |
| **Case 2 (Same + deliberate `CORRUPTED [18:05, 18:06)` already in `coverage_intervals`)** | `startup_pending_fences` records `[18:15, 18:16)`. `coverage_intervals` keeps `PROVIDER_GAP [18:00, 18:01)` AND **`CORRUPTED [18:05, 18:06)`** intact. | REST returns `18:15` bar, returns **no bar** for `18:00`, and returns **no bar** for `18:05`. | `[18:00, 18:01)` = `PROVIDER_GAP`; `[18:15, 18:16)` = `COMPLETE`; **`[18:05, 18:06)` stays `CORRUPTED`** (`live_feed_service.py:3152-3174` refuses to downgrade `CORRUPTED` to `PROVIDER_GAP`). | Even after `[18:15, 18:16)` is restored, **`MES (live=True)` REMAINS STRICTLY BLOCKED** (`DataQualityError`, Scanner disabled) because `[18:05, 18:06)` is still `CORRUPTED`! |
