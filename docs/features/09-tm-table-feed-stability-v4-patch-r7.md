# Final Micro-Patch & Traces (Finding 4 Dirty-Exit Startup Extent Only) — Supplemental Round 7 (`TP-20261210-04`)

> **Scope:** Strictly limited to the **single remaining micro-clause** from Round 6: Finding 4 (`DR-004`, `DR-005`) dirty-exit / unreadable-journal startup range discovery. Findings 1 (Checkpoint Sequencing), 2 (Publication & Cache), and 3 (Executor) are already `RESOLVED_AT_DESIGN_STAGE` and untouched.
> **Overlay Stack:** Applied on top of `v4` (`f237a43b...`) + `r4` (`943d9b40...`) + `r5` (`fae84316...`) + `r6` (`337296f5...`), superseding **only** r6 lines 45–48 (the dirty-exit startup fallback range) and Trace 4A-2. All prior documents remain untouched.
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (unchanged in `backend/`, `frontend/`, tracked feature docs, statecharts, and `AGENTS.md` at current `main` HEAD `8a94d76962c25d629a1a537a5a63dfc7cd326278`).
> **Authority Scope:** Read-only design micro-patch only. Zero production code, database, or runtime changes performed.

---

## 1. Exact Micro-Patch Delta (Replaces r6 lines 45–48 Only)

### Patch R7-4 — Session-Horizon Dirty-Exit Extent, Durable Inventory & Sentinel Invalidation Fence (`Finding 4`: `DR-004`, `DR-005`)

1. **Durable Startup Inventory (Scoped Strictly by `(provider, live_mode, contract_id, root_symbol, tf)`):**
   - On startup, before admitting `/api/agent/*` indicator reads, enabling Scanner live alerts, or starting live ingest, build the durable stream inventory from SQLite (`feed_watermarks ∪ dataset_metadata ∪ coverage_intervals`), any readable entries in `data/close_intent_journal.json`, and configured startup pane/scanner contracts.
   - Any newly activated contract/mode/tf not yet in SQLite is registered in `dataset_metadata` before live closes are admitted; if absent from pre-crash inventory on a dirty startup, it is classified as **untrusted (`floor_ts = None`)** and held fail-closed until its first bounded reconciliation completes.
2. **Uncertain Range Through Session-Aware Expected Closed Horizon (Never Capped at Disk High-Water):**
   - Triggered whenever `data/clean_shutdown.marker` is **absent** OR `data/close_intent_journal.json` is **non-empty or unreadable/corrupt**:
   - For each stream `(provider, live_mode, contract_id, root_symbol, tf)` in the inventory:
     - **Upper Bound (`expected_closed_horizon`):** Derived from the effective startup clock using the pinned CME session/root-aware calendar (`latest_closed_bucket_end_utc(startup_now_utc, tf, root_symbol=root_symbol)`, reusing `live_feed_service.py:2794-2855`). **Never** capped at existing Parquet `max_bar_time` or watermark!
     - **Lower Bound (`floor_ts`):** Earliest trustworthy boundary covering both omitted and partially persisted bars:
       ```python
       # If watermark exists at last_wm_bar_time (e.g. 18:14, end=18:15):
       watermark_next_open = bucket_bounds(last_wm_bar_time, tf, root_symbol=root_symbol)[1]
       floor_candidates = [
           watermark_next_open,              # covers omitted buckets AFTER last watermark (e.g. 18:15)
           min_unconfirmed_coverage_start,   # covers any non-COMPLETE / CORRUPTED SQLite interval
           min_readable_journal_start,       # covers any readable journal entry for this stream
           parquet_tail_if_ahead_of_wm,      # covers partially persisted Parquet ahead of watermark
       ]
       floor_ts = min(c for c in floor_candidates if c is not None) if any(floor_candidates) else None
       ```
     - **If `floor_ts is not None` and `floor_ts < expected_closed_horizon`:** The uncertain range is **`[floor_ts, expected_closed_horizon)`** (explicitly capturing omitted buckets absent from both journal and Parquet, as well as partially persisted bars ahead of watermark). Commit durable SQLite `CORRUPTED(dirty_exit_reconcile)` for `[floor_ts, expected_closed_horizon)` and hold admission closed until bounded reconciliation resolves every interval under the pinned r6 coverage/gap predicate.
     - **If `floor_ts is None`** (missing watermark/coverage, unreadable journal, or newly opened contract absent from inventory): hold read and Scanner admission **strictly closed** (`DataQualityError`, Scanner alerts disabled for that `(contract_id, live_mode)`) until bounded recovery (`live_feed_service.py:2794-2855`) establishes verified `COMPLETE` / qualified non-blocking coverage through `expected_closed_horizon`.
3. **Sentinel Invalidation & Mutation Blocking Invariant:**
   - Deleting `data/clean_shutdown.marker` (invalidating the clean sentinel) happens **before** live ingest or any Parquet mutation begins.
   - If invalidating `clean_shutdown.marker` **OR** writing the pre-intent journal fails, **block all Parquet mutations** unless an equivalent durable SQLite `CORRUPTED` fence is proven committed first.
   - Startup **never** writes `data/clean_shutdown.marker` until all dirty-exit/journal uncertainties are durably resolved and clean quiesced shutdown (`0` active workers, `0` journal entries) completes.

---

## 2. Corrected Discriminating Traces (Closing Round 6 Trace 4A-2 Witness)

### Trace R7-4A — Dirty Exit With NO Journal, Matching High-Water (`18:14 ET`) & Omitted Newly Closed Bucket (`18:15 ET`)
*Setup: `MES` (`live_mode=True`) last durable `1m` watermark AND Parquet both end at `18:14 ET` (`end = 18:15 ET`). Bucket `18:15 ET` logically closes at `18:16:02 ET` and is queued; process crashes BEFORE Step 0 writes `close_intent_journal.json`. Backend restarts at `18:16:10 ET` (`expected_closed_horizon = 18:16:00 ET`).*

| Step | State / Input on Restart (`18:16:10 ET`) | Computed Uncertain Range | REST / WS Indicator Reads (incl. `STRICT_STAT_BYPASS=true`) | Scanner Alerts | Symbol / Mode Affinity |
| :---: | :--- | :--- | :--- | :--- | :--- |
| 1 | `clean_shutdown.marker` absent; `close_intent_journal.json` empty; `MES (live=True) 1m` watermark & Parquet both end at `18:14` (`watermark_next_open = 18:15`) | **`[18:15:00, 18:16:00)`** (`floor_ts = 18:15 < expected_closed_horizon = 18:16`) — **captures omitted `18:15` bucket!** | **REFUSED (`DataQualityError`)** for `MES (live=True)` on both cached and `STRICT_STAT_BYPASS=true` paths until reconciled | **DISABLED** for `MES (live=True)` | Scoped strictly to `(MES, live=True)`; `MES (live=False)` and any contract already `COMPLETE` through `18:16` are unaffected |
| 2 | Startup commits durable SQLite `CORRUPTED(dirty_exit_reconcile)` for `[18:15, 18:16)` and runs bounded REST reconcile | Reconcile fetches `[18:15, 18:16)`, writes `18:15` Parquet + SQLite `COMPLETE` (using closed Finding 2 fenced commit) | Still refused until Step 2 SQLite `COMPLETE` commits | Still disabled until `COMPLETE` | Clean sentinel **NOT** written while dirty-exit reconcile is pending |
| 3 | Reconcile completes `[18:15, 18:16)` → `COMPLETE` (`0` `CORRUPTED`) | Uncertain range empty | **ADMITTED** (coherent `18:15` bar visible to REST/WS & MTF table) | **ENABLED** for `MES (live=True)` | Clean sentinel still absent during live runtime; written only on clean quiesced shutdown |

---

### Trace R7-4B — Newly Opened Contract Absent From Pre-Crash Inventory & Failed Sentinel Invalidation
| Scenario | Event | Disk / Startup State | Exact Outcome |
| :--- | :--- | :--- | :--- |
| **4B-1. Newly opened contract (`MGC`, `live=True`) absent from pre-crash inventory** | Dirty restart (`clean_shutdown.marker` absent); user/scanner activates `MGC (live=True)` which has no `feed_watermarks` or `coverage_intervals` rows (`floor_ts = None`). | No trusted floor exists; `expected_closed_horizon = 18:16:00 ET`. | `MGC (live=True)` is held **fail-closed** (`DataQualityError` on `/api/agent/*` incl. `STRICT_STAT_BYPASS=true`, Scanner alerts disabled) until bounded startup reconciliation (`live_feed_service.py:2794-2855`) establishes verified coverage through `18:16:00 ET`. |
| **4B-2. Failed clean-sentinel invalidation at startup** | Startup attempts to remove `data/clean_shutdown.marker` before live ingest; filesystem raises `PermissionError`. | Clean sentinel cannot be invalidated; no durable fence proven. | Live Parquet mutations are **BLOCKED** (`storage_unhealthy=True`); `/api/agent/*` and Scanner remain fail-closed until sentinel invalidation succeeds or durable SQLite `CORRUPTED` fence is proven. |
