# Final Micro-Patch & Trace (Contradictory Crash-Evidence Precedence) — Supplemental Round 9 (`TP-20261210-04`)

> **Scope:** Strictly limited to the **single remaining precedence clause** from Round 8: ordering between direct crash evidence (readable `close_intent_journal` entries / partial Parquet ahead of watermark) and prior qualified `PROVIDER_GAP` coverage in `U` (Finding 4 only). All closed findings (Findings 1–3, r7 session-horizon omission, r8 separate `startup_pending_fences` table, non-overlapping qualified-gap preservation, and `CORRUPTED` control) remain intact and untouched.
> **Overlay Stack:** Applied on top of `v4` + `r4` + `r5` + `r6` + `r7` + `r8` (`90a53e9edb9c6c5716d953b6618bc25ff3b200da42b5a3ce9fd75fcd00074995`), refining **only** r8 lines 22–32 (`U` construction and retirement precedence) and extending Trace R8-4A.
> **Product Code Baseline SHA:** `f4a09d8a99b985526488c016bbd6997acca362b2` (verified unchanged at `8a94d76962c25d629a1a537a5a63dfc7cd326278`).
> **Authority Scope:** Read-only design micro-patch only. Zero production code, database, or runtime changes performed.

---

## 1. Exact Precedence Rule (Refines r8 lines 22–32 Only)

### Patch R9-4 — Explicit Precedence: `U = U_direct ∪ U_omitted` & Coupled Journal Retirement (`Finding 4`: `DR-004`, `DR-005`)

1. **Separate Direct Crash Evidence (`U_direct`) From Omitted Tail (`U_omitted`) — Never Exclude Contradicted Gaps:**
   - On dirty startup (`clean_shutdown.marker` absent OR `close_intent_journal.json` non-empty/unreadable), for each stream `(provider, live_mode, contract_id, root_symbol, tf)` up to `expected_closed_horizon = latest_closed_bucket_end_utc(startup_now_utc, tf, root_symbol)`:
     - **`U_direct` (Direct Crash Evidence — Unconditionally Included, NEVER Excluded by Prior `PROVIDER_GAP` or `COMPLETE`):**
       - Every readable `close_intent_journal.json` entry `[entry.start, entry.end)` for this stream, **UNION**
       - Every partially persisted Parquet bar interval ahead of the last committed watermark.
     - **`U_omitted` (Omitted Tail — Excludes ONLY Uncontradicted Prior Coverage):**
       - `[watermark_next_open, expected_closed_horizon)` **MINUS** any interval already classified in `coverage_intervals` as `COMPLETE` or qualified non-blocking `PROVIDER_GAP` (`_persisted_non_blocking_1m_spans`: `not truncated`, `end_ts <= expected_closed_horizon - 900s`, `0` overlapping `CORRUPTED`) **that does NOT overlap `U_direct`**.
     - **Final Pending Verification Set:** **`U = U_direct ∪ U_omitted`**, persisted into `startup_pending_fences` (leaving `coverage_intervals` untouched — no blanket `CORRUPTED` mutation!). When watermark/inventory is missing or journal is unreadable, insert sentinel `(0, expected_closed_horizon, "unknown_floor")` as in r7/r8.
2. **Authoritative Resolution & Coupled Retirement of Both `startup_pending_fences` and `close_intent_journal.json`:**
   - For each interval `I ∈ U` (both contested `U_direct` ranges and omitted `U_omitted` ranges):
     - **Outcome 1 — Authoritative Bar Returned by REST:** Persist authoritative bar to Parquet + commit SQLite `COMPLETE` (via closed Finding 2 fenced commit), selectively retire the matching `entry_id` from `close_intent_journal.json` under `_journal_lock`, and delete `I` from `startup_pending_fences`.
     - **Outcome 2 — Authoritative Absence Confirmed by REST & Qualified Under Pinned Rule:** When REST authoritatively confirms no bar exists for `I` AND `I` satisfies the pinned non-blocking rule (`end_ts <= closed_1m_end - 900s`, `not truncated`, `0` overlapping `CORRUPTED`), discard any unconfirmed partial local Parquet bar for `I`, preserve/revalidate `PROVIDER_GAP` in `coverage_intervals`, selectively retire the matching `entry_id` from `close_intent_journal.json` under `_journal_lock`, and delete `I` from `startup_pending_fences`.
     - **Outcome 3 — Unresolved Evidence (REST Timeout / Error / Unqualified Recent Absence / Overlapping `CORRUPTED`):** Retain `I` in `startup_pending_fences` **and** retain any matching `entry_id` in `close_intent_journal.json` — stream **remains strictly fenced** (`DataQualityError`, Scanner disabled).
   - **Release Invariant:** Release `(contract_id, live_mode)` to `LIVE` **iff** `startup_pending_fences` is empty for that stream **AND** `close_intent_journal.json` has `0` remaining entries for that stream **AND** `coverage_intervals` has `0` unresolved `CORRUPTED` rows!

---

## 2. Amended Discriminating Trace (Preserving r8 Cases 1–2 + Adding Contradicted Journal/Gap Overlap)

*Setup for Case 3: `MES (live=True) 1m`, watermark at `18:14 ET`, startup `expected_closed_horizon = 18:32 ET` (`recent_cutoff = 18:17 ET`). Disk holds preexisting non-truncated `PROVIDER_GAP [18:15, 18:16)` (age-qualified `18:16 <= 18:17`) **AND** a surviving readable journal entry `J1` for `[18:15, 18:16)` (local close began persistence without watermark). Adjacent bucket `[18:16, 18:17)` is omitted from both journal and disk (plus omitted tail `[18:17, 18:32)`).*

| Case | Computed `U` (`startup_pending_fences`) | REST Reconcile Result for `[18:15, 18:16)` (Contested `J1`) & `[18:16, 18:32)` (Omitted) | Journal `J1` & `coverage_intervals` After Reconcile | Final Release Verdict (`MES live=True`) |
| :--- | :--- | :--- | :--- | :--- |
| **Cases 1 & 2** *(from r8 Trace 4A)* | Preserved unchanged (`[18:00, 18:01)` uncontradicted `PROVIDER_GAP` excluded from `U`; `[18:05, 18:06)` `CORRUPTED` stays blocked). | Same as r8 Trace 4A. | Same as r8 Trace 4A. | Case 1 released; Case 2 blocked. |
| **Case 3A — Authoritative bar** | `U_direct = {[18:15, 18:16)}`; `U_omitted = {[18:16, 18:32)}` → **`U = {[18:15, 18:16), [18:16, 18:32)}`** (`[18:15, 18:16)` NOT excluded because it is in `U_direct`!). | REST returns authoritative `18:15` bar **and** `18:16..18:31` bars. | `J1` retired under `_journal_lock`; `[18:15, 18:32)` = **`COMPLETE`**; `startup_pending_fences` empty. | **RELEASED to `LIVE`** (both overlapping `18:15` and omitted `18:16..18:31` proven resolved). |
| **Case 3B — Authoritative qualified absence** | Same `U = {[18:15, 18:16), [18:16, 18:32)}`. | REST returns **no bar** for `18:15` (authoritative absence, `18:16 <= 18:17`, `not truncated`, `0` `CORRUPTED`) **and** returns `18:16..18:31` bars. | Any unconfirmed partial `18:15` Parquet discarded; `[18:15, 18:16)` revalidated as **`PROVIDER_GAP`**; `[18:16, 18:32)` = **`COMPLETE`**; `J1` retired; `startup_pending_fences` empty. | **RELEASED to `LIVE`** (contested gap authoritatively revalidated + omitted bars recovered). |
| **Case 3C — Unresolved evidence** | Same `U = {[18:15, 18:16), [18:16, 18:32)}`. | REST recovers `18:16..18:31` (`COMPLETE`), **but** `[18:15, 18:16)` times out / errors (or overlaps `CORRUPTED`). | `[18:16, 18:32)` removed from `startup_pending_fences`, **but** `[18:15, 18:16)` remains in `startup_pending_fences` AND `J1` remains in `close_intent_journal.json`. | **REMAINS FENCED** (`DataQualityError`, Scanner disabled) until `[18:15, 18:16)` & `J1` are proven resolved. |
