# Targeted Return Packet — Final Review Round 1 Response (`TP-20261229-01`, Candidate v3)

- **Cycle ID:** `TP-20261229-01`
- **Responding To:** `E:\Download\Data Analysis\TP-20261229-01-Lightchart-Final-Design-Review-R1-Candidate-v2.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65` (verified unchanged; zero tracked modifications; v1 and v2 documents retained untouched)
- **Candidate v3 Package:**
  - Candidate SPEC v3: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v3.md`
  - Candidate PLAN v3: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v3.md`
  - Return Packet (this document): `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r1-response-v3.md`

---

## 1. Point-by-Point Closure of Final Review R1 Open Items

### `DR-001` (Previously `RESOLVED_AT_DESIGN_STAGE` — Minor Wording Tightened)
- **Gate V1 scope narrowed (`SPEC v3 §1`):** Explicitly limited to the observed **historical request-end threshold** on `CON.F.US.DA6.H27`, `live=False`, `2026-12-24` (`22:15:00Z` & `23:00:00Z` → `0` bars; `23:00:01Z` through `01:00:00Z` → `1` bar `2026-12-24T00:00:00+00:00`). Real-time publication latency, EDT, other roots, live mode, and ordinary sessions are explicitly not claimed from Gate V1.
- **Admissibility table fixed (`SPEC v3 §2`):** Non-session-close open-day row explicitly specifies `max(span_e, min(eff_now, span_e + 4 * 3600))`, matching the governing algorithm and preserving the original-range floor.

### `DR-002` — Closed via Reason-Preserving Cooldown Model & Cross-Pass Truth Table (`SPEC v3 §3`, `PLAN v3 Slice 2`)
- **Disposition:** **ACCEPT**
- **Root fix:** Replaced bare `float` deadlines in `derived_15m_barrier_cooldowns` with `BarrierCooldownEntry(expires_mono, reason: Literal["publication_pending", "non_deferrable"], expected_ready_utc)`.
- **Strict `"publication_pending"` eligibility:** Requires ALL of:
  1. Genuinely empty clean response (`len(page_res.raw_bars) == 0`, `not truncated`, `0` issues, no exception — excludes older-only and adjacent-only responses),
  2. Request was clamped before the buffered cutoff (`eff_now < target_end` — excludes empty post-cutoff historical responses),
  3. Direct intent components (`live_feed_service.py:13121-13156`) with any unattempted remaining member (`idx + 1 < len(comp_buckets)`) are stamped `"non_deferrable"` and set `has_actionable_non_cooldown_work = True`.
- **Cross-pass persistence:** On Pass 2+, skipping a `"publication_pending"` entry remains deferrable only while `eff_now < entry.expected_ready_utc`; skipping any `"non_deferrable"` entry (carried timeout, write failure, adjacent-only, post-cutoff empty) sets `has_actionable_non_cooldown_work = True` so watchdog stays on normal `15s` cadence (distinct from bucket-local cooldown suppression inside the stage).
- **Truth table & closure tests:** Complete 11-row truth table in `SPEC v3 §3.3` and matching fake-clock trajectory in `SPEC v3 §5.1` / `PLAN v3 Slice 2`.

### `DR-003` — Closed via Strict Grammar, Authoritative Front Provenance & Explicit Dec 29 Timeline (`SPEC v3 §4.1–§4.3`, `PLAN v3 Slice 3`)
- **Disposition:** **ACCEPT**
- **Strict grammar (`instruments.py`):** Exact 5-segment regex `^CON\.F\.US\.([A-Z0-9]+)\.([FGHJKMNQUVXZ])([0-9]{2})$` with canonical root lookup via `INSTRUMENTS` / `ROOT_SYMBOL_ALIASES` (`EU6->6E`, `BP6->6B`, `DA6->6A`). Rejects `BAD.MES.Z26`, malformed IDs, and unknown roots.
- **Authoritative selection provenance (`live_feed_service.py`):** Dedicated `_authoritative_front_contracts[(provider="topstepx", live_mode, canonical_root)] = cid` populated **only** by fresh non-error `resolve_symbol()` successes in `_resolve_scanner_contracts_map` (`L3579-3605`). Excludes stale error fallbacks (`L3597-3601`), manual `_explicit_contracts`, `_ws_contracts`, `meta_rows`, and cross-mode series.
- **Explicit Dec 29 vs Post-Jan 1 timeline (`SPEC v3 §4.3 Rule 3`):**
  - Cold dirty boot #1 on Dec 29 runs before `main.py:371` auth (`_authoritative_front_contracts` empty, `Z26` inside Dec 2026) → conservative fencing applies.
  - After auth + fresh scanner resolution (`H27`), orderly shutdown writes `clean_shutdown.marker` (excluding provably superseded `Z26` from marker veto) → orderly reboot #2 hits valid-marker early return (`0` new `Z26` rows).
  - Repeated *dirty* crashes before `2027-01-01 00:00Z` conservatively retain existing behavior (explicitly narrowed guarantee; zero premature suppression without authority).
  - From `2027-01-01 00:00Z` onward, even repeated *dirty* boots cap `omitted_tail` at `terminal_horizon_utc` (`0` post-delivery rows).

### `DR-NEW-001` — Closed via Terminal-Horizon Capping (`SPEC v3 §4.3 Rule 1`, `PLAN v3 Slice 3`)
- **Disposition:** **ACCEPT**
- **First-time historical integrity protection rule:**
  - **NEVER suppress** `unknown_floor`, `partial_parquet`, `journal_close_intent`, `dirty_startup_horizon_verify`, or any `omitted_tail` sub-span before `terminal_horizon_utc = first_of_next_month_utc(year, month)`.
  - For definitely-expired untracked streams with no journal intent, cap **only** the `omitted_tail` upper bound to `min(expected_horizon, terminal_horizon_utc)`.
  - **Proof:** A retired dataset with **no** prior fence and a pre-retirement deficit (`wm_end < terminal_utc`, or `unknown_floor`/`partial_parquet`) still gets its integrity fence written on dirty boot, keeping `R04` (`context_service.py:1240-1269`) and same-mode reactivation fail-closed even after a clean process marker. Post-delivery redundant tails (`>= terminal_utc`) are never manufactured.
  - Isolated fixture explicitly added in `SPEC v3 §5.1` and `PLAN v3 Slice 3`.

### `DR-004` (Previously `RESOLVED_AT_DESIGN_STAGE` — Scope & Slice Numbering Aligned)
- Durable deletion remains **excluded**; retention + terminal-horizon capping lives cleanly in `PLAN v3 Slice 3`; `PLAN v3 Slice 4` is Documentation Sync & Governance Gates (resolving the counter-review v2 numbering typo).
- **Owner confirmation note (`V2-08`):** Long explicitly confirmed in the planning session on `2026-12-29` (`"Tôi đồng ý các đề xuất của bạn cho Owner Decision (DR-004) và Gate V1 (DR-001)"`) approving Retention + Suppression (no durable deletion) and Gate V1 execution.

---

## 2. Complete Document List for Reviewer Verification (Full Paths)

1. **R1 Response & Closure Packet (v3 — this file):**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r1-response-v3.md`
2. **Candidate SPEC v3:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v3.md`
3. **Candidate Implementation PLAN v3:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v3.md`
4. **Prior Candidate v2 Package (retained untouched for audit):**
   - `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-counter-review-v2.md`
   - `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v2.md`
   - `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v2.md`
5. **Original v1 Baseline (retained untouched):**
   - `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences.md`
   - `C:\Users\Admin\.gemini\antigravity\brain\1fd8c23c-97d4-4cb7-9079-cc784fd008ad\implementation_plan.md`

---

## 3. Readiness Status
- **Status:** **`READY_FOR_FINAL_REVIEW`** (Round 2)
- Zero tracked code modifications; ready for Independent Reviewer sign-off on Candidate v3.
