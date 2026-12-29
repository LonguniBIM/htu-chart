# Narrowed Final Return Packet — Round 4 Response (`TP-20261229-01`, Candidate v6)

- **Cycle ID:** `TP-20261229-01`
- **Responding To:** `E:\Download\Data Analysis\TP-20261229-01-Lightchart-Final-Design-Review-R4-Candidate-v5.md`
- **Repository Baseline:** `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, commit `9d8db060da403758b2b09422434e52ebc7e7ac65` (verified unchanged; zero tracked code edits; v1–v5 documents preserved untouched)
- **Owner Direction (`2026-12-29`):** Explicitly selected Option 1 — **defer `DR-002` (watchdog cooldown deferral)** out of this cycle and close **`DR-003`** with a fail-closed stop-completion receipt, retaining already-closed `DR-001`, `DR-004`, and `DR-NEW-001`.
- **Candidate v6 Package:**
  - Return Packet (this file): `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r4-response-v6.md`
  - Candidate SPEC v6: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v6.md`
  - Candidate PLAN v6: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v6.md`

---

## 1. Resolution of Remaining Round 4 Items

### `DR-002` — Explicitly Deferred Out of Cycle (`SPEC v6 §3`, `PLAN v6 §0`)
- Removed Part B (watchdog cooldown deferral) from this cycle by Owner decision (`2026-12-29`).
- Zero changes to `watchdog_degraded_retry`, `derived_15m_barrier_cooldowns`, shared HTTP `429` breaker, or global recovery scheduling.
- Eliminates all unverified provider publication-timing assumptions while Part A (`DR-001`) still resolves the live early-close `1d` deadlock and all 9 CME early-close holidays.

### `DR-003` — Closed via Fail-Closed `ShutdownAuthorityReceipt` + `main.py` Completion Gate (`SPEC v6 §4.3`, `PLAN v6 Slice 2`)
1. **Staged locally, published ONLY on completed teardown:** Inside `LiveFeedService.stop()`, `self._shutdown_authority_receipt` is cleared immediately (`None`), scanner work is frozen (`_stopping = True`, `_scanner_generation += 1`), and valid authority is staged in a **local variable** while live `_authoritative_front_contracts` is cleared. The immutable `ShutdownAuthorityReceipt(boot_id, stop_seq, stop_completed=True, fronts=MappingProxyType(staged_fronts))` is assigned **only after all `stop()` teardown steps complete normally**. Any `BaseException` (including `TimeoutError` / `CancelledError`) leaves `_shutdown_authority_receipt = None`.
2. **Double gate in `main.py:388–424`:** `main.py` checks `live_stop_completed = (live_stop_task in done_live and not live_stop_task.cancelled() and live_stop_task.exception() is None)` and calls `finalize_clean_shutdown_marker()` **only** when `live_stop_completed and drain_res.status == "QUIESCED_CLEAN"`; otherwise it calls `live_feed_service.discard_shutdown_authority_receipt()` and skips marker creation.
3. **Defense in depth inside `finalize_clean_shutdown_marker()`:** Validates `receipt.stop_completed and receipt.boot_id == self._boot_id and receipt.stop_seq == self._stop_seq`, falls back to `{}` if absent/invalid, and clears `_shutdown_authority_receipt = None` in `finally`.
4. **Discriminating test added (`SPEC v6 §5.2`, `PLAN v6 Slice 2`):** Pauses `stop()` on an async seam after local capture, forces feed-stop timeout/cancellation in `main.py` while `executor_arbiter` returns `QUIESCED_CLEAN` and queue/journal guards are clean, and asserts **0 marker writes** and `_shutdown_authority_receipt is None`.

### Unchanged Closed Tracks
- `DR-001` (shared session-anchored `pad_open_1d_rest_end_ts`), `DR-004` (existing-row retention, durable deletion excluded), and `DR-NEW-001` (first-time historical protection + scoped post-expiry `omitted_tail` cap) remain unchanged.

---

## 2. Complete Document List for Reviewer Verification (Full Paths)

1. **R4 Response & Closure Packet (v6 — this file):**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-r4-response-v6.md`
2. **Candidate SPEC v6:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v6.md`
3. **Candidate Implementation PLAN v6:**
   `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\10-feed-recovery-early-close-1d-watchdog-expired-fences-plan-candidate-v6.md`

---

## 3. Readiness Status
- **Status:** **`READY_FOR_FINAL_REVIEW`** (Narrowed Candidate v6 — `DR-002` deferred, `DR-003` stop-completion receipt added)
- Zero tracked code modifications.
