# Implementation Plan: BT_7H Indicator, Live Custom Timeframes, 135m Revert Alerts & MTF Telemetry Dataset (Milestone 1)

> **Spec Reference:** [07-bt7h-indicator-alerts-dataset.md](./07-bt7h-indicator-alerts-dataset.md)
> **Status:** Ready for Human Review (no production code modified yet)

---

## 1. Architecture & Data-Flow Overview

```text
TopstepX SignalR Ticks
   │
   ▼
BarAggregator (backend/app/engine/bar_aggregator.py)
   │  adds "45m", "135m", "405m" to live aggregation
   ▼
LiveFeedService (backend/app/services/live_feed_service.py)
   ├──► WsBroadcaster ──► Frontend ChartPane ("15m","45m","135m","405m" live bars + BT_7H overlay)
   └──► on_bar_signal (closed 135m bars, LIVE & non-recovery only)
           │
           ▼
        AlertService (backend/app/services/alert_service.py)
           ├──► BT_7H + Case 1-4 Engine (backend/app/engine/bt7h.py, bt7h_signals.py)
           │       ├──► SQLite Outbox -> TelegramClient (1st Case 1-4 event per BT_7H zone; 4-TF Trend Magic summary)
           │       └──► Bt7hDatasetService -> SQLite bt7h_signal_events (ALL Case 1-4 events + 4-TF features)
           │
HistoryBackfillService / ParquetStore
   ├──► /api/market/bars (configurable lookback up to full contract history)
   ├──► /api/agent/... or /api/bt7h/zones (405m BT_7H overlay onto 15m/45m/135m/405m)
   └──► Bt7hDatasetService.scan_historical() -> SQLite bt7h_signal_events (+1/+3/+6 MFE/MAE) -> CSV/JSON export
```

### Layer Compliance (`ARCH-001`..`ARCH-006`)
- `backend/app/engine/` stays 100% pure (no DB, network, or clock I/O): houses `bt7h.py` (`BT_7H` state machine) and `bt7h_signals.py` (`Case 1–4` classifier, 4-TF feature snapshot builder, Telegram formatter).
- `backend/app/storage/sqlite_store.py` owns the `bt7h_signal_events` schema, idempotent upserts, first-per-zone lookup, and query methods.
- `backend/app/services/` coordinates `LiveFeedService`, `HistoryBackfillService`, `AlertService`, and `Bt7hDatasetService`.
- `../lightweight-charts/` remains untouched.

---

## 2. Work Packages (WP1–WP4)

### WP1 — Live Custom Timeframes (`45m`, `135m`, `405m`) & Configurable Lookback UI

**Goal:** Remove `Hist only` from `45m`, `135m`, and `405m` by enabling live tick aggregation + WS streaming, and allow users to adjust history lookback bars/days from the UI up to full contract history.

- **Backend Changes:**
  - `backend/app/engine/bar_aggregator.py`: Update `DEFAULT_AGGREGATION_TIMEFRAMES` to include `"45m"`, `"135m"`, `"405m"` alongside `("1m", "5m", "15m", "1h", "4h", "1d")`.
  - `backend/app/services/live_feed_service.py`: Verify `recovery_timeframes` and live persistence/broadcast paths cleanly cover `"45m"`, `"135m"`, `"405m"`, including initial backfill bar counts for custom HTF buckets on reconnect.
  - `backend/app/api/routes_market.py`: Support configurable `days` / `limit` parameters cleanly for `15m`, `45m`, `135m`, `405m` (preserving `days <= 365`, `limit <= 50000` bounds and Parquet backfill up to available contract history).
- **Frontend Changes:**
  - `frontend/src/api/types.ts`: Update `isLiveWsTimeframe` (and related supported-live-timeframe constants) to include `"45m"`, `"135m"`, `"405m"`.
  - `frontend/src/chart/chartSettingsStore.ts`: Add persisted history lookback configuration (e.g., per-timeframe or global `historyLookbackDays` / `historyBarLimit` with sensible extended defaults for `15m`, `45m`, `135m`, `405m`) synced via `/api/chart-settings`.
  - `frontend/src/chart/ChartPane.tsx` & chart toolbar/settings UI: Pass configured lookback into market-bar fetches and expose a compact input control on the UI so users can inspect and adjust loaded bar depth without code edits.
- **Tests:**
  - Backend: Extend `BarAggregator` & `LiveFeedService` unit tests to assert ticks aggregate into `45m`, `135m`, and `405m` buckets (open provisional + finalized closed) using CME Globex `18:00 America/New_York` boundaries.
  - Frontend: Update `frontend/src/api/wsClient.test.ts` and `frontend/src/chart/ChartPane.test.tsx` to verify `45m`, `135m`, `405m` are live WS timeframes (no `Hist only` banner in matching feed mode) and lookback input updates bar fetch queries.

---

### WP2 — Core `BT_7H` Indicator & Multi-Timeframe Overlay (`15m`, `45m`, `135m`, `405m`)

**Goal:** Implement the deterministic `405m` `BT_7H` indicator in `backend/app/engine` and overlay its zones + dashed `50%` lines on `405m`, `135m`, `45m`, and `15m`.

- **Backend Changes:**
  - `backend/app/engine/bt7h.py` (new pure module):
    - `BT7HZone` dataclass (`zone_id`, `kind: Literal["HIGH", "LOW"]`, `start_time_utc`, `end_time_utc: int | None`, `bar1_time_utc`, `bar2_time_utc`, `bot`, `mid`, `top`, `status: Literal["ACTIVE", "CLOSED"]`, `closed_by_time_utc: int | None`).
    - `compute_bt7h_zones(bars_405m: Sequence[OHLCVBar]) -> list[BT7HZone]` implementing the exact 1-way forward state machine (`Red -> Green` / `Green -> Red`, gap-inclusive `min/max(bar1.close, bar2.open)` to `bar2.close`, closing only on closed `405m` `close < mid` / `close > mid`).
    - `active_bt7h_zones_at(zones: Sequence[BT7HZone], ts_utc: int) -> tuple[BT7HZone | None, BT7HZone | None]` for causal lookup at any LTF close timestamp.
  - `backend/app/engine/indicators.py`: Register `Bt7hDetectionRule` (`kind="bt7h"`) in `RuleSpec` / `evaluate_rule_spec` so `BT_7H` integrates cleanly with the app's indicator registry and preset catalog.
  - `backend/app/api/routes_agent.py` (or `backend/app/api/routes_bt7h.py`): Ensure when `BT_7H` is applied to a pane on `15m`, `45m`, `135m`, or `405m`, the backend computes zones from the contract's `"405m"` bars (causal to replay cursor if active) and maps zone boxes + `50%` mid lines onto the target pane's bar axis.
- **Frontend Changes:**
  - `frontend/src/chart/ChartPane.tsx` (and indicator box/line renderer): Render `BT_7H_HIGH` / `BT_7H_LOW` zones using the `#a855f7` purple palette (`fillOpacity: 0.2`) and dashed `50%` `mid` line on `405m`, `135m`, `45m`, and `15m`.
- **Tests:**
  - `backend/tests/test_bt7h_indicator.py`: Verify gap-inclusive boundaries, wick-sweep-without-close survival, `mid`-close termination, zero-repaint prefix invariance (`compute_bt7h_zones(bars[:k])`), and MTF projection onto `15m/45m/135m` bars.

---

### WP3 — Background `135m` Case `1–4` Detector & 1st-per-zone Telegram Alert

**Goal:** Detect `CASE_1_SUPER_REVERSE` through `CASE_4_WEAK_REVERSE` whenever a `135m` bar closes in live mode, sending a single Telegram alert per `BT_7H` zone with a 4-TF `Trend Magic` summary.

- **Backend Changes:**
  - `backend/app/engine/bt7h_signals.py` (new pure module):
    - `BT7HCaseType = Literal["CASE_1_SUPER_REVERSE", "CASE_2_STRONG_REVERSE", "CASE_3_MEDIUM_REVERSE", "CASE_4_WEAK_REVERSE"]`.
    - `classify_bt7h_135m_case(zone: BT7HZone, prev_135m: OHLCVBar, curr_135m: OHLCVBar) -> BT7HCaseType | None` implementing the exact Case `1–4` priority order for `LOW` and symmetric mirror for `HIGH`.
    - `build_mtf_feature_snapshot(...)` computing synchronized `Trend Magic (20, 5, 1.0)` (`value`, `dir`, `close_vs_tm_ticks`, `tm_bars_since_flip`, `cci_20`, `atr_5`) and `Volume` (`volume`, `vol_sma20`, `vol_ratio`, `bar_dir`) across `15m`, `45m`, `135m`, and `405m` using strictly bars closed at or before `curr_135m` close.
    - `format_bt7h_telegram_message(event: ...)` formatting concise Telegram text with symbol, zone type, `mid`, `Case 1–4` label, NY/VN time, and **4-TF `Trend Magic` summary (`15m / 45m / 135m / 405m`)**.
  - `backend/app/engine/alert_engine.py` & `backend/app/services/alert_service.py`:
    - Hook closed `135m` bar events from `LiveFeedService` (`tag is None` and `not event.is_recovered_historical`).
    - Resolve active `405m` `BT_7H` zones and `15m/45m/135m/405m` bars up to the `135m` close timestamp.
    - For every detected `Case 1–4` event: persist to `bt7h_signal_events` (WP4), check SQLite whether `zone_id` has already triggered a Telegram alert; **only if first in zone**, enqueue into SQLite alert outbox for Telegram delivery.
- **Tests:**
  - `backend/tests/test_bt7h_signals.py`: Matrix tests covering all 4 Cases (`1, 2, 3, 4`) for both `BT_7H_LOW` and `BT_7H_HIGH`, boundary equality (`low == mid`, `close == open`, `close == mid`), 1st-per-zone Telegram gating vs 2nd/3rd event suppression, `F03` recovery suppression, and Telegram message format verification.

---

### WP4 — SQLite `bt7h_signal_events` Dataset, Historical Backfill Scanner & CSV/JSON Export

**Goal:** Store every `Case 1–4` event (live and historical) with full 4-timeframe telemetry and forward MFE/MAE outcomes for quantitative pattern discovery.

- **Storage Schema (`backend/app/storage/sqlite_store.py`):**
  Create table `bt7h_signal_events` with idempotent unique constraint `UNIQUE(symbol, contract_id, zone_id, bar_135m_time_utc)`:
  - **Identity & Trigger Context:**
    `id`, `symbol`, `contract_id`, `zone_id`, `zone_kind` (`HIGH` / `LOW`), `zone_start_time_utc`, `zone_bot`, `zone_mid`, `zone_top`, `zone_width_ticks`, `bar_135m_time_utc`, `bar_135m_close_utc`, `ny_session_bucket`, `case_type` (`CASE_1_SUPER_REVERSE`..`CASE_4_WEAK_REVERSE`), `is_first_in_zone`, `telegram_sent`, `is_live`.
  - **Trigger `135m` Candle Metrics:**
    `bar_open`, `bar_high`, `bar_low`, `bar_close`, `bar_volume`, `sweep_depth_ticks`, `wick_ratio`, `body_ratio`.
  - **4-Timeframe Telemetry Columns (for each `tf` in `15m`, `45m`, `135m`, `405m`):**
    `tm_{tf}_value`, `tm_{tf}_dir` (`BULL` / `BEAR`), `tm_{tf}_dist_ticks`, `tm_{tf}_bars_since_flip`, `cci_{tf}`, `atr_{tf}`, `vol_{tf}`, `vol_sma20_{tf}`, `vol_ratio_{tf}`, `bar_{tf}_dir`.
  - **Historical Outcome Columns (populated by historical scanner for research):**
    `mfe_1bar_ticks`, `mae_1bar_ticks`, `mfe_3bar_ticks`, `mae_3bar_ticks`, `mfe_6bar_ticks`, `mae_6bar_ticks`, `created_at_utc`.
- **Service & API Changes:**
  - `backend/app/services/bt7h_dataset_service.py` (new service):
    - `record_live_event(...)` called from `AlertService`.
    - `scan_historical(contract_id, symbol, start_ts, end_ts, live_mode)` reading Parquet/HistoryBackfill bars for `405m`, `135m`, `45m`, `15m`, walking causally bar-by-bar, computing 4-TF features + forward `+1/+3/+6` MFE/MAE, and upserting into `bt7h_signal_events` with `is_live=False, telegram_sent=False`.
    - `export_events(format="csv" | "json", symbol=..., contract_id=..., case_type=..., start_ts=..., end_ts=...)`.
  - `backend/app/api/routes_bt7h.py` (registered in `backend/app/main.py`):
    - `GET /api/bt7h/zones` — query `405m` `BT_7H` zones for overlay/inspection.
    - `GET /api/bt7h/events` — query `bt7h_signal_events` (`JSON`) or `format=csv` download (`Content-Disposition: attachment`).
    - `POST /api/bt7h/scan` — trigger historical backfill scan for a contract/symbol (idempotent, never sends Telegram).
- **Tests:**
  - `backend/tests/test_bt7h_dataset.py`: Verify SQLite migration, idempotency on repeated `scan_historical` runs, zero-look-ahead 4-TF feature alignment at exact `bar_135m_close_utc`, MFE/MAE forward calculation accuracy, and CSV/JSON export validation.

---

## 3. Verification & S-L-P Execution Gates

When Milestone 1 implementation begins under `slp-orchestrator`:
1. **Static & Architecture Gate:** `.venv\Scripts\python.exe harness\scripts\arch_check.py` must pass (`exit 0`, zero `SEC-*`, `ARCH-*`, `SLOP-*`, `MOD-001`, `TEST-001` violations).
2. **Backend & Frontend Tests:** `harness\scripts\build_verifier.py` running `pytest` on backend tests + `vitest` / `tsc` on frontend tests with zero skipped/empty suites.
3. **Documentation Updates (in implementation PR):** Update [docs/features/README.md](./README.md) and [docs/statecharts.md](../statecharts.md) to reflect `BT_7H` state transitions and new routes.
4. **Independent 2-Pass Review:** Run `codex_room_review.py` on the immutable candidate SHA.
5. **Runtime Smoke Verification:** Run `verify_app.py` (`doctor` + isolated `smoke`) including live `45m/135m/405m` status, `BT_7H` overlay response, and `/api/bt7h/events` export check.

---

## 4. Implementation TODO Checklist

- [ ] **WP1:** Add `"45m"`, `"135m"`, `"405m"` to `DEFAULT_AGGREGATION_TIMEFRAMES` and `LiveFeedService` recovery/broadcast.
- [ ] **WP1:** Update `isLiveWsTimeframe` and remove `Hist only` restriction on `45m/135m/405m` in `ChartPane.tsx`.
- [ ] **WP1:** Add persisted lookback days/bars preference in `chartSettingsStore.ts` + UI input control + extended contract history loading.
- [ ] **WP1:** Add backend & frontend tests for `45m/135m/405m` live aggregation and lookback control.
- [ ] **WP2:** Implement pure `BT_7H` state machine in `backend/app/engine/bt7h.py` (`BT_7H_HIGH` / `BT_7H_LOW`, gap-inclusive, `mid` close rule).
- [ ] **WP2:** Register `bt7h` rule in `indicators.py` and project `405m` zones onto `15m`, `45m`, `135m`, and `405m` chart panes (`#a855f7` + dashed `50%` line).
- [ ] **WP2:** Write unit tests in `backend/tests/test_bt7h_indicator.py`.
- [ ] **WP3:** Implement `Case 1–4` classifier, 4-TF `Trend Magic` + `Volume` snapshot builder, and Telegram formatter in `backend/app/engine/bt7h_signals.py`.
- [ ] **WP3:** Wire closed `135m` bar evaluation into `AlertService` with 1st-per-zone Telegram gating and `F03` non-live/recovery suppression.
- [ ] **WP3:** Write unit tests in `backend/tests/test_bt7h_signals.py`.
- [ ] **WP4:** Add `bt7h_signal_events` table and queries in `backend/app/storage/sqlite_store.py`.
- [ ] **WP4:** Implement `Bt7hDatasetService` (`record_live_event`, `scan_historical` with `+1/+3/+6` MFE/MAE, CSV/JSON export) and `routes_bt7h.py`.
- [ ] **WP4:** Write unit & integration tests in `backend/tests/test_bt7h_dataset.py`.
- [ ] **Gate:** Update `docs/features/README.md` & `docs/statecharts.md`, run `arch_check.py`, `build_verifier.py`, `codex_room_review.py`, and `verify_app.py`.

---

## 5. Audit Validation Appendix (Commit `c03693fff61a47ffa5161b7f8efd5bd609189443`)

All 8 design/integration gaps (`F-01`–`F-08`) identified against commit `c03693f` and the initial Milestone 1 Spec/Plan were validated against the actual codebase and **Accepted**. All 3 inferred Owner decisions (`D-01`–`D-03`) were validated independently and recorded as **adopted under standing authorization**.

### 5.1 Environment & Verification Correction
- `.venv\Scripts\python.exe` does not exist at the repository root; the active Python environment with `argon2` and test dependencies is `backend\.venv\Scripts\python.exe`. Use `backend\.venv\Scripts\python.exe` for `arch_check.py`, `pytest`, and `build_verifier.py`.

### 5.2 Accepted Findings & Integrated Plan Remediations (`F-01`–`F-08`)

1. **`F-01` (High) — Browser-independent scanner contract lifecycle (`LiveFeedService`):**
   - `sync_ws_contracts()` (`live_feed_service.py:476-510`) prunes WS-only contracts and stops the hub when `_explicit_contracts | _ws_contracts` becomes empty, and `set_active_contracts()` has no callers in `backend/app/`.
   - **Remediation (WP3):** On scanner enablement and successful auth/reconnect/rollover, resolve active contracts for `MES`, `MNQ`, `MYM`, and `MGC` and register them via `set_active_contracts()` independently of `_ws_contracts`. Rebuild/recover cleanly on feed-mode switch or expiry rollover without stitching two expiries, and expose per-contract scanner readiness and last processed close-time.
2. **`F-02` (High) — Close-time snapshot synchronization & zone activation separation (`WP2–WP3`):**
   - `_persist_and_signal_events()` (`live_feed_service.py:2782-2898`) persists and signals one `AggregatedBarEvent` at a time in ascending TF order (`135m` before `405m`), while `OHLCVBar.time` (`ohlcv.py:32-35`) is bar-open UTC.
   - **Remediation (WP2–WP3):** At a shared close-time `T`, persist all closed timeframes before dispatching the `135m` detector. Track watermarks per `(provider, live_mode, contract_id, timeframe)` using `bucket_bounds()`, filter snapshots strictly with `bucket_end_utc <= T` (waiting boundedly for missing required TFs or marking incomplete), separate `activated_at_close_utc <= T < invalidated_at_close_utc` from visual bar-open anchors, and apply `405m` zone transitions at `T` before evaluating `135m`.
3. **`F-03` (High) — Lookback-independent canonical state & deterministic `zone_id` (`WP1–WP4`):**
   - `step_trend_magic()` (`indicators.py:310-365`) and `BT_7H` both depend on recursive prior state, so starting from an arbitrary display lookback or scan `start_ts` mutates zone and indicator state.
   - **Remediation (WP1–WP4):** Decouple canonical calculation history (bootstrap from earliest available contract history or a versioned `(provider, live_mode, contract_id, calculation_version)` checkpoint storing both `BT_7H` and `TrendMagicState`) from the UI display/output window. Derive deterministic `zone_id` from `(provider, live_mode, contract_id, calculation_version, kind, bar1_time_utc, bar2_time_utc)` and record quality flags when prefix history is truncated.
4. **`F-04` (High) — Single SQLite transaction for event insert, zone claim & outbox (`WP3–WP4`):**
   - `AlertService.enqueue_candidate()` (`alert_service.py:161-174`) commits via `sqlite_store.py:1504` independently, and `alert_outbox`'s `UNIQUE` key (`sqlite_store.py:473-481`) is per bar rather than per zone.
   - **Remediation (WP3–WP4):** Add `bt7h_zone_alert_claims` with `UNIQUE(provider, live_mode, contract_id, calculation_version, zone_id)` and execute `bt7h_signal_events` insert, `bt7h_zone_alert_claims` insert, `alert_outbox` insert, and `outbox_id` linkage inside one SQLite transaction on the same connection. Keep the claim reserved across `PENDING`, `DELIVERED`, `EXPIRED`, and `FAILED`.
5. **`F-05` (High) — Source/feed-mode identity & non-destructive historical upsert (`WP4`):**
   - `StorageDatasetKey` (`instruments.py:126-156`) separates `provider`, `live_mode`, `contract_id`, and `timeframe`, whereas the initial WP4 schema omitted `provider`/`live_mode`/`calculation_version` and risked overwriting live provenance during historical rescans.
   - **Remediation (WP4):** Include `provider`, `live_mode`, and `calculation_version` in event/zone/claim keys; separate `observed_live` and `observed_historical` provenance from market `live_mode`; restrict historical conflict upserts to outcome/quality enrichment without resetting `observed_live`, `outbox_id`, or delivery audit.
6. **`F-06` (Medium) — Bounded scan jobs & streaming/paginated export (`WP4`):**
   - `HistoryBackfillService.sync_and_read_bars()` (`history_service.py:258-285`) backfills all missing intervals before applying `limit`, risking contention with live persistence/alerts.
   - **Remediation (WP4):** Model `POST /api/bt7h/scan` as a bounded single-worker async job (following `backtest_service.py:591-625`) with finite queue, duplicate coalescing, span/bar/deadline limits, off-event-loop compute, and short DB write batches; paginate/stream `GET /api/bt7h/events` with bounded page/export limits.
7. **`F-07` (Medium) — Enqueue vs confirmed delivery status separation (`WP3–WP4`):**
   - `AlertService._dispatch_record_locked()` (`alert_service.py:204-210`) sends HTTP before `mark_outbox_delivered()` and `TelegramClient.send_message()` (`telegram.py:138-146`) treats timeouts as transient retries.
   - **Remediation (WP3–WP4):** Store `outbox_id` on `bt7h_signal_events`, derive delivery state from `alert_outbox` (marking delivered/sent only on confirmed Telegram success), include a stable `event_id` in Telegram messages, and align acceptance criteria with **D-01**.
8. **`F-08` (Medium) — Explicit quality, source-time & outcome-horizon columns (`WP4`):**
   - `HistoryQueryResult` (`history_service.py:485-495`) provides `is_complete`, `truncated`, `provider_gap`, and `quarantined_count`, which were missing from the initial WP4 schema/export contract.
   - **Remediation (WP4):** Add `quality_flags_json`, per-TF `source_{tf}_bar_close_utc` timestamps, coverage provenance, and horizon-completeness booleans (`mfe_*`/`mae_*` remain `NULL` when horizon bars are incomplete or gapped, never `0`).

### 5.3 Adopted Owner Decisions & Verification Separation

| ID | Adopted Decision (Source & Rationale) | Owner Decision Status | Technical Verification Status |
| :--- | :--- | :--- | :--- |
| **D-01** | One durable notification intent per `BT_7H` zone with bounded retries under existing outbox TTL; rare duplicate Telegram deliveries after ambiguous timeout/crash are permitted; delivery status (`DELIVERED`/`FAILED`/`EXPIRED`) stays distinct from enqueue status (`PENDING`), with stable `event_id` in the Telegram payload. *(Source: Prior Audit D-01 suggested response; matches `alert_service.py:204-240` & `telegram.py:124-146`.)* | **Owner decision — adopted under standing authorization** | **Verified** |
| **D-02** | Forward MFE/MAE referenced to trigger `135m` `close`, direction-aware (`LOW`=long, `HIGH`=short), non-negative ticks over the next `1`/`3`/`6` closed `135m` bars excluding the trigger bar; incomplete or gapped horizons remain `NULL` with quality flags; research excursion labels only (not executable fills or P&L). *(Source: Prior Audit D-02 suggested response; prevents premature Milestone 2 execution bias.)* | **Owner decision — adopted under standing authorization** | **Not applicable** (domain spec; verify via WP4 unit tests) |
| **D-03** | Versioned New York research-session buckets (`session_bucket_version = "ny_research_v1"`: `ASIA` `[18:00,00:00)`, `LONDON` `[00:00,09:30)`, `NY_RTH` `[09:30,16:00)`, `NY_PM` `[16:00,18:00)` in `America/New_York`) classified by trigger close time using half-open intervals across `MES`, `MNQ`, `MYM`, `MGC`; documented as cross-market research labels, not official product-specific RTH. *(Source: Prior Audit D-03 suggested response; aligns with `session_calendar.py`.)* | **Owner decision — adopted under standing authorization** | **Verified** (`session_calendar.py` lacks these 4 buckets) |

### 5.4 Updated Milestone 1 TODO Checklist (Post-Validation)

- [ ] **WP1 (F-03):** Decouple UI display lookback from canonical calculation history in `chartSettingsStore.ts` / API fetches.
- [ ] **WP2 (F-02, F-03):** Add `activated_at_close_utc` and `invalidated_at_close_utc` to `BT7HZone` (separate from visual bar-open anchors), deterministic `zone_id` (`provider`, `live_mode`, `contract_id`, `calculation_version`, `kind`, `bar1_time_utc`, `bar2_time_utc`), and versioned `BT_7H` + `TrendMagicState` prefix/checkpoint bootstrapping.
- [ ] **WP3 (F-01):** Register background scanner contracts (`MES`, `MNQ`, `MYM`, `MGC`) via `LiveFeedService.set_active_contracts()` on startup/auth/reconnect/rollover independently of `_ws_contracts`, with per-contract readiness telemetry and no cross-expiry state stitching.
- [ ] **WP3 (F-02):** Synchronize `LiveFeedService._persist_and_signal_events()` so all closed bars sharing close-time `T` persist before `135m` signal evaluation, applying `405m` zone transitions at `T` first and filtering snapshots strictly by `bucket_end_utc <= T`.
- [ ] **WP3 (F-04, F-07, D-01):** Implement atomic SQLite transaction (`bt7h_signal_events` + `bt7h_zone_alert_claims` `UNIQUE` + `alert_outbox` + `outbox_id` link) on a single connection; keep reservation across all outbox terminal states and include stable `event_id` in Telegram messages.
- [ ] **WP4 (F-05, F-08, D-02, D-03):** Expand `bt7h_signal_events` schema & CSV/JSON export with `provider`, `live_mode`, `calculation_version`, `observed_live`, `observed_historical`, `outbox_id`, `quality_flags_json`, per-TF `source_{tf}_bar_close_utc`, `session_bucket_version`, `ny_session_bucket`, and nullable `+1/+3/+6` `MFE/MAE` with horizon-completeness flags; preserve live provenance on historical conflict upserts.
- [ ] **WP4 (F-06):** Implement `POST /api/bt7h/scan` as a bounded single-worker async job (queue cap, coalescing, span/bar/deadline bounds, off-loop compute, short DB batches) and bound/paginate `GET /api/bt7h/events`.
- [ ] **Verification Gate:** Update gate docs to run via `backend\.venv\Scripts\python.exe` (`arch_check.py`, `pytest`, `build_verifier.py`).
