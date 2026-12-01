# Feature Specification: BT_7H Indicator, Live Custom Timeframes, 135m Revert Alerts & MTF Telemetry Dataset (Milestone 1)

> **Status:** Draft for Review (`Milestone 1`)
> **Scope:** Read-only market analysis, multi-timeframe chart visualization, background Telegram alerting, and structured research dataset collection for `MES`, `MNQ`, `MYM`, `MGC`.
> **Deferred Scope (`Milestone 2`):** Entry execution rules, dynamic contract sizing (`< 1%` account equity per trade), `16:50–18:00 EST` rollover flattening policy, and automated backtest strategy engine.

---

## 1. Overview & User Value

`BT_7H` is a multi-timeframe Point-of-Interest (POI) and reversal-detection workflow anchored on the CME Globex **`405m`** (`6h 45m`, `7h`-class) candle structure and confirmed on the **`135m`** (`2h 15m`) lower timeframe (LTF).

Currently, custom timeframes (`45m`, `135m`, `405m`) display `Hist only` without live WebSocket bar updates, default chart history is capped at `14` days (`~40` bars on `405m`), and no automated mechanism exists to track `BT_7H` zones, trigger background Telegram notifications on `135m` reversals, or record multi-timeframe (`15m`, `45m`, `135m`, `405m`) context for quantitative research.

Delivering Milestone 1 provides:
1. **True Live Custom Timeframes (`45m`, `135m`, `405m`) + Configurable History Lookback:** Real-time tick-aggregated candles on custom timeframes and user-adjustable history depth on the UI up to the full quarterly contract history available from TopstepX.
2. **Causal, Non-Repainting `BT_7H` Indicator & Multi-Timeframe Overlay:** Automatic rendering of active and historical `BT_7H_HIGH` / `BT_7H_LOW` zones and their `50%` (`mid`) equilibrium lines on `405m`, `135m`, `45m`, and `15m`.
3. **Background `135m` Revert Confirmation & Telegram Alerts:** Server-side evaluation on every closed `135m` bar regardless of which chart or timeframe is open in the UI, sending a single first-per-zone Telegram alert with a 4-timeframe `Trend Magic` summary.
4. **Research-Grade MTF Telemetry Dataset (`bt7h_signal_events`):** Persistent SQLite storage + historical backfill scanner + CSV/JSON export capturing every `Case 1–4` occurrence alongside synchronized `15m`, `45m`, `135m`, and `405m` `Trend Magic`, `CCI`, `ATR`, `Volume`, and candle-structure features so an AI agent or analyst can identify repeatable patterns for Milestone 2.

---

## 2. Exact Domain Definitions

### 2.1 `BT_7H` Zone State Machine (`405m` HTF, Causal & Zero-Repaint)

All `BT_7H` zone evaluations run strictly on **closed `405m` bars** ordered chronologically (`bar[0], bar[1], ...`), using a one-way forward state machine with two independent state tracks: `HIGH` and `LOW`.

Let consecutive closed `405m` bars be `bar1` (previous) and `bar2` (current), where:
- A bar is **bullish (`Green`)** if `close >= open`, and **bearish (`Red`)** if `close < open`.
- Gap-inclusive zone bounds bridge any session/weekend gap between `bar1.close` and `bar2.open`.

#### `BT_7H_LOW` Track (`Red -> Green`)
- **Transition to `ACTIVE`:** When no `BT_7H_LOW` zone is currently `ACTIVE` and `[bar1, bar2]` forms a `Red -> Green` color-change pair (`bar1.close < bar1.open` and `bar2.close >= bar2.open`):
  - `bot = min(bar1.close, bar2.open)`
  - `top = bar2.close`
  - `mid = (bot + top) / 2` (the `50%` level)
  - `start_time_utc = bar2.time` (or visual anchor spanning from `bar1.time` / `bar2.time` per overlay convention, causally emitted only after `bar2` closes)
- **Transition to `CLOSED`:** While a `BT_7H_LOW` zone is `ACTIVE`, if a subsequent closed `405m` bar `bar_k` satisfies **`bar_k.close < mid`**:
  - The active zone closes at `end_time_utc = bar_k.time` (wick sweeps below `bot` or `mid` without closing `< mid` keep the zone `ACTIVE`).
  - Immediately starting at `[bar_{k-1}, bar_k]` and forward, the state machine waits for the **next `Red -> Green` pair** to open the subsequent `BT_7H_LOW` zone.

#### `BT_7H_HIGH` Track (`Green -> Red`)
- **Transition to `ACTIVE`:** When no `BT_7H_HIGH` zone is currently `ACTIVE` and `[bar1, bar2]` forms a `Green -> Red` color-change pair (`bar1.close >= bar1.open` and `bar2.close < bar2.open`):
  - `top = max(bar1.close, bar2.open)`
  - `bot = bar2.close`
  - `mid = (bot + top) / 2` (the `50%` level)
- **Transition to `CLOSED`:** While a `BT_7H_HIGH` zone is `ACTIVE`, if a subsequent closed `405m` bar `bar_k` satisfies **`bar_k.close > mid`**:
  - The active zone closes at `end_time_utc = bar_k.time`.
  - Immediately starting at `[bar_{k-1}, bar_k]` and forward, the state machine waits for the **next `Green -> Red` pair** to open the subsequent `BT_7H_HIGH` zone.

---

### 2.2 `135m` LTF Revert Confirmation Cases (Numbered `1`–`4`)

Every time a **`135m`** bar closes (`curr`, with prior closed `135m` bar `prev`), it is evaluated against any currently `ACTIVE` `405m` `BT_7H` zone (`LOW` and/or `HIGH`) as of `curr`'s close time (`bar_135m_close_utc`), anchored strictly to **`mid = 50%`** of that zone.

#### Against `BT_7H_LOW` (Bullish Revert off `mid`)
Evaluated in priority order `1 -> 2 -> 3 -> 4` (at most one case per `135m` bar per zone):
1. **`CASE_1_SUPER_REVERSE`**: `curr.low <= mid` **AND** `curr.close > mid` **AND** `curr.close > curr.open` (sweeps into/below `mid` and closes bullish back above `mid`).
2. **`CASE_2_STRONG_REVERSE`**: `curr.low <= mid` **AND** `curr.close > mid` **AND** `curr.close <= curr.open` (sweeps into/below `mid` and rejects back above `mid`, but candle body is bearish or doji).
3. **`CASE_3_MEDIUM_REVERSE`**: `prev.close < mid` **AND** `curr.close > mid` (prior `135m` bar closed below `mid`; current `135m` bar reverses and closes back above `mid`).
4. **`CASE_4_WEAK_REVERSE`**: `prev.close < mid` **AND** `curr.close > curr.open` **AND** `curr.close <= mid` (prior `135m` bar closed below `mid`; current `135m` bar is bullish but still closes at or below `mid`).

#### Against `BT_7H_HIGH` (Bearish Revert off `mid` — Symmetric Mirror)
Evaluated in priority order `1 -> 2 -> 3 -> 4`:
1. **`CASE_1_SUPER_REVERSE`**: `curr.high >= mid` **AND** `curr.close < mid` **AND** `curr.close < curr.open` (sweeps into/above `mid` and closes bearish back below `mid`).
2. **`CASE_2_STRONG_REVERSE`**: `curr.high >= mid` **AND** `curr.close < mid` **AND** `curr.close >= curr.open` (sweeps into/above `mid` and rejects back below `mid`, but candle body is bullish or doji).
3. **`CASE_3_MEDIUM_REVERSE`**: `prev.close > mid` **AND** `curr.close < mid` (prior `135m` bar closed above `mid`; current `135m` bar reverses and closes back below `mid`).
4. **`CASE_4_WEAK_REVERSE`**: `prev.close > mid` **AND** `curr.close < curr.open` **AND** `curr.close >= mid` (prior `135m` bar closed above `mid`; current `135m` bar is bearish but still closes at or above `mid`).

---

## 3. Functional Requirements (EARS Format)

### 3.1 Live Custom Timeframes & Configurable History Lookback
- **FR-1.1:** The system shall include `"45m"`, `"135m"`, and `"405m"` in live CME Globex tick aggregation (`BarAggregator` and `LiveFeedService`) and WebSocket live-bar subscriptions so that those intervals update in real time alongside `"1m"`, `"5m"`, `"15m"`, `"1h"`, `"4h"`, and `"1d"`.
- **FR-1.2:** When a pane displays `"45m"`, `"135m"`, or `"405m"` in matching feed mode, the UI shall subscribe to live bar updates and shall not display `Hist only (<tf> no live feed)`.
- **FR-1.3:** The system shall support loading extended historical bars for `"15m"`, `"45m"`, `"135m"`, and `"405m"` up to the full quarterly contract history available from TopstepX (within existing `days <= 365` / `limit <= 50000` API bounds).
- **FR-1.4:** The UI shall provide an editable input control allowing the user to adjust the history lookback (in bars or days) for chart loading and persist that preference in SQLite chart settings.

### 3.2 `BT_7H` Indicator & Multi-Timeframe Overlay
- **FR-2.1:** The system shall implement the `BT_7H` state machine (`BT_7H_HIGH` and `BT_7H_LOW`) in the pure `backend/app/engine` layer using only closed `405m` bars (`is_closed = True`) with zero look-ahead or repainting.
- **FR-2.2:** Where the `BT_7H` indicator is enabled on a chart pane, the system shall render both `BT_7H_HIGH` and `BT_7H_LOW` zones (purple `#a855f7` box with fill opacity and a dashed `50%` `mid` line) across `"405m"`, `"135m"`, `"45m"`, and `"15m"` by resolving the underlying `"405m"` bars of the active contract and overlaying the zones causally onto the pane's timeframe.

### 3.3 Background `135m` Detection & Telegram Alerting
- **FR-3.1:** When a live `"135m"` bar closes (`is_closed = True`, `tag is None`, and `is_recovered_historical is False`), the backend `AlertService` shall evaluate `CASE_1` through `CASE_4` against active `405m` `BT_7H` zones independently of whether any browser tab or specific chart timeframe is open.
- **FR-3.2:** When the **first** `Case 1–4` event occurs for a given `BT_7H` zone (`is_first_in_zone = True`), the system shall enqueue exactly one Telegram notification via the durable SQLite outbox. Subsequent `Case 1–4` events on the same zone shall not send additional Telegram notifications.
- **FR-3.3:** The Telegram alert payload shall contain: symbol/contract, zone type (`BT_7H_LOW` or `BT_7H_HIGH`), zone bounds & `mid` (`50%`), `Case 1–4` classification, trigger timestamp (`America/New_York` and `Asia/Ho_Chi_Minh`), and a concise **4-timeframe `Trend Magic (20, 5, 1.0)` status summary** covering `15m`, `45m`, `135m`, and `405m`.

### 3.4 MTF Telemetry Dataset, Historical Scan & Export
- **FR-4.1:** Whenever a `Case 1–4` event is detected on a closed `135m` bar (both live and during historical scans), the system shall persist one record in SQLite (`bt7h_signal_events`, at most 1 event per `(symbol, contract_id, zone_id, bar_135m_time_utc)`).
- **FR-4.2:** Each `bt7h_signal_events` record shall capture synchronized closed-bar state as of `bar_135m_close_utc` across all four timeframes (`15m`, `45m`, `135m`, `405m`):
  - `Trend Magic (20, 5, 1.0)` value, direction (`BULL`/`BEAR`), distance in ticks (`close - tm_value`), bars since last TM flip, `CCI(20)`, and `ATR(5)`.
  - `Volume`, `Vol SMA(20)`, `vol_ratio` (`volume / vol_sma20`), and candle direction (`BULL`/`BEAR`).
  - Zone & trigger-candle context: `zone_bot`, `zone_mid`, `zone_top`, `zone_width_ticks`, `sweep_depth_ticks`, `wick_ratio`, `body_ratio`, `ny_session_bucket` (`ASIA`, `LONDON`, `NY_RTH`, `NY_PM`), `is_first_in_zone`, `telegram_sent`, and `is_live`.
- **FR-4.3:** The system shall provide a **historical backfill scan** command/endpoint that processes stored/backfilled bars for a contract to populate `bt7h_signal_events` (including forward `MFE`/`MAE` outcomes in ticks at `+1`, `+3`, and `+6` `135m` bars) **without** sending Telegram messages (`is_live = False`, `telegram_sent = False`).
- **FR-4.4:** The system shall expose export endpoints/helpers returning `bt7h_signal_events` filtered by symbol/contract/case/date in **CSV** and **JSON** formats for agent and statistical analysis.

---

## 4. Non-Functional Requirements & Repo Invariants

- **NFR-1 (Hard Read-Only Prop Firm — `SEC-001`):** Zero order/position/account write calls or endpoints (`/api/Order/*`, `/api/Position/*`, `/hubs/user`, etc.).
- **NFR-2 (Zero-Secret-in-Browser — `SEC-002`):** Telegram bot tokens, chat IDs, and TopstepX credentials remain server-side only and redacted in logs/errors.
- **NFR-3 (Layer Boundaries — `ARCH-001`, `ARCH-002`):** All `BT_7H`, `Case 1–4`, and MTF feature math lives purely in `backend/app/engine/` (no I/O, no `sqlite3`, no `httpx`); SQLite persistence lives strictly in `backend/app/storage/`.
- **NFR-4 (CME Globex Calendar — `ARCH-005`):** All `15m`, `45m`, `135m`, `405m` bucket boundaries, session resets (`18:00 America/New_York`), and `ny_session_bucket` labels derive from `session_calendar.py` with timezone-aware timestamps.
- **NFR-5 (Zero Look-Ahead & Non-Repaint):** At `135m` bar close time `T`, `405m` `BT_7H` zones and `15m/45m/135m/405m` `Trend Magic` / `Volume` snapshots may only read bars whose `bucket_end_utc <= T`.
- **NFR-6 (Upstream Fork Cleanliness — `ARCH-006`):** `../lightweight-charts/` remains completely untouched.
- **NFR-7 (Reconnect Safety — `F03`):** Historical recovery bars (`is_recovered_historical=True`) and non-`LIVE` feed states must never trigger Telegram alerts.

---

## 5. Acceptance Criteria (Given / When / Then)

1. **Live Custom Timeframes (`45m`, `135m`, `405m`)**
   - **Given** a connected `LiveFeedService` receiving ticks for `CON.F.US.MES.Z26`,
   - **When** the user opens a pane on `135m` or `405m`,
   - **Then** the status bar does not show `Hist only (<tf> no live feed)` and live bar updates stream onto the active candle via WebSocket.
2. **Configurable Lookback Control**
   - **Given** the user adjusts the lookback input (e.g., `60` days or `200` bars) on the UI,
   - **When** the chart refreshes `405m` or `135m`,
   - **Then** `/api/market/bars` fetches up to that window from TopstepX/Parquet and persists the user's lookback preference across page reloads.
3. **`BT_7H` Zone & `15m/45m/135m/405m` Overlay**
   - **Given** closed `405m` bars containing a `Red -> Green` pair with a weekend gap,
   - **When** `BT_7H` evaluates the series and a subsequent `405m` bar sweeps below `bot` without closing `< mid`,
   - **Then** `bot = min(bar1.close, bar2.open)`, `top = bar2.close`, the zone stays `ACTIVE`, and the identical zone box + dashed `50%` line renders on `405m`, `135m`, `45m`, and `15m`.
4. **Cases `1–4` Classification & 1st-per-zone Telegram Gating**
   - **Given** an `ACTIVE` `BT_7H_LOW` zone with `mid = 7028.5` and background `AlertService` enabled,
   - **When** a closed `135m` bar satisfies `low <= 7028.5`, `close > 7028.5`, `close > open` (`CASE_1_SUPER_REVERSE`) while the user is viewing a `5m` chart,
   - **Then** `AlertService` enqueues 1 Telegram message containing the `Case 1` label and `15m/45m/135m/405m` `Trend Magic` summary, and writes 1 row to `bt7h_signal_events` with `is_first_in_zone=True, telegram_sent=True`.
   - **When** a later `135m` bar on the same zone triggers `CASE_3_MEDIUM_REVERSE`,
   - **Then** `bt7h_signal_events` logs a second row (`is_first_in_zone=False, telegram_sent=False`) and **no** second Telegram message is sent.
5. **Historical Backfill Scan & Export**
   - **Given** stored historical bars for `CON.F.US.MES.Z26`,
   - **When** the historical scan runs and the user exports `CSV` and `JSON`,
   - **Then** `bt7h_signal_events` contains all historical `Case 1–4` events with 4-TF `Trend Magic`/volume features and `+1/+3/+6` MFE/MAE columns, zero Telegram alerts are sent, and re-running the scan produces zero duplicate rows.

---

## 6. Error Handling & Edge Cases

| Scenario | Expected System Behavior |
| :--- | :--- |
| Weekend / maintenance gap between `bar1` and `bar2` on `405m` | `BT_7H` bridges `bar1.close` and `bar2.open` using `min/max(bar1.close, bar2.open)` and `bar2.close`. |
| Unclosed live `405m` or `135m` bar (`is_closed = False`) | Excluded from `BT_7H` state transitions and excluded from `Case 1–4` / Telegram triggers until finalized on bar close. |
| SignalR disconnect / reconnect backfill (`F03`) | Recovered historical `135m` bars carry `is_recovered_historical=True` (or `tag != None`) and are strictly suppressed from Telegram alerts. |
| Missing `15m` or `45m` bars at exact `135m` close timestamp | Snapshot records `NULL` for missing timeframe columns and sets a quality flag instead of crashing alert dispatch or dataset logging. |
| Duplicate `135m` bar close event or repeated historical scan | `UNIQUE(symbol, contract_id, zone_id, bar_135m_time_utc)` prevents duplicate rows and duplicate Telegram deliveries. |
| Telegram API timeout or 429 rate limit | Durable SQLite outbox retries with configured backoff (`alert_retry_backoff_sec`) up to `alert_max_retries` and `alert_ttl_seconds`. |

---

## 7. Deferred Milestone 2 Roadmap (For Reference Only)

Once `bt7h_signal_events` accumulates sufficient live + historical samples:
1. Analyze multi-timeframe `Trend Magic`, `Volume`, `Case 1–4`, and `MFE/MAE` correlations to formalize Entry, Stop Loss, and Take Profit rules.
2. Implement dynamic contract sizing ensuring max SL risk `< 1%` of account equity per trade.
3. Integrate `16:50–18:00 EST` rollover entry blocking / flattening policy into `backend/app/engine/backtester.py`.
4. Run multi-instrument backtests (`MES` first, then parameterized expansion to `MNQ`, `MYM`, `MGC`).
