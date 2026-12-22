# Feature Specification: BT_7H Indicator, Live Custom Timeframes, 135m Revert Alerts & MTF Telemetry Dataset (Milestone 1)

> **Status:** `bt7h_v3` Smart-6 / Unified 1-Claim + 7-Symbol FX Onboarding (`Milestone 1`)
> **Scope:** Read-only market analysis, multi-timeframe chart visualization, background Telegram alerting, and structured research dataset collection for FUT (`MES`, `MNQ`, `MYM`, `MGC`) and FX (`6E`/`EU6`, `6B`/`BP6`, `6A`/`DA6`).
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

### 2.1 `BT_7H` Zone State Machine (`405m` HTF, `bt7h_v2` Causal & Zero-Repaint)

All `BT_7H` zone evaluations run strictly on **closed `405m` bars** ordered chronologically (`bar[0], bar[1], ...`), using a one-way forward state machine (`BT7H_CALCULATION_VERSION = "bt7h_v2"`) tracking **all active `HIGH` and `LOW` zones simultaneously** (`active_highs`, `active_lows` — stacked active zones are permitted) plus at most one in-progress `pending_zone`.

Let `mid_body(bar) = (bar.open + bar.close) / 2` and `is_green(bar) = bar.close >= bar.open` (bearish `Red` iff `bar.close < bar.open`).

On each closed `405m` bar `b`:
1. **Independent Invalidation of All Active Zones:**
   - Every active `LOW` zone with `b.close < zone.mid` transitions to `CLOSED` (`invalidated_at_close_utc = close_end(b)`, `closed_by_bar_time_utc = b.time`).
   - Every active `HIGH` zone with `b.close > zone.mid` transitions to `CLOSED` (`invalidated_at_close_utc = close_end(b)`, `closed_by_bar_time_utc = b.time`).
2. **`BT_7H_LOW` Creation & 50% Mid-Body Pending Rule (after Red anchor `anchor_red`):**
   - Immediate confirmation on following Green `g1` if `g1.close > mid_body(anchor_red)`: `bot = g1.open`, `top = g1.close`, `mid = (bot + top) / 2`, `bar1_time_utc = g1.time`, `bar2_time_utc = g1.time`.
   - If `g1.close <= mid_body(anchor_red)`: enter `pending-LOW` preserving `(anchor_mid_body = mid_body(anchor_red), first_bar_open = g1.open, first_bar_time_utc = g1.time)`.
   - While `pending-LOW`:
     - **Virtual gap check first:** if `b.open > anchor_mid_body`, confirm `BT_7H_LOW` with `bot = first_bar_open`, `top = b.open`, `bar1_time_utc = first_bar_time_utc`, `bar2_time_utc = b.time`; if `b.close < mid` on the same bar, immediately close (`CLOSED`). Does not open a fresh anchor on `b`.
     - Else if `is_green(b)` and `b.close > anchor_mid_body`: confirm `BT_7H_LOW` with `bot = first_bar_open`, `top = b.close`, `bar1_time_utc = first_bar_time_utc`, `bar2_time_utc = b.time`.
     - Else if `is_green(b)`: stay `pending-LOW` (`prev_close = b.close`).
     - Else (Red without upward gap): cancel `pending-LOW` and immediately evaluate `[prev_closed_bar (Green), b (Red)]` for `BT_7H_HIGH`.
3. **`BT_7H_HIGH` Creation & 50% Mid-Body Pending Rule (symmetric, after Green anchor `anchor_green`):**
   - Immediate confirmation on following Red `r1` if `r1.close < mid_body(anchor_green)`: `top = r1.open`, `bot = r1.close`, `mid = (bot + top) / 2`, `bar1_time_utc = r1.time`, `bar2_time_utc = r1.time`.
   - Otherwise enter `pending-HIGH`; resolve via downward virtual gap (`b.open < anchor_mid_body`, same-bar close check `b.close > mid`) or continuation Red (`b.close < anchor_mid_body`), or cancel on Green without downward gap and evaluate `[prev_closed_bar (Red), b (Green)]` for `BT_7H_LOW`.
4. **Chart Display Cap vs. Uncapped `135m` Scanners & Clean Cross-TF Overlay:**
   - Chart overlay (`bt7h_zones_to_overlay_boxes` + `AGENT_RULE_PRESETS.bt7h`) defaults to `show_closed = False`, projects `start_time = bar1_time_utc` with compact `8px` `BT7H_H` / `BT7H_L` badges (borderless purple `#a855f7` `0.2` fill + dashed `50%` midline, no `[Agent]`/`[Preview]`/`(inv)`/`(mit)` clutter), dynamically extends active zone right edges to the latest loaded or live-streamed candle (`applyLiveBarUpdate` -> `BacktestOverlayPrimitive`), keeps closed zones anchored at `end_time`, and exposes `Closed BT7H: Off/On` toggles in both `AgentPanel` and `ChartPane` header (`GET /api/agent/indicators?show_closed_bt7h=true` non-destructive override). When `max_active_per_side` and `reference_price` are provided, `_select_active_zones_for_side` prioritizes `containing` active zones (`bot <= reference_price <= top`) first, then outer-boundary `primary` zones (`top < reference_price` for `LOW`, `bot > reference_price` for `HIGH`), then strictly past-boundary `fallback` zones, so an active zone being tested intrabar never disappears when `reference_price` crosses `mid` while still inside `[bot, top]`.
   - Active indicators persist across timeframe-only switches (`405m -> 135m -> 45m -> 15m`) via `(root_symbol, contract_id, live_mode)` indicator binding scope (`PaneState.indicator_scope_key`, `buildIndicatorBindingScopeKey`) and auto-re-evaluate on the active pane timeframe, while symbol/contract/live-mode changes clear active indicators and captures clear on any `scope_key()` change.
   - Live `135m` scanner (`AlertService`) and historical dataset scan (`Bt7hDatasetService`) evaluate **all** strictly post-zone eligible reverse zones via `eligible_bt7h_zones_for_ltf_bar(zones, bar_open_utc=curr_135m.time, bar_close_utc=trigger_close_utc)` AND **all** freshly invalidated break zones via `eligible_bt7h_break_zones_for_ltf_bar(zones, prev_bar_close_utc=prev_close_utc, bar_open_utc=curr_135m.time, bar_close_utc=trigger_close_utc)` (`activated_at_close_utc <= bar_open_utc`, `invalidated_at_close_utc is not None`, `closed_by_bar_time_utc is not None`, `activated_at_close_utc < invalidated_at_close_utc`, and `invalidated_at_close_utc` equal to `prev_bar_close_utc` for `POST_BREAK` or `bar_close_utc` for `CLOSE_BREAK`, strictly disjoint from reverse eligibility and excluding gap-expired unverified zones where `closed_by_bar_time_utc is None`) without a 2-per-side cap, while `all_active_bt7h_zones_at` / `active_bt7h_zones_at` remain intact for point-in-time chart overlays. SQLite `bt7h_zone_alert_claims` tracks `(..., zone_id, claim_group)` (`REVERSE` vs `BREAK`) and `alert_outbox` scopes `strategy_version` as `f"{strategy_version}:{zone_id}"` (`REVERSE`) or `f"{strategy_version}:{zone_id}:break"` (`BREAK`), allowing each zone at most `1 REVERSE + 1 BREAK` Telegram alert without collision.

---

### 2.2 `135m` LTF Revert (`Case 1–4`) & Breakout (`Case 5–6`) Confirmation Cases

Every time a **`135m`** bar closes (`curr`, with prior contiguous closed `135m` bar `prev`), it is evaluated against:
1. Active post-zone `405m` `BT_7H` zones returned by `eligible_bt7h_zones_for_ltf_bar` (`activated_at_close_utc <= curr.time` and `curr_close_utc < invalidated_at_close_utc`) for **`CASE_1..CASE_4` (`REVERSE`: `LOW -> LONG`, `HIGH -> SHORT`)**, and
2. Freshly invalidated `405m` `BT_7H` zones returned by `eligible_bt7h_break_zones_for_ltf_bar` (`activated_at_close_utc <= curr.time`, `invalidated_at_close_utc is not None`, `closed_by_bar_time_utc is not None`, `activated < invalidated`, and `invalidated == prev_close_utc` or `invalidated == curr_close_utc`) for **`CASE_5_POST_BREAK` (`#1`, including across CME `17:00->18:00 ET` maintenance breaks) & `CASE_6_CLOSE_BREAK` (`#3` / `#2` on short `14:15–17:00 ET` bar) (`BREAK`: `LOW -> SHORT`, `HIGH -> LONG`)**.

All reverse cases `1–4` are **algebraically pairwise disjoint**, and Reverse vs. Break eligibility is **strictly disjoint** for every `(zone, bar_135m)`:

#### Against `BT_7H_LOW` (Bullish Revert off `mid`)
Let `opened_above_mid = (curr.open > mid) or (curr.open == mid and prev.close >= mid)` and `swept_from_above = opened_above_mid and curr.low <= mid`:
1. **`CASE_1_SUPER_REVERSE`**: `swept_from_above` **AND** `curr.close > mid` **AND** `curr.close > curr.open` (opens on/above `mid`, sweeps into/below `mid`, and closes bullish back above `mid`).
2. **`CASE_2_STRONG_REVERSE`**: `swept_from_above` **AND** `curr.close > mid` **AND** `curr.close <= curr.open` (opens on/above `mid`, sweeps into/below `mid`, and rejects back above `mid` with a bearish or doji body).
3. **`CASE_3_MEDIUM_REVERSE`**: `(prev.close < mid or curr.open < mid)` **AND** `not swept_from_above` **AND** `curr.close > mid` (reclaims `mid` from below via non-gap breached-side open, `curr.open == mid` after `prev.close < mid`, gap-up without touching `mid`, or gap-down open below `mid` closing back above `mid`).
4. **`CASE_4_WEAK_REVERSE`**: `prev.close < mid` **AND** `curr.open <= mid` **AND** `curr.close > curr.open` **AND** `curr.close <= mid` (prior `135m` bar closed below `mid`; current bar opens at/below `mid` and closes bullish without reclaiming above `mid`).

#### Against `BT_7H_HIGH` (Bearish Revert off `mid` — Exact Algebraic Mirror)
Let `opened_below_mid = (curr.open < mid) or (curr.open == mid and prev.close <= mid)` and `swept_from_below = opened_below_mid and curr.high >= mid`:
1. **`CASE_1_SUPER_REVERSE`**: `swept_from_below` **AND** `curr.close < mid` **AND** `curr.close < curr.open` (opens on/below `mid`, sweeps into/above `mid`, and closes bearish back below `mid`).
2. **`CASE_2_STRONG_REVERSE`**: `swept_from_below` **AND** `curr.close < mid` **AND** `curr.close >= curr.open` (opens on/below `mid`, sweeps into/above `mid`, and rejects back below `mid` with a bullish or doji body).
3. **`CASE_3_MEDIUM_REVERSE`**: `(prev.close > mid or curr.open > mid)` **AND** `not swept_from_below` **AND** `curr.close < mid` (reclaims `mid` from above via non-gap breached-side open, `curr.open == mid` after `prev.close > mid`, gap-down without touching `mid`, or gap-up open above `mid` closing back below `mid`).
4. **`CASE_4_WEAK_REVERSE`**: `prev.close > mid` **AND** `curr.open >= mid` **AND** `curr.close < curr.open` **AND** `curr.close >= mid` (prior `135m` bar closed above `mid`; current bar opens at/above `mid` and closes bearish without reclaiming below `mid`).

#### Complete Truth Table (`BT_7H_LOW`; `BT_7H_HIGH` is Exact Reflection `x -> 2*mid - x`, `low <-> high`)

| `prev.close` | `curr.open` | `swept_from_above` (`opened_above_mid and curr.low <= mid`) | `curr.close` vs `mid` & `curr.open` | Classification |
| :--- | :--- | :--- | :--- | :--- |
| Any | `> mid` | Yes (`curr.low <= mid`) | `close > mid` and `close > open` | `CASE_1_SUPER_REVERSE` |
| `>= mid` | `== mid` | Yes (`curr.low <= mid`) | `close > mid` (excludes `CASE_2` since `close > mid == open`) | `CASE_1_SUPER_REVERSE` |
| Any | `> mid` | Yes (`curr.low <= mid`) | `close > mid` and `close <= open` | `CASE_2_STRONG_REVERSE` |
| `< mid` | `< mid` | No (`opened_above_mid` is False) | `close > mid` | `CASE_3_MEDIUM_REVERSE` |
| `< mid` | `== mid` | No (`opened_above_mid` is False) | `close > mid` | `CASE_3_MEDIUM_REVERSE` |
| `< mid` | `> mid` | No (`curr.low > mid`) | `close > mid` | `CASE_3_MEDIUM_REVERSE` |
| `>= mid` | `< mid` (gap-down) | No (`opened_above_mid` is False) | `close > mid` | `CASE_3_MEDIUM_REVERSE` |
| `< mid` | `<= mid` | No (`opened_above_mid` is False) | `open < close <= mid` (reachable for `open < mid`) | `CASE_4_WEAK_REVERSE` |
| All other combinations | — | — | — | `None` |

#### Breakout Pullback Cases `5`–`6` (`classify_bt7h_135m_break_case`, With Zone-Proximity Filter)
- **Against `BT_7H_LOW` (Breakout `SHORT`, weak bullish pullback failing to reclaim `mid`):**
  - `prev.close < mid` **AND** `curr.open <= mid` **AND** `curr.close > curr.open` **AND** `(curr.close <= mid if POST_BREAK else curr.close < mid)` **AND** `curr.high >= zone.bot`.
- **Against `BT_7H_HIGH` (Breakout `LONG`, exact algebraic mirror):**
  - `prev.close > mid` **AND** `curr.open >= mid` **AND** `curr.close < curr.open` **AND** `(curr.close >= mid if POST_BREAK else curr.close > mid)` **AND** `curr.low <= zone.top`.
- Returns `"CASE_5_POST_BREAK"` (`🟣`, `prev_405m_close`) or `"CASE_6_CLOSE_BREAK"` (`⚡`, `same_405m_close`) with `(405m INVALIDATED)` and direction on Telegram line 2, and historical `compute_forward_excursions(..., direction=direction)` scores `+1/+3/+6` `MFE/MAE` using `SHORT` (`LOW` break) or `LONG` (`HIGH` break).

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
- **FR-3.1:** When a live `"135m"` bar closes (`is_closed = True`, `tag is None`, and `is_recovered_historical is False`), the backend `AlertService` shall evaluate `CASE_1` through `CASE_4` against active `405m` `BT_7H` zones and `CASE_5_POST_BREAK` / `CASE_6_CLOSE_BREAK` against freshly invalidated `405m` `BT_7H` zones independently of whether any browser tab or specific chart timeframe is open.
- **FR-3.2:** When the **first** `REVERSE` (`Case 1–4`) or **first** `BREAK` (`Case 5–6`) event occurs for a given `BT_7H` zone (`is_first_in_zone = True` within that `claim_group`), the system shall enqueue at most one Telegram notification per `(zone_id, claim_group)` (`1 REVERSE + 1 BREAK` max per zone) via the durable SQLite outbox. Subsequent events in the same `claim_group` on the same zone shall log to `bt7h_signal_events` without sending additional Telegram notifications.
- **FR-3.3:** The Telegram alert payload shall contain: symbol/contract (resolving `EU6 -> 6E`, `BP6 -> 6B`, `DA6 -> 6A` canonically), zone type (`BT_7H_LOW` or `BT_7H_HIGH`), zone bounds & `mid` (`50%`), `Case 1–4` classification (`CASE_4_WEAK_REVERSE` suppressed on FX `asset_class="FX"`), trigger timestamp (`America/New_York` and `Asia/Ho_Chi_Minh`), a concise **4-timeframe `Trend Magic (20, 5, 1.0)` status summary** covering `15m`, `45m`, `135m`, and `405m`, and non-blocking advisory **`405m Gate`** enrichment (`format_bt7h_telegram_message` emitting FUT spike/late/OK lines or FX `🟢 OK (Aligned TM405)` / `🔴 COUNTER-TM405 — Avoid`, with transient `gate_405m_closed_corrupted` scoping and `4096`-char fallback to the legacy message, plus active sample coverage in `Test TG`).

### 3.4 MTF Telemetry Dataset, Historical Scan & Export
- **FR-4.1:** Whenever a `Case 1–4` event is detected on a closed `135m` bar (both live and during historical scans), the system shall persist one record in SQLite (`bt7h_signal_events`, at most 1 event per `(symbol, contract_id, zone_id, bar_135m_time_utc)`).
- **FR-4.2:** Each `bt7h_signal_events` record shall capture synchronized closed-bar state as of `bar_135m_close_utc` across all four timeframes (`15m`, `45m`, `135m`, `405m`):
  - `Trend Magic (20, 5, 1.0)` value, direction (`BULL`/`BEAR`), distance in ticks (`close - tm_value`), bars since last TM flip, `CCI(20)`, and `ATR(5)`.
  - `Volume`, `Vol SMA(20)`, `vol_ratio` (`volume / vol_sma20`), and candle direction (`BULL`/`BEAR`).
  - Zone & trigger-candle context: `zone_bot`, `zone_mid`, `zone_top`, `zone_width_ticks`, `sweep_depth_ticks`, `wick_ratio`, `body_ratio`, `ny_session_bucket` (`ASIA`, `LONDON`, `NY_RTH`, `NY_PM`), `is_first_in_zone`, `telegram_sent`, and `is_live`.
- **FR-4.3:** The system shall provide a **historical backfill scan** command/endpoint that processes stored/backfilled bars for a contract to populate `bt7h_signal_events` (including forward `MFE`/`MAE` outcomes in ticks at `+1`, `+3`, and `+6` `135m` bars) **without** sending Telegram messages or writing `bt7h_zone_alert_claims` / `alert_outbox`:
  - **Same-group historical conflict (`REVERSE -> REVERSE` or `BREAK -> BREAK`):** preserves `observed_live`, `is_first_in_zone`, and `outbox_id` non-destructively (`F-05`) while refreshing `observed_historical = 1`, `case_type`, trigger OHLCV/MTF features, `quality_flags_json`, and `+1/+3/+6` `MFE/MAE`.
  - **Cross-group historical conflict (`REVERSE <-> BREAK`):** preserves `observed_live` and leaves `alert_outbox` / `bt7h_zone_alert_claims` audit rows intact while refreshing `case_type`, trigger OHLCV/MTF features, group-reconciled `quality_flags_json`, and `+1/+3/+6` `MFE/MAE`, and relinking `bt7h_signal_events.outbox_id` and `is_first_in_zone` strictly to `new_group`'s existing claim (or `NULL` / `0` if `new_group` has no claim for `event_id`) so a `BREAK` row never falsely reports `telegram_sent=True` from a `REVERSE` alert.
- **FR-4.5 (Cross-Group Live Reclassification):** When live evaluation reclassifies an existing `(zone_id, bar_135m_time_utc)` row across claim groups (`REVERSE <-> BREAK`), the live transaction expires any still-`PENDING` opposite-group `alert_outbox` row (`status = 'EXPIRED'`) so at most one active pending direction exists per `(zone_id, bar_135m_time_utc)`, refreshes trigger OHLCV and 4-TF MTF features, clears stale historical excursions (`observed_historical = 0`, `MFE/MAE = NULL`), and links `outbox_id` / `is_first_in_zone` to `new_group`'s claim outcome.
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
   - **Given** an `ACTIVE` `BT_7H_LOW` zone with `mid = 7028.5` (`activated_at_close_utc <= curr.time`) and background `AlertService` enabled,
   - **When** a post-zone closed `135m` bar satisfies `open > 7028.5`, `low <= 7028.5`, `close > 7028.5`, `close > open` (`CASE_1_SUPER_REVERSE`) while the user is viewing a `5m` chart (and never on the 3rd `135m` formation sub-candle where `bar_open_utc < activated_at_close_utc`),
   - **Then** `AlertService` enqueues 1 Telegram message containing the `Case 1` label and `15m/45m/135m/405m` `Trend Magic` summary, and writes 1 row to `bt7h_signal_events` with `is_first_in_zone=True, telegram_sent=True`.
   - **When** a later `135m` bar on the same zone triggers `CASE_3_MEDIUM_REVERSE` (e.g. `open < 7028.5` and `close > 7028.5`),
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
| Duplicate `135m` bar close event or repeated historical scan | `UNIQUE(provider, live_mode, contract_id, calculation_version, zone_id, bar_135m_time_utc)` prevents duplicate rows; same-group conflicts preserve `observed_live`, `is_first_in_zone`, and `outbox_id`, while cross-group conflicts (`REVERSE <-> BREAK`) expire still-`PENDING` opposite-group outbox rows on live reclassification and relink `outbox_id`/`is_first_in_zone` strictly to `new_group`'s claim (or `NULL`/`0`) on historical reclassification while leaving `alert_outbox` / `bt7h_zone_alert_claims` audit rows intact. |
| Telegram API timeout or 429 rate limit | Durable SQLite outbox retries with configured backoff (`alert_retry_backoff_sec`) up to `alert_max_retries` and `alert_ttl_seconds`. |

---

## 7. Research & ML Monitor v3 (`campaigns_by_asset` & `shadow_capture`)

- **Dual Frozen `bt7h_v3` Campaigns + Legacy Read-Only Baseline (`DR-005`, `DR-006`):** `camp_bt7h_v3_fut_2027q1` (`MES, MNQ, MYM, MGC`) and `camp_bt7h_v3_fx_2027q1` (`6E, 6B, 6A`) run with open-ended Clean OOS enrollment (`2027-01-01T00:00:00Z+`, `INSPECTED_OCT_DEC_2026` permanently excluded) alongside the preserved read-only legacy v2 campaign `camp_bt7h_oos_2027q1`.
- **Backward-Compatible Read-Only API (`GET /api/research/status`):** Retains top-level `campaign`, `policies`, and `evaluations` under legacy-first resolution while adding `campaigns_by_asset` (`fut`, `fx`, `legacy_v2`), causal `15m`/`native` root-scoped rollover counts (`COUNT(DISTINCT (root_symbol, old_contract_id, new_contract_id))`), and allowlisted `heartbeat.shadow_capture` telemetry read from `<warehouse>/ops/shadow_capture_state.json` and the latest daily sync receipt after closing the `read_only=True` DuckDB handle.
- **Scoped Monitor Drawer (`ResearchPanel.tsx`):** Exposes an **Asset Scope Switcher (`FUT v3 (4)` | `FX v3 (3)` | `Legacy v2`)** defaulting to `fut` when present (gracefully falling back to top-level payload on legacy responses), binds Sections 2, 3, and 4 strictly to the selected cohort with an explicit missing-cohort badge when absent, and displays **Last Shadow Capture** (`status`, `lifecycle_mode`, `post_restore_dispatch_armed`, degraded-root count badge, and separate `last_successful_capture_utc` vs `last_attempt_utc`) inside Section 1 with zero raw timers (`SLOP-002`) and hardcoded `auto_mutate_strategy: false`.

---

## 8. Deferred Milestone 2 Roadmap (For Reference Only)

Once `bt7h_signal_events` accumulates sufficient live + historical samples:
1. Analyze multi-timeframe `Trend Magic`, `Volume`, `Case 1–4`, and `MFE/MAE` correlations to formalize Entry, Stop Loss, and Take Profit rules.
2. Implement dynamic contract sizing ensuring max SL risk `< 1%` of account equity per trade.
3. Integrate `16:50–18:00 EST` rollover entry blocking / flattening policy into `backend/app/engine/backtester.py`.
4. Run multi-instrument backtests (`MES` first, then parameterized expansion to `MNQ`, `MYM`, `MGC`).
