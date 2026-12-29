# System Statecharts (`topstep-chart-app`)

> Critical state machines requiring explicit transitions, invariants, and verification before shipping.

---

## 1. SignalR Market Feed & Reconnect Recovery (`F03`, Phase 2)

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED: Startup (non-blocking R03)
    DISCONNECTED --> RECOVERING: Auth JWT valid & SignalR connected
    RECOVERING --> LIVE: "Buffer ticks + REST backfill [watermark-2, now] + rebuild indicators OK"
    RECOVERING --> DEGRADED: Backfill timeout or unresolved gap
    DEGRADED --> RECOVERING: Retry recovery window succeeds
    LIVE --> DISCONNECTED: Socket drop / heartbeat timeout / contract rollover
    DEGRADED --> DISCONNECTED: Socket drop
    LIVE --> RECOVERING: JWT refreshed / reconnect triggered
    LIVE --> DISCONNECTED: "GatewayMarketDataReplaced / GatewayLogout / type==7 / MarketDataSessionReplaced=4"
    DISCONNECTED --> PAUSED: "Replaced > 3 retries, 429 > 300s, BV-01 uncertain, or BV-02 unverified teardown"
    PAUSED --> DISCONNECTED: "POST /api/feed/resume (eligible pause + cooldown expired)"
```

**Invariants**:
- **Unified 4-Phase MarketHub Classification & Replacement Policy (`DR-001`, `OD-001`)**: `handshake_frames[1:]`, pre-connect ACK, tracked `type==3` (`SubscribeContractQuotes`/`SubscribeContractTrades` where `MarketDataSessionReplaced=4` triggers `market_data_replaced` and other non-null non-success results raise `ConnectionError`), and steady-state recv share one classifier. `GatewayMarketDataReplaced` backs off for `1..signalr_replaced_max_retries` (`3`) and resets only after `>= signalr_healthy_reset_sec` (`60s`) connected with `>= 1` valid tracked tick; retry `4` enters `market_data_replaced_paused` until `POST /api/feed/resume` (`_lifecycle_tx_lock -> _hub_lifecycle_lock -> auth._lock`).
- **Single-Flight Auth (`DR-005`) & REST `401` Single-Retry (`DR-006`)**: `TopstepAuthService.recover_session()` owns one `_in_flight_reauth_task` per `_auth_epoch` with `asyncio.shield` for waiters, digest/epoch-fenced `invalidate_token()` (never flipping `_reauth_allowed` `False -> True`), and preemption by `disconnect()`/`login()`. `TopstepRestClient._run_under_deadline` grants 1 separate `auth_recovery_used` retry on HTTP `401` independent of `upstream_max_retries` inside a single `upstream_total_timeout_sec` deadline.
- **BV-01 Conservative Restart Admission**: `hub_restriction_state` (`PRAGMA synchronous=FULL` + `BEGIN IMMEDIATE ... COMMIT`) commits `PENDING` pre-dial, `CLEAN(0, 0)` on handshake, `HOLD(ceil_remaining, paused)` on HTTP `429` (`Retry-After`), and `HOLD(0, False)` on conclusive non-429 pre-handshake failure. Restart replays full `HOLD` `duration_sec` on the new monotonic clock; missing/corrupt/`PENDING`/invalid rows on an existing DB or failed commits enter `_provider_restriction_uncertain=True` (fail-closed `429`).
- **BV-02 + FCA-01/FCA-02 Single Transport Ownership & Retiring Generation**: Pre-connect `allocate()` admits at most 1 owner (`max_open_transports <= 1`). `_close_transport` verifies terminal `State.CLOSED` (`is_closing()` alone is insufficient; aborts + `0.25s` wait on timeout/error) and finalizes `transport_teardown_unresolved` before synchronously emitting `SignalRTeardownEvent`. `SignalRTeardownEvent(S)` runs before `if self._stopping: return` iff `S > 0 and S == owner and S == retiring and S > last_final`; `SignalRDisconnectedEvent(S)` (`S > 0`) runs at most once per owner (`S == owner and retiring is None`); `stop()` marks `retiring = owner` (never fabricating on idle); synthetic `session_id == 0` events are isolated to the 5 legacy types when `owner is None and last_final == 0 and not unverified`.
- Live Telegram Strategy Scanner emits actionable alerts per-contract via `is_contract_live_alerts_enabled(cid)` (`c_state.state == "LIVE"` while aggregate `feed_state` is not `DISCONNECTED`/`RECOVERING` and not `_recovery_overflowed`), so healthy `LIVE` contracts alert independently even when another contract is `DEGRADED`.
- Signals detected while reconciling `RECOVERING` history are tagged `RECOVERED_HISTORICAL` and suppressed from live Telegram alerts.
- **Bounded Gap Restore & `bisect_left` Cache Filtering**: `_restore_persisted_gap_buckets` skips stale non-`COMPLETE` coverage older than `max(7d, initial_backfill_bars * tf_sec)` and caps restored buckets at `_MAX_RESTORED_GAP_BUCKETS = 10_080` per `(cid, tf)`, while `_load_authoritative_cached_bars` filters `1m` unhealed gaps via O(N log M) `bisect_left` and large `_find_missing_open_buckets` spans (> 500 buckets) offload via `asyncio.to_thread`.
- **Contiguous `PROVIDER_GAP`, Atomic Batch Paired-Repair Commit, `DR-005` Disjoint HTF Batching & Two-Tier Non-Blocking Zero-Trade `1m` Gaps (`TP-20261222-01` Candidate R8)**: `_recover_single_timeframe_rest` writes contiguous `PROVIDER_GAP` intervals only on missing bucket runs and heals clean complement spans to `COMPLETE` (`heal_existing=True`). **Tier 1 (Ancient `>15m`, `_RECENT_1M_GAP_BLOCK_WINDOW_SEC = 900`)** remains eligible for Parquet deletion (`delete_bars_in_ranges`), journal/startup-fence retirement, `R6-4` `affected_intervals`, `CORRUPTED -> PROVIDER_GAP` HTF repair, and `BarAggregator.reconcile_from_1m_bars(..., excused_1m_gap_spans=...)`. **Tier 2 (Verified Recent Interior `1m` Gaps, non-destructive only)** qualifies a contiguous missing `1m` run `[s, e)` with `e > closed_1m_end - 900` ONLY after 2 independent clean REST passes (`>= 15.0s` monotonic separation, surviving normal single-contract watchdog retries while invalidating immediately on global takeover, overflow, REST/recovery exceptions, adverse `truncated`/`provider_gap`/discards, or `> 900s` TTL / `64`-entry cap), with whole-run left/right witness proof (including `60s` open-session left-witness padding and CME Globex `has_open_session_in_range` boundary check), `<= 300s` per run, and `<= 420s` coalesced aggregate over persisted `cov_1m` + confirmed + candidate spans within `(closed_1m_end - 900, closed_1m_end]`. Watermark advancement under active Tier 2 / overflow lineage uses continuous lock-held `SqliteStore.upsert_watermark(..., commit_guard_cm=...)` with strict lock order `sqlite._lock -> c_state.interior_lineage_lock` (rolling back on SQL error; overflow origins and all 3 latch resets acquire only `interior_lineage_lock`, bump `interior_lineage_epoch`, and clear both maps). Tier 2 never deletes local Parquet bytes, excludes disputed cached `1m` bars before `BarAggregator` while keeping Tier 2 out of `excused_1m_gap_spans` (so forming HTF buckets emit `0` closed events and `0` live alerts on ordinary watchdog/tick close and route through `_handle_discarded_incomplete_bars`), and splits `htf_open_1m_verified_strict` (Tier 1 only, sole gate for `_retire_open_bucket_versioned`) from `htf_open_1m_ordinary_eligible` (barrier-free ordinary open-HTF progression only, blocking `clear_floor_htf` under Tier 2). In `_recover_higher_timeframes_from_1m`, `DR-005` batches gap recording via `record_provider_gaps_batch` (preserving exact serial `skip_if_source_complete_key` full-span coverage and `skip_if_complete` target subtraction predicates in one `BEGIN IMMEDIATE` tx and returning `mutated_gap_spans`), fences disjoint `clean_htf_spans` under one `fence_seq` via `begin_paired_repair_spans` paired with one batched Parquet upsert and one `commit_paired_repair(..., extra_complete_spans=clean_htf_spans)` (leaving unrelated middle intervals untouched), and batches gap-only Parquet deletion via `filter_provider_gap_only_spans` + revalidated `_delete_htf_ranges`. Ancient `CORRUPTED`/`TRUNCATED`, trailing `<15m` `1m` gaps, and unconfirmed recent `1m` gaps remain blocking (`DEGRADED`). When `commit_paired_repair` commits `extra_gap_spans` / `extra_complete_spans`, `_commit_paired_repair_spans_sync` replaces all `repair_in_progress` spans and writes `coverage_intervals` + `coverage_fence_log` in a single atomic `BEGIN IMMEDIATE ... COMMIT` transaction under `quality_thread_lock` and `self._lock` (rolling back completely on stale fence or guard failure so concurrent readers never observe partial `repair_in_progress`).
- **Active Forming `1d` Session Normalization**: `rest_client._paginate_bars_loop`, `live_feed_service._validate_rest_bars`, and `history_service._validate_and_quarantine` normalize unclosed CME Globex `1d` bars inside `[open_start, open_end)` (stamped at trade-date `00:00 UTC`) to `open_start` (`is_closed=False`), while out-of-session future bars and unaligned historical closed `1d` bars still quarantine.
- **`HTTP 429` Circuit-Breaker & Shared Cooldown**: On `UpstreamHTTPError(status_code=429)` during contract recovery or scanner `15m` bootstrap, `_run_recovery` sets `_rate_limit_cooldown_until_mono = mono + rate_limit_cooldown_sec` (default `60s`), marks current and remaining contracts `DEGRADED`, and short-circuits immediately; `run_watchdog_tick` and automated recovery launch paths (`_start_recovery_task`, `_handle_stale_local_buckets`) suppress retries until cooldown expires.
- **L1 `GatewayQuote` Filtering, Skew Guard & Stale-Bucket Suppression (`signalr_hub.py`, `live_feed_service.py`)**: TopstepX `GatewayQuote` frames carrying valid finite positive `bestBid`/`bestAsk` without a trade price are ignored silently without `missing_price` quarantine. In `_ingest_live_tick_sync` and `_process_live_tick`, when live `GatewayTrade` ticks arrived within `_ACTIVE_TRADE_WINDOW_SEC = 120`, `GatewayQuote` frames in `[open_1m.time + 60, open_1m.time + 65)` (`_QUOTE_ROLLOVER_GRACE_SEC = 5`) do not prematurely roll over `open_1m`, and late `GatewayQuote` ticks hitting `stale_local_buckets` never trigger `_handle_stale_local_buckets` or `DEGRADED`.
- **Header Scanner & Telegram Controls (`TopToolbar.tsx`, `App.tsx`)**: Displays `Scanner: OFF` / `LIVE (X/Y)` / `DEGRADED (X/Y)` with per-symbol tooltip, `Scanner On`/`Off` (`POST /api/alerts/scanner` + `/api/status` refresh), and `Test TG` (`POST /api/alerts/test`) with non-timer inline feedback (`SLOP-002`-compliant).
- **Packet 2A — Ordered Close & Durable-Persist Outward Hold (`bar_aggregator.py`, `live_feed_service.py`, `context_service.py`)**:
  - Unified raw-clock close deadline: `session_calendar.bucket_bounds(b.time, tf, root_symbol=eff_root)[1] + late_tick_grace_sec` (default `2s`; `0s` preserves rollback semantics).
  - Bounded `_pending_future_bars` (max depth `6` per stream) absorbs positive clock skew (`<= +300s`) without prematurely closing an active grace bar; due bars finalize in strictly ascending `bar.time` order.
  - `_pending_close_ack` + `_held_successor_open` hold `B_next(open)` outward emission until `B_prev(closed)` completes durable Parquet + SQLite persistence (`LTF persist -> HTF signal -> release held opens`); persist failure or queue overflow marks all unacked batch bars `CORRUPTED` in SQLite, latches `_storage_unhealthy`, and triggers recovery while `context_service` fails closed.
- **Packet 2B — Cross-Channel `(boot_id, status_seq)` Health, Per-Contract Scoped Recovery & Dirty-Startup Fence (`live_feed_service.py`, `sqlite_store.py`, `parquet_store.py`, `wsClient.ts`, `agentStore.ts`, `ChartPane.tsx`)**:
  - Single status snapshot schema shared by `GET /api/status` and WS `feed_status`: `(boot_id, status_seq, hub_connected, global_recovery_active, feed_state, contracts[cid])`. Frontend merges restart-safely (resetting sequence tracking on `boot_id` change, enforcing an initial/reconnect complete-snapshot barrier, discarding stale REST snapshots, and preserving `F08` replay isolation).
  - Two-layer recovery routing (`global_recovery_active` vs per-contract `c_state.recovery_queue` + `local_overflowed`, with `per_contract_recovery_enabled` rollback toggle): per-contract persist workers carry `(expected_global_gen, expected_contract_gen)` and coordinate `write_owner_mode ∈ {"LIVE", "DRAINING_OLD", "RECOVERY_OWNED"}` with `active_writers[(g, c)]` and a `5.0s` bounded drain-before-takeover fence. Global cutover enforces a `2.0s` / `3`-pass drain budget and a `5.0s` per-contract readiness timeout (`can_release_live_owner`: pure historical REST gaps keep `DEGRADED` + `LIVE`, while any overflow, leftover tick, timeout, corruption/journal barrier, or storage fault isolates to `DEGRADED` + `RECOVERY_OWNED`), publishing status transitions and routing pending/queued ticks with `_replayed_tick_tfs` through `_transfer_global_tick_to_contract_queue` in a single zero-await block before clearing `_global_recovery_active` (with `except Exception` preserving tick transfer and `CancelledError` keeping `_pending_by_contract` intact).
  - Dirty-startup fencing (`r4 → r9`, `DR-007`): write-ahead `data/close_intent_journal.json` (`version: 2`, normalizing carried legacy `v1` entries to unique `entry_seq >= 1` and valid `kind`, bumping `_journal_mutation_epoch`) + `data/clean_shutdown.marker` seed `startup_pending_fences` on unclean restart (including `dirty_startup_horizon_verify` when `not marker_valid` and `wm_end >= expected_horizon` lacks `COMPLETE` coverage); `_refresh_dirty_startup_active` scopes `_dirty_startup_active` strictly to tracked `(contract_id, live_mode)` pairs in `_contracts` (while `_journal_unreadable` stays globally fail-closed) without deleting historical SQLite `startup_pending_fences` or `CORRUPTED` rows for retired/inactive contracts so per-request R04 checks in `context_service.py` and contract reactivation continue failing closed; recovery overflow deduplicates per `(global_gen, contract_gen, episode_id, tf, b_start)` with a `512`-bucket unresolved cap, pre-arms/persists sync `unknown_floor` fences with `1s -> 2s -> 5s` backoff retry, enforces strict `(topstepx, sim, MES/MNQ/MYM)` `1d` alignment + persistent cross-page conflict quarantine, captures immutable pre-verification open-bucket snapshots (`entry_seq`, `(id, fence_seq)`, `startup_fence_ids`) retired strictly in `journal -> CORRUPTED -> startup_pending_fences` order, and protects active paired repairs via `_active_repair_lock` while bounding abandoned `repair_in_progress` reclaim and historical `1d` `repair_reason='quarantine'` repair to `2` spans per pass (`abandoned_repair_reclaimed` + `1d` `quarantine`, preserving `MGC`/`live_mode=True` fail-closed) and committing authoritative historical (`m_e <= eff_now - 900`, `tf in {"1m", "1d"}`, non-empty, non-truncated, non-`provider_gap`, `quarantined_count == 0`) zero-trade sub-spans as `PROVIDER_GAP` via `extra_gap_spans` while keeping empty/truncated/`provider_gap`/quarantined/recent sub-spans strictly `CORRUPTED`. For empty historical `1d` spans (`1 <= missing_buckets <= 7`, `b_end <= eff_now - 900`, non-truncated, zero `raw_bars`/issues — allowing `provider_gap=True` on empty open-session target REST responses), `_repair_abandoned_span_via_rest` runs one generation-fenced `+-7d` neighbor-liveness probe (requiring `not probe_res.truncated`, `not probe_res.provider_gap`, and zero `probe_issues`) and commits `PROVIDER_GAP` (purging stale local Parquet bars inside `dataset_quality_lock`) only when the probe validates cleanly with `>= 1` closed `1d` bar outside `[span_s, span_e)` and `0` inside, otherwise failing closed as `CORRUPTED` (and for `tf == "1d"`, aborting paired repair to preserve `CORRUPTED` whenever `page_res.truncated` is `True`). When a `1d` `CORRUPTED` span overlaps `1m` coverage (`span_s >= covered_start_1m`) and `_repair_abandoned_span_from_source` returns `False` (e.g., due to a `1m` `PROVIDER_GAP`), `_run_bounded_abandoned_repairs_for_contract` re-checks `_ensure_generation` and falls back to `_repair_abandoned_span_via_rest` strictly over remaining `CORRUPTED` sub-spans (preserving any `COMPLETE` days already healed from source), while non-`1d` HTFs remain source-only. For open-session `1d` spans (`has_open_session_in_range`), `_repair_abandoned_span_via_rest` pads REST `end_ts` and `_validate_rest_bars` `interval_end` to `max(span_e, min(eff_now, span_e + 4 * 3600))` so queries cross UTC midnight (`00:00Z`) to retrieve TopstepX's trading-date `1d` bar while keeping `closed_bars` (`span_s <= b.time < span_e`) and closed breaks unpadded (`span_e`).
  - **`15m`-Derived Intraday HTF Dirty-Startup Barrier Recovery (`TP-20261223-01` Candidate R7, zero schema change)**: Single scanner-independent cache-only recovery stage `_heal_fenced_15m_aligned_htfs_for_contract` (invoked once per contract per pass in both scoped `_run_contract_recovery_impl` and global `_run_recovery`) heals closed intraday `15m`-aligned HTFs (`_INTRADAY_15M_DERIVED_HTFS = ("45m", "1h", "135m", "4h", "405m")`, excluding `1d`) from authoritative `COMPLETE` `15m` bars (`<= 1` `15m` Parquet read per fenced contract/pass, `0` on healthy contracts, `0` REST calls, `<= 8` buckets/pass). Enforces strict lock order `quality_thread_lock(target)` (`L1`) -> `sqlite._lock` (`L2`) -> single `coord._lock` (`L3`, `hold_scoped_stamp_lock` covering `15m` + target with target-only `exclude_self_in_flight`) -> `_journal_io_lock` (`L4`, leaf) continuously through `conn.commit()`, minting immutable `TargetRepairReceipt`s bound to `applicable_journal_seqs` & `applicable_fence_ids` (`W10A`/`W10B`/`W10C`). Enforces `R7-G1` (`W11`/`E7-03`: receipt-union coverage verified directly against exact normalized `valid_spans` subtracted inside `remove_startup_pending_fence_intervals`, with `forbid_corrupted_overlap` checking `CORRUPTED`/`TRUNCATED` on subtracted subranges), `R7-G2` (`E7-04`: connected-component direct `close_intent` units `> 8` buckets or crossing closed horizon are hard-deferred with overlapping SQLite subranges excluded from fence-only worklist before any write), strict-lane `derived_15m_barrier_repair` -> `abandoned_derived_15m_barrier_repair` isolation (`DR-003`), and continuous `_journal_io_lock` `commit_guard_cm` + `allowed_unknown_floor_bounds` + `require_unknown_floor_horizon_proof` across both Step G, `_bootstrap_scanner_15m_history`, and legacy `clear_floor_htf` (`DR-004`/`W9`).
  - **Authoritative `1d` REST Barrier Recovery & FX UTC-Midnight Alignment (`TP-20261224-01`, zero schema change)**: Dedicated scanner-independent stage `_heal_fenced_1d_via_rest_for_contract` (invoked once per contract per pass in scoped & global recovery after `_heal_fenced_15m_aligned_htfs_for_contract`, keeping `1d` excluded from `15m` resampling) resolves finite `1d` `startup_pending_fences` (`omitted_tail`, `journal_close_intent`, `partial_parquet`) and direct `1d` `close_intent` journal entries via authoritative `1d` REST (`pad_open_1d_rest_end_ts`, `_UTC_MIDNIGHT_ELIGIBLE_ROOTS = {"MES", "MNQ", "MYM", "6E", "6B", "6A"}`, keeping `MGC` and `live_mode=True` strictly fail-closed) bounded to `_MAX_1D_BARRIER_REPAIRS_PER_PASS = 2` attempts/pass (`0` REST calls on healthy contracts). Reuses Rule B paired repair, single `coord._lock` + `_journal_io_lock` commit guard, cancellation-safe uninterruptible drain, `TargetRepairReceipt`, `R7-G1`/`R7-G2` connected-component hard-defer & abandoned-repair exclusion, per-piece 64-day sliding window + round-robin anti-starvation cursors, and HTTP `429` circuit-breaker short-circuiting.
  - **Early-Close `1d` Session-Anchored Padding, Fail-Closed `ShutdownAuthorityReceipt` & Scoped Post-Expiry Cap (`TP-20261229-01` Candidate v6, `DR-002` deferred, zero SQLite deletion)**: `pad_open_1d_rest_end_ts` anchors open `1d` REST `end_ts` to `max(span_e + 4h, ((last_closed_close_utc - 1) // 86400 + 1) * 86400 + 3600)` (clamped to `max(span_e, min(eff_now, target_end))`) when an intersecting CME Globex session closed at or before `span_e`, crossing `00:00Z` across all 9 early-close holidays (EST/EDT + `MGC`) while keeping non-session-close open-day ends (e.g. `02:00Z`) at `+4h` (`DR-001`). Canonical 5-segment TopstepX grammar (`parse_canonical_topstepx_contract`, `contract_terminal_horizon_utc`, `is_contract_definitely_expired` in `instruments.py`) backs active-only (`matched.get("activeContract") is True`) staged front authority committed/invalidated strictly under `_hub_lifecycle_lock` at both scanner commit points and cleared on mode change, scanner disable, auth disconnect/logout, and `start()`. `LiveFeedService.stop()` captures a local snapshot, clears mutable authority, guards all child-await `CancelledError` suppressions via `_await_cancelled_child` (`current.cancelling() > 0` re-raises parent cancellation, `IG-01`/`V6-05`), and publishes an immutable frozen `ShutdownAuthorityReceipt(boot_id, stop_seq, stop_completed, fronts)` only after full clean teardown (cleared on `BaseException`, `discard_shutdown_authority_receipt()`, and `finalize_clean_shutdown_marker()` `finally`). FastAPI `main.py` lifespan gates `clean_shutdown.marker` finalization on **both** `live_stop_completed` (with late-timeout callback discard) and `drain_res.status == "QUIESCED_CLEAN"`; `_is_stream_provably_retired` excludes only untracked, unjournaled TopstepX contracts strictly older than the committed active front for the same `(live_mode, canonical_root)` without deleting SQLite fences (`DR-004`). Dirty startup caps only `omitted_tail` at `min(expected_horizon, terminal_utc)` for untracked, unjournaled, definitely expired TopstepX contracts while preserving pre-terminal historical deficits (`DR-NEW-001`). `DR-002` (watchdog cooldown deferral) is explicitly deferred untouched.

---

## 2. Durable Telegram Alert Outbox (`F07`, Phase 2)

```mermaid
stateDiagram-v2
    [*] --> PENDING: "Transactional INSERT (unique strategy+version+mode+contract+tf+bar+dir)"
    PENDING --> DELIVERED: Telegram send HTTP 200 before expires_at
    PENDING --> PENDING: "Transient failure & now < expires_at (backoff retry)"
    PENDING --> EXPIRED: "now >= expires_at (staleness TTL elapsed)"
    PENDING --> FAILED: Max retry limit exhausted or permanent 4xx error
    DELIVERED --> [*]
    EXPIRED --> [*]
    FAILED --> [*]
```

**Invariants**:
- Duplicate alert triggers on the same unique tuple hit SQLite `UNIQUE` constraint and no-op cleanly across restarts.
- Stale intraday signals (`now >= expires_at`) transition to `EXPIRED` and are never delivered late.

---

## 3. Isolated Backtest Job Worker (`R02`, Phase 5)

```mermaid
stateDiagram-v2
    [*] --> QUEUED: "POST /api/backtest passes bounds & queue depth <= 3 (202 Accepted)"
    QUEUED --> RUNNING: ProcessPoolExecutor(max_workers=1) acquires worker
    QUEUED --> CANCELLED: "DELETE /api/backtest/{job_id}"
    RUNNING --> COMPLETED: Deterministic result serialized within timeout & payload cap
    RUNNING --> CANCELLED: "DELETE /api/backtest/{job_id} terminates worker & respawns"
    RUNNING --> TIMED_OUT: Wall-clock timeout exceeded (kill process tree & respawn)
    RUNNING --> FAILED: Worker crash or invalid strategy runtime error
    COMPLETED --> [*]
    CANCELLED --> [*]
    TIMED_OUT --> [*]
    FAILED --> [*]
```

**Invariants**:
- FastAPI event loop and SignalR heartbeats are never blocked by backtest CPU execution.

---

## 4. S-L-P Task Delivery & Codex Room Review Gate (`G0–G5`)

```mermaid
stateDiagram-v2
    [*] --> INTAKE_G0: Coordinator writes self-contained Task Packet
    INTAKE_G0 --> BRIEF_GATE_G05: Run brief_gate.py (write-once readiness.json)
    BRIEF_GATE_G05 --> BLOCKED_BRIEF: Missing anchor, overlapping scope, or excluded model
    BRIEF_GATE_G05 --> ACTIVE_PEER_G1: Dispatch Peer via swarm(workspace="share", gemini-helium-high)
    ACTIVE_PEER_G1 --> DEBATE: "Peer posts REOPEN_REQUEST / DEPENDENCY_REQUEST"
    DEBATE --> ACTIVE_PEER_G1: Coordinator sends REJECT_WITH_RATIONALE
    DEBATE --> NEEDS_REPLAN: Coordinator accepts amendment (Packet Version + 1)
    NEEDS_REPLAN --> BRIEF_GATE_G05: Re-validate amended packet within replan budget
    NEEDS_REPLAN --> PAUSED_BUDGET: "max_auto_replans (1) or USD budget exhausted"
    ACTIVE_PEER_G1 --> BLOCKED_INFRA: 0-token startup or runtime crash (circuit-breaker bounded)
    ACTIVE_PEER_G1 --> BLOCKED_AUTH: Missing credentials or auth failure
    ACTIVE_PEER_G1 --> VERIFY_G3: "Peer posts CANDIDATE_READY (plus RED->GREEN proof if bugfix)"
    VERIFY_G3 --> ACTIVE_PEER_G1: "build_verifier.py (frozen-src) FAILED (within candidate cap)"
    VERIFY_G3 --> PAUSED_BUDGET: "Candidate cap (3/version or 6/root) or USD budget exhausted"
    VERIFY_G3 --> REVIEW_G4: "build_verifier.py (frozen-src) VERIFIED on exact candidate SHA"
    REVIEW_G4 --> BLOCKED_INFRA: Primary + canary-qualified fallback reviewers unavailable/quota-exhausted
    REVIEW_G4 --> ACTIVE_PEER_G1: Independent Reviewer Pass 1 or Pass 2 finds OPEN blocking issue (within G4 caps)
    REVIEW_G4 --> NEEDS_REPLAN: "max_g4_rounds_per_packet_version (3) or failed-candidate cap reached"
    REVIEW_G4 --> PAUSED_BUDGET: "max_g4_rounds_per_root_task (6), USD budget, or max_total_candidates (6) reached"
    REVIEW_G4 --> BLOCKED: "Duplicate same-SHA re-roll or max_g4_invocations_per_candidate_sha (2) exceeded"
    REVIEW_G4 --> ACCEPT_G5: Both passes PASSED (or blocking findings REFUTED_WITH_EVIDENCE)
    ACCEPT_G5 --> BLOCKED: "Ledger halted (PAUSED_BUDGET/ESCALATE_TO_HUMAN/BLOCKED*), G4 skipped, or attempts/ exceeds cap"
    ACCEPT_G5 --> VERIFIED: "receipt.py (write-once) exits 0 and transitions ledger.json -> VERIFIED"
    PAUSED_BUDGET --> ACTIVE_PEER_G1: "Structured split replan (max 1 human-approved cap increase per root task)"
    PAUSED_BUDGET --> ESCALATE_TO_HUMAN: "2nd human-approved cap increase requested on root task"
    NEEDS_REPLAN --> ESCALATE_TO_HUMAN: "2nd human-approved cap increase requested on root task"
    BLOCKED_BRIEF --> [*]
    BLOCKED_INFRA --> [*]
    BLOCKED_AUTH --> [*]
    PAUSED_BUDGET --> [*]
    ESCALATE_TO_HUMAN --> [*]
    VERIFIED --> [*]
```

**Invariants (`G4 ↔ ledger.json ↔ G5` Hard Round Caps)**:
- **Structured Packet Split & Cap Escalation (`H5`)**: Any reached root cap (total candidates `max_total_candidates_per_root_task`, effective G4 rounds `max_g4_rounds_per_root_task` including tracker/attempt union, committed or rejected-reservation USD budget pause, or wall-clock cap) or explicit ceiling override (`max_total_candidates` / `max_g4_rounds`) forces a structured packet split (`from_task_id -> to_task_id` recorded in `split_replan_history`, with validated non-ancestor `split_children` excluding `from_task_id`/ancestors and including `to_task_id`). Any human-approved raise of ceilings, wall-clock, or USD budget consumes the single allowed `human_cap_increases_used` (`= 1`) per root task; any second cap-increase request transitions `ledger.json` to terminal `ESCALATE_TO_HUMAN`, preserving `ESCALATE_TO_HUMAN` across all G4 reclaim/outcome/abort paths and blocking dispatch (`check_dispatch`), replan (`record_replan`), peer/gate outcomes (`record_peer_outcome`, `record_gate_outcome`), G4 (`codex_room_review.py`), and G5 (`receipt.py`).
- `codex_room_review.py` enforces `max_g4_rounds_per_root_task = 6`, `max_g4_rounds_per_packet_version = 3`, and `max_g4_invocations_per_candidate_sha = 2` via canonical `g4-tracker.json` (bound to `Root Task ID`, unioned across child/sibling runs, failing closed on corrupt trackers) + `attempts/` + `ledger.json` (`spent + reserved` preflight budget guard, `in_flight`/`active_g4_reservations` carrying `pid`, `process_create_time`, and whole-attempt `hard_deadline_utc`, and `packet_version`/packet-epoch checks) before creating `out_dir`/`.review-attempt.lock`/`.dispatch-started.json`/`frozen/` or spawning any reviewer CLI. `_preflight_g4_caps`, `reclaim_stale_g4_reservations`, and `record_replan` acquire locks in global DAG order via `collect_sorted_g4_lock_paths` (sorted root + child/sibling tracker locks before `_ledger_lock(ledger_path)`).
- **Scope Freeze & Deferred Backlog (`H2`, Round 2+)**: Round 1 (`g4_rounds_in_packet == 0` / no `G4_*` round event since `REPLAN_APPLIED` and no explicit `--scope-freeze-base-sha`) keeps all H1-verified blocking findings `OPEN` (`scope_freeze_applied = false`). On Round 2+ within the same `packet_version` (prior distinct G4 candidate `prev_sha`, or explicit `--scope-freeze-base-sha`), after H1 reproduction verification, verified blocking findings outside `git diff -U0 <prev_sha>..<candidate_sha>` are deferred to `DEFERRED_BACKLOG` (`blocking = false`, `deferred_reason = "outside_round2_fix_diff"`) and atomically persisted (`tempfile` + `os.replace`, deduplicated, never inside `frozen_tree`) to `backlog-findings.json` (allowing `review_gate_status = "PASSED"` when `blocking_open_count == 0`), **except** `critical` `SEC-001`/`SEC-002` findings and regressions/unfixed findings matching prior rounds in the same `packet_version`, which always remain `OPEN`. `receipt.py` (`G5`) fails closed (`BLOCKED`) on any `DEFERRED_BACKLOG` finding unless `scope_freeze_applied == true`, `scope_freeze_base_sha` is valid 40-hex `!= candidate_sha`, `blocking == false`, the finding is not `critical` `SEC-001`/`SEC-002`, and `ledger.json` (when supplied) confirms Round 2+ (`g4_rounds_in_packet >= 2` and a distinct prior G4 round SHA in the current `packet_version`).
- During execution, `_run_subprocess_with_watchdog` writes `.active-pass-<pass_name>.pid.json` right after `spawn_managed_process` (unlinking on exit) and streams stdout/stderr line-by-line with `flush()` to `pass*.raw.jsonl` and `pass*.stderr.log` (`SR-01`), preserving incurred token usage across hard kills. On both `dead_pid` and `hard_timeout` (after `terminate_matching_process_tree`), `reclaim_stale_g4_reservations` runs `_cleanup_active_reviewer_children` to verify/kill live matching children in `.active-pass-*.pid.json` (failing closed if unverified/unkillable) and `_materialize_tracker_legacy_counts` to snapshot legacy `completed_rounds`/`packet_rounds` before Stage-A/B/C mutations (`G4_RESERVATION_RECLAIMED` across `PRE_DISPATCH` `.reclaimed.json` + SHA-invocation refund, `CONSOLIDATED`, and `PARTIAL_PASS_INTERRUPTED`/`DISPATCHED_INTERRUPTED` with idempotent raw-log billing, `pass{1,2}.corrupt.json` quarantine, `BLOCKED_INFRA` synthesis, standalone pass blocker preservation in `_has_prior_blocking_review`, and auto-resume within per-SHA cap).
- `_finalize_and_exit` / `_record_g4_outcome` (`SR-02`) fence `reservation_id` + epoch/SHA/state (`_is_matching_ledger_reservation`) across tracker and ledger under `_ledger_lock` before calling `_write_once_outputs`, failing closed as `STALE_RESERVATION` (`exit 2`, zero outputs written, zero round increments, idempotent raw-log billing + `G4_STALE_RESERVATION_IGNORED` preserved when ledger exists) on missing/reclaimed reservations, epoch/SHA mismatches, corrupt tracker without proving ledger, or missing configured `ledger_path`. Each pass writes `<pass_name>.provenance.json` immediately on clean validation. `codex app-server` `account/rateLimits/read` probes the 5-hour window (`fallback_on_5h_window_exhausted`, default `primary_window_exhausted_percent = 90.0`, `3.0s`/`6.0s` timeouts) before `codex exec`, bills non-reused `pass{1,2}*.raw.jsonl` logs, and exits `2` on `PAUSED_BUDGET` or `STALE_RESERVATION`.
- `record_replan` resets `g4_rounds_in_packet = 0` while keeping `g4_rounds_total` monotonic across replans, and fails closed (`exit 2`) if any reservation remains in flight or any non-dry-run `.review-attempt.lock` remains without `consolidated-review.json` or a `PRE_DISPATCH` `.reclaimed.json`.
- `receipt.py` (`G5`) evaluates canonical/child/sibling `g4-tracker.json` (failing closed on corrupt trackers), `attempts/`, and `ledger.json` atomically under `_ledger_lock` and refuses `VERIFIED` (`BLOCKED`, `exit 2`) if halted, skipped, or over root/per-packet/per-SHA caps.

---

## 5. `/ws/market` Client Admission & Authoritative Subscription (`F01, F03, R06`)

```mermaid
stateDiagram-v2
    [*] --> HANDSHAKE: Upgrade /ws/market
    HANDSHAKE --> REJECTED_1008: "validate_ws_handshake fails (Host, Origin, or session cookie)"
    HANDSHAKE --> REJECTED_1013: "len(_clients) >= ws_max_clients (per-process under --workers 1): accept() -> immediate close(1013)"
    HANDSHAKE --> CONNECTED: "register(defer_sender_start=True) -> accept() -> start_sender() -> feed_status"
    HANDSHAKE --> DISCONNECTED: "accept() raises -> finally unregister() releases slot"
    CONNECTED --> PENDING_ADMISSION: "subscribe: check_can_subscribe() passes (no subscription mutation)"
    PENDING_ADMISSION --> SUBSCRIBED: "subscribe_ws_contract(broadcast_status=False) OK & session live -> subscribe() -> subscribed -> emit_status_snapshot()"
    PENDING_ADMISSION --> ERROR: "Validation or subscribe_ws_contract raises -> selective rollback -> redacted error frame"
    PENDING_ADMISSION --> DISCONNECTED: "Client closed or session expired mid-await -> unregister(1008) & sync_ws_contracts()"
    SUBSCRIBED --> CONNECTED: Ready for next message or bar_update stream
    ERROR --> CONNECTED: Connection stays open (non-fatal)
    CONNECTED --> DISCONNECTED: "WebSocketDisconnect / session invalid / slow-consumer 4008 -> unregister() & sync_ws_contracts()"
    REJECTED_1008 --> [*]
    REJECTED_1013 --> [*]
    DISCONNECTED --> [*]
```

**Invariants**:
- Unauthenticated or foreign-`Origin`/`Host` probes always fail `validate_ws_handshake` with `1008` (HTTP `403` pre-`accept()`) **before** `ws_max_clients` slot reservation (`1013`), so probes never consume capacity (`F01`, `NC-13`).
- `ws_max_clients` (default `32`, bounded `1..256`) is enforced atomically per-process (valid under single-worker `--workers 1` `F03`) before allocating `_CoalescingClientQueue` or `ws-sender-*` tasks; authenticated `(N+1)`th connections hitting `WsCapacityExceededError` complete `accept() -> immediate close(1013)` with zero queue/task allocation so real RFC 6455 clients receive close frame `1013` instead of HTTP `403`. `defer_sender_start=True` ensures accepted clients never receive `ws-sender-*` frames before `accept()` completes, and `try / finally` releases the slot if `accept()` fails.
- `subscribe` never mutates `session.subscriptions` or emits `{"type": "subscribed"}` until `subscribe_ws_contract(..., broadcast_status=False)` succeeds; `"subscribed"` confirms local + hub contract registration and always precedes the post-subscribe `"feed_status"` snapshot, while upstream SignalR connection health is conveyed via `"feed_status"` (`NC-12`).
- Any `BaseException` during `subscribe_ws_contract` rolls back only newly added `_ws_contracts` / `_contracts` / pending tick / aggregator state while preserving pre-existing shared or `_explicit_contracts` entries.

---

## 6. Frontend Workspace, Layout Store & `F06` Chart Pane Lifecycle (`F01, F06, SLOP-002`, Phase 3)

```mermaid
stateDiagram-v2
    [*] --> AUTH_CHECK: "Bootstrap GET /api/auth/session"
    AUTH_CHECK --> LOGIN_GATE: "401 / unauthenticated (clearCsrfToken + layoutStore.reset)"
    AUTH_CHECK --> HYDRATED: "Session valid & GET /api/layouts + GET /api/chart-settings load defaults/persisted preferences"
    LOGIN_GATE --> HYDRATED: "POST /api/auth/login OK -> hydrateLayouts + WS connect"
    HYDRATED --> DRAFT_DIRTY: "setTemplate(1..8) / applyFxThreePanePreset / setPaneSymbol / setPaneTimeframe / toggleSync"
    DRAFT_DIRTY --> SAVING: "Save / Save As / Rename / Set Default (guards sessionEpoch + draftRevision)"
    HYDRATED --> SAVING: "Set Default / Delete named layout"
    SAVING --> HYDRATED: "HTTP 2xx matching sessionEpoch & clean/matching draftRevision"
    SAVING --> DRAFT_DIRTY: "409 / transient error OR newer draftRevision edited in flight"
    SAVING --> LOGIN_GATE: "401/403 on matching sessionEpoch -> invalidateSessionLocally()"
    HYDRATED --> LOGIN_GATE: "Logout or WS 1008/session_expired -> abort all controllers + reset()"
    DRAFT_DIRTY --> LOGIN_GATE: "Logout or session invalidation -> abort all controllers + reset()"
```

**Invariants**:
- **Zustand Layout CRUD Isolation (`layoutStore.ts`)**: Mutations serialize under `saving`, track `sessionEpoch` + `draftRevision` + `AbortController`, preserve newer dirty drafts if edited while a save/rename is in flight, promote oldest remaining layout (`created_at_utc ASC, id ASC`) when deleting an active default if `listLayouts()` refresh hits a non-auth error, and invoke `onAuthError` fail-closed on matching `sessionEpoch` `401`/`403`. `applyFxThreePanePreset()` atomically mutates only the active in-memory draft to `"3-cols"` (`6E / 6B / 6A` on `"135m"`, `sync_config.symbol = false`, preserving active pane `live_mode`, `dirty = true`, `draftRevision += 1`), keeping saved `layout-4-future` (`MES/MNQ/MYM/MGC`) untouched until explicitly saved.
- **Isolated Contract Resolution & Retry (`App.tsx`)**: Mode fetches are tracked per `AbortController` (removed immediately on abort and in `.finally()`). `retryGenerationRef` (`retryUnresolvedContracts`) stays isolated from `layoutResolveGenerationRef` unless `cancelRetry` is set, and aborted mixed batches immediately re-dispatch still-needed modes even when already listed in `unresolvedModesRef`.
- **Stale Response Guard (`F06`, `ChartPane.tsx` + `fetchGuard.ts`)**: Rapid symbol/timeframe/template/mode changes abort prior `fetchBars` calls and increment monotonic `requestGeneration` per pane so stale responses never mutate canvas series or `barsRef`.
- **Loop-Free 5-Channel Sync (`syncController.ts` + `ChartPane.tsx`)**: Synchronous `activeCrosshairSource`/`activeRangeSource`/`activeTimeSource` guards pair with per-pane atomic `activeProgrammaticOpRef` (`viewportOpRevRef`) + `requestAnimationFrame` settle (`SLOP-002`-compliant, zero `setTimeout`/`setInterval` inside `frontend/src/chart/`) so Lightweight Charts v5 async next-frame `subscribeVisibleTimeRangeChange` callbacks never bounce back to the source pane, leak stale ranges to `AgentStore`, or cross-trigger `Date range` from `Time` centering.
- **Cross-Timeframe Viewport Preservation (`timeframeViewport.ts` + `ChartPane.tsx`)**: Same-scope timeframe switches (`HTF <-> LTF`, excluding Replay exits) capture `pendingRestoreRef` (`PENDING_RESTORE_TTL_MS = 30_000`, retained across empty/rapid `F06` switches and cleared on retry exhaustion), auto-expand `Auto` lookback (`+2d` pad, per-TF clamped) in `transientExpandedLookbackRef` across ACK/`resync_required`/`didOverflow`/retries, project integral candle bounds via shared-axis `timeToIndex(t, false)` -> `timeToIndex(t, true)` -> `fitContent()` with fractional `rightEdgeOffsetBars` preserved, surface two-sided coverage notes (`cap_reached`, `lookback_limit`, `history_unavailable`), and allow pre-draw bubble `wheel` / `window mousemove` (`cursor` pan/scale) to supersede queued `ApplyRange` with candle-anchored `user_focus` while keeping `broadcastOnSettle` intact across overtaking overlay mutations.

---

## 7. Interactive Drawings, Unified CommandService & Mid-Drag Concurrency (Phase 4)

### 7.1 `drawingStore` Scope State Machine

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED: "New scope (symbol, contractId, paneId)"
    UNINITIALIZED --> LOADING: "loadScope() on target ready, resyncNonce, or wsClient.onConnectionState('connected')"
    UNINITIALIZED --> READY: "wsClient.onDrawingsUpdate arrives first"
    LOADING --> READY: "GET 200 (preserves newer local scopeRevision)"
    LOADING --> LOGIN_GATE: "401/403 on matching sessionEpoch -> onAuthError"
    READY --> MUTATING: "Serialized queue executes command (mutationEpoch += 1)"
    MUTATING --> READY: "HTTP 200 or aborted expectedDrawingRevision mismatch"
    MUTATING --> CONFLICT_RESYNC: "HTTP 409 revision_conflict"
    CONFLICT_RESYNC --> READY: "Re-fetch GET /api/drawings/{symbol} syncs scopeRevision"
    CONFLICT_RESYNC --> LOGIN_GATE: "Re-fetch 401/403 on matching sessionEpoch"
    MUTATING --> LOGIN_GATE: "401/403 on matching sessionEpoch -> onAuthError"
    READY --> UNINITIALIZED: "reset() on Logout / session invalidation (sessionEpoch += 1)"
```

### 7.2 `ChartPane` Pointer, Draft & Drag Concurrency State Machine

```mermaid
stateDiagram-v2
    [*] --> IDLE: "ChartPane mounted with DrawingsOverlayPrimitive attached"
    IDLE --> DRAFT_PLACING: "Tool != cursor & pointerdown inside plot bounds"
    DRAFT_PLACING --> DRAFT_PLACING: "Tool == path: subsequent single click appends vertex (p0..p63)"
    DRAFT_PLACING --> IDLE: "2nd click, drag >= 5px, or Path dblclick/Enter/right-click -> createDrawing"
    DRAFT_PLACING --> IDLE: "Escape / tool switch / scope change / pointercancel"
    IDLE --> DRAG_PENDING_DEADZONE: "Tool == cursor & hitTestAt != null inside plot bounds"
    DRAG_PENDING_DEADZONE --> IDLE: "pointerup < 5px jitter -> pure selection (no updateDrawing)"
    DRAG_PENDING_DEADZONE --> DRAGGING: "pointermove >= 5px deadzone"
    DRAGGING --> COMMITTING: "pointerup with valid epoch, revision & changed anchors"
    DRAGGING --> CANCELLED_SYNC: "Escape / Delete / Clear / Undo / Redo / WS revision change / scope change"
    DRAG_PENDING_DEADZONE --> CANCELLED_SYNC: "Escape / Delete / Clear / WS revision change / pointercancel"
    COMMITTING --> IDLE: "updateDrawing queued with expectedDrawingRevision"
    CANCELLED_SYNC --> IDLE: "Restore handleScroll/handleScale & revert preview"
```

**Invariants**:
- **Per-Scope Serialized Queue & `mutationEpoch` (`drawingStore.ts`)**: `createDrawing`, `updateDrawing`, `deleteDrawing`, `clearScopeDrawings`, `undoScope`, and `redoScope` synchronously increment `mutationEpoch` before awaiting the per-scope promise queue (`deleteDrawing` and `clearScopeDrawings` also clear `selectedByScope` synchronously). `updateDrawing(..., { expectedDrawingRevision })` re-checks the drawing's live revision inside the queue before setting `mutating: true` or issuing `POST`.
- **Synchronous Mid-Drag Guard (`ChartPane.tsx`)**: Active drags capture `startMutationEpoch` and `originalDrawing.revision` on `pointerdown`. `useDrawingStore.subscribe` immediately aborts the drag, restores `handleScroll`/`handleScale`, and reverts the overlay preview if `activeTool !== "cursor"`, selection is lost, `mutationEpoch` advances, or `liveDrawing.revision` changes; `handlePointerUp` enforces the same guard plus `anchorsEqual(...)`. `rectangle` exposes 4 interactive corner resize handles (`start`, `end`, `corner_start_x_end_y`, `corner_end_x_start_y`) via `getDrawingHandleAnchors` + `applyDrawingHandleDrag` while keeping the persisted canonical 2-anchor `(start, end)` coordinate schema unchanged.
- **Plot-Area Axis Isolation (`ChartPane.tsx` + `DrawingsOverlayPrimitive.ts` + `geometry.ts`)**: Canvas rendering and `hitTestAt` clip strictly to `[0, plotWidth) x [0, plotHeight)` derived from `timeScale().width()` / `timeScale().height()`, leaving Right Price Scale and Bottom Time Scale native interactions unobstructed.
- **Selected-Object Floating Toolbar, Context Menu & Draggable Tabbed Settings (`DrawingObjectToolbar.tsx` + `DrawingContextMenu.tsx` + `DrawingSettingsDialog.tsx` + `AnchoredPortalPopover.tsx`)**: Selecting a visible drawing in `cursor` mode mounts the draggable floating object toolbar; right-clicking a drawing or pressing `•••` opens the context popup (`Template`, `Visual order`, `Object list` with hidden-object recovery, `Clone`, `Lock`/`Unlock`, `Hide`/`Show`, `Remove`, `Settings...`). Double-clicking a drawing in `cursor` mode opens a viewport-fixed draggable (`createPortal`) `DrawingSettingsDialog` (`Inputs`/`Style`/`Visibility` for `long_position`/`short_position`; `Style`/`Text`/`Coordinates`/`Visibility` for `trendline`, `ray`, `hline`, `vline`, `rectangle`, `path`) with transparent-background 100%-opaque canvas labels (`drawStyledText` + `measureStyledTextBox`) and `withTextGapClip` `clip("evenodd")` line-gap cutouts across `rectangle` (borders + `middleLine`), `hline`, `vline`, `trendline`, `ray`, and `path`. All toolbar/settings color pickers and `Template ▾` menus render via `AnchoredPortalPopover` (`createPortal(..., document.body)` at `position: fixed; z-index: 1200` with viewport clamping/vertical flip, capture-phase `window` `pointerdown`/`mousedown` outside-click auto-close, and capture-phase `Escape` dismissal that stops propagation so parent dialogs stay open). `DrawingToolbar` places `VL` (`vline`) directly below `HL` and `Path` (`path`) after `Rect`, while temporarily hiding `OB`/`FVG` tool buttons. Locked drawings (`metadata.locked === true`) can be selected and edited via toolbar/dialog but cannot be dragged, and hidden drawings (`metadata.hidden === true`) are excluded from canvas rendering and `hitTestAt`.
- **Empty-Chart Context Menu, Object Tree, Custom Interval Bar, Auto Fit Toggle & Persistent Draggable Chart Settings (`routes_chart_settings.py` + `chartSettingsStore.ts` + `ChartContextMenu.tsx` + `ChartSettingsDialog.tsx` + `AnchoredPortalPopover.tsx`)**: Pane headers show `5m`, `15m`, `45m`, `135m`, `405m`, `D` plus custom intervals (`chartSettingsStore.customTimeframes`) via the portaled `+` `AnchoredPortalPopover` (`parseCustomInterval`) and backend Globex resampling, plus a Lookback depth control (`history_lookback_days`: `1..180 | null` via `Enter`/`Blur` commit, `Escape` revert, immediate `Auto` reset, and per-TF clamping `1m <= 14d`, `5m <= 45d`, `>= 15m <= 180d` in both `resolveEffectiveLookbackDays` and `GET /api/bars`). Right-clicking empty canvas in `cursor` mode (`hitTestAt == null`) opens `ChartContextMenu` (`Reset chart view` / `Alt+R`, `Copy price`, `Lock vertical cursor line by time` anchoring `VerticalCursorLockPrimitive` at the right-clicked bar timestamp with `CrosshairMode.Normal` always active and `Crosshair` layout sync propagation, `Object tree...`, `Remove N drawings`, `Remove N indicators`, `Hide/Show marks on bars`, `Settings...`). Bottom-right Price Scale `A` button toggles `autoScale`. `ChartSettingsDialog` renders in a viewport-fixed draggable portal (`z-index: 1000`) with color pickers and `Template ▾` portaled via `AnchoredPortalPopover` (`z-index: 1200`), and `LayoutPicker` closes on capture-phase `window` `pointerdown`/`mousedown` and `Escape`; `chartSettingsStore` hydrates from `/api/chart-settings` on auth bootstrap, persists Chart Settings, custom intervals, `crosshairMagnetLocked`, `hideBarMarks`, `historyLookbackDays`, and Chart Setting Templates to SQLite (`user_preferences` + `chart_setting_templates`, zero `localStorage` per `SEC-002`, zero order actions per `SEC-001`, zero raw timers per `SLOP-002`), and resets locally on Logout without deleting SQLite state. Similarly, applied Agent indicators persist in SQLite `agent_indicators` across server restarts.
- **Named Drawing Templates (`/api/drawings/templates`) & Modifier Keys (`Shift` / `Ctrl`)**: Named style/metadata templates persist in SQLite `drawing_templates` (session + CSRF guarded, zero `localStorage`) and are accessible via `⊞`, `Template ▸`, and Settings `Template ▾`. Holding `Shift` constrains `trendline`, `ray`, and `path` segment placement/handle-resizing to `0°`, `±45°`, or `±90°`; holding `Ctrl` temporarily inverts Magnet Mode (`magnetEnabled !== ctrlKey`) with live `Mag` toolbar state feedback.

---

## 8. Bar Replay & Backtest UI Lifecycle (`F08`, `ARCH-004`, `SLOP-002`, Phase 5)

### 8.1 Bar Replay Store & Checkpoint Engine (`replayStore.ts` + `replayEngine.ts`)

```mermaid
stateDiagram-v2
    [*] --> IDLE: "Replay bar closed or exited"
    IDLE --> PANEL_OPEN: "togglePanel() -> ReplayControlBar visible"
    PANEL_OPEN --> PICK_START_ARMED: "armPickStart() -> awaiting chart bar click"
    PICK_START_ARMED --> PAUSED: "startReplayAtTime/Bar() initializes checkpoints & cursor"
    PANEL_OPEN --> PAUSED: "Start at loaded bar index directly"
    PICK_START_ARMED --> PANEL_OPEN: "cancelPickStart()"
    PAUSED --> PLAYING: "play() starts interval in replayStore (0.5x..10x)"
    PLAYING --> PAUSED: "pause() or cursor reaches final loaded bar"
    PAUSED --> PAUSED: "stepForward() / stepBack() (checkpoint rewind <= 25 bars)"
    PAUSED --> PAUSED: "openPaperTrade() / flattenPaperTrade() logs ReplayAction"
    PLAYING --> PLAYING: "stepForward() updates open position & realized PnL"
    PLAYING --> IDLE: "exitReplay() / reset() clears playback timer"
    PAUSED --> IDLE: "exitReplay() / reset()"
```

### 8.2 Backtest Panel & Polling Store (`backtestStore.ts` + `BacktestPanel.tsx`)

```mermaid
stateDiagram-v2
    [*] --> IDLE: "BacktestPanel closed"
    IDLE --> LOADING_STRATEGIES: "togglePanel() opens drawer -> GET /api/backtest/strategies"
    LOADING_STRATEGIES --> READY: "Strategies & job list loaded"
    LOADING_STRATEGIES --> LOGIN_GATE: "401/403 on matching sessionEpoch -> onAuthError"
    READY --> SUBMITTING: "runBacktest() -> POST /api/backtest (202 Accepted)"
    SUBMITTING --> POLLING: "job_id received -> schedule 500ms poll timer"
    SUBMITTING --> READY: "Validation/queue-full error stored or request aborted"
    POLLING --> POLLING: "QUEUED or RUNNING -> reschedule poll while sessionEpoch unchanged"
    POLLING --> COMPLETED: "Job reaches COMPLETED -> populate markers, trade_lines, zones, indicators"
    POLLING --> TERMINAL_ERROR: "Job reaches CANCELLED / TIMED_OUT / FAILED / 404"
    POLLING --> CANCELLED: "cancelActiveJob() -> DELETE /api/backtest/{job_id}"
    TERMINAL_ERROR --> READY: "clearResult() or selectJob()"
    COMPLETED --> READY: "toggleOverlayFlag() or submit next run"
    POLLING --> IDLE: "reset() on Logout aborts AbortControllers & clears poll timer"
```

**Invariants**:
- **Timer Layer Isolation (`SLOP-002`)**: All `setInterval` / `setTimeout` scheduling for Bar Replay playback and Backtest polling lives strictly inside `frontend/src/replay/replayStore.ts` and `frontend/src/backtest/backtestStore.ts`; `frontend/src/chart/` and `frontend/src/drawings/` contain zero raw timers.
- **No Future Leakage in Bar Replay (`F08`)**: `ChartPane.tsx` filters bars, drawings, and Backtest overlays (`zones`, `markers`, `trade_lines`, `indicators`) against `replayCursorTime` (`detected_at_time <= replayCursorTime` and `time <= replayCursorTime`) whenever replay is active.
- **Read-Only Paper Orders (`SEC-001`)**: Replay Long/Short Market/SL/TP simulation executes 100% locally in `replayEngine.ts` with deterministic checkpoint rewind (`CHECKPOINT_INTERVAL = 25`), never calling `/api/Order/*` or `/api/Position/*`.

---

## 9. Chart Agent Context, MCP Bridge & Indicator Gate (`R01`, `F08`, Phase 6)

### §9.3 Backend Indicator Gate, Tier-2 OS Sandbox & MCP Transport (`routes_agent.py`, `server.py`)

```mermaid
stateDiagram-v2
    [*] --> UNVALIDATED: "Candidate RuleSpec JSON (Tier 1) or custom Python (Tier 2)"
    UNVALIDATED --> VALIDATED: "validate_indicator passes schema/AST & records spec_digest"
    UNVALIDATED --> UNVALIDATED: "Validation error (valid=false; spec_digest not recorded)"
    VALIDATED --> PREVIEWED: "run_indicator_preview passes causal bars, quality & Tier-2 gate -> preview_token"
    VALIDATED --> VALIDATED: "Tier 2 disabled (403) / runtime missing (503) / timeout (504) / F08 violation"
    PREVIEWED --> ONE_OFF_COMMITTED: "apply_indicator (mode='one_off_draw') -> CommandService OCC batch"
    PREVIEWED --> APPLIED: "apply_indicator (mode='live_indicator' / Tier 2) -> active pane + WS broadcast"
    PREVIEWED --> VALIDATED: "Pane scope changed or spec modified post-preview (409 indicator_workflow_order)"
    APPLIED --> REMOVED: "remove_indicator or pane scope reset -> WS agent_indicators_update"
    ONE_OFF_COMMITTED --> [*]
    REMOVED --> [*]
```

**Invariants**:
- **Mandatory Gate Ordering (`R01`, §7.4) & Cross-TF Indicator Binding**: `apply_indicator` (`POST /api/agent/indicators/apply` or MCP `apply_indicator`) requires prior `validate_indicator` (`POST /api/agent/indicators/validate`) AND `run_indicator_preview` (`POST /api/agent/indicators/preview`) on the exact `(pane_scope_key, spec_digest)` (and matching `preview_token` when supplied); modifying the spec or switching pane symbol/contract/timeframe/mode invalidates the preview (`409 indicator_workflow_order`). Once applied, active indicators bind to `(root_symbol, contract_id, live_mode)` (`PaneState.indicator_scope_key`, `buildIndicatorBindingScopeKey`) so timeframe-only switches retain active indicators in memory/SQLite and re-evaluate them dynamically on the new timeframe (`GET /api/agent/indicators`, including optional non-destructive `?show_closed_bt7h` override), while symbol/contract/live-mode changes clear active indicators and `ws.captures` still clear on any `scope_key()` change.
- **Tier 1 Rule Spec Presets (`backend/app/engine/indicators.py`) & `agent_indicators` Persistence**: Default Agent indicator execution uses declarative `RuleSpec` (`spec_version: "1.0"`) supporting 10 presets (`fvg` / FVG, `order_block` / Order Block, `liquidity_sweep` / Liquidity Sweep, `ema` / EMA, `session_vwap` / Session VWAP with `18:00 America/New_York` Globex reset, `session_breaks` / Session Breaks, `trend_magic` / Trend Magic defaulting to TopstepX `use_typical_price: true` and unconditional Kivanç Özbilgiç ratchet `reset_on_flip: false` with opt-in `reset_on_flip: true`, tail-regime color, per-point `LineData.color`, and `disconnect_on_flip` 2-series `WhitespaceData` separation, `rsi` / RSI, `ema_crossover` / EMA Crossover, and `price_threshold` / Price Threshold), causal `extension_policy`, automatic custom-interval Parquet resampling, SQLite `agent_indicators` durability across backend restarts, and explicit `repaint_allowed=True` opt-in for `confirmation_timing="intrabar"`.
- **Fail-Closed Tier-2 OS Container Sandbox (`R01`, `R02`)**: `AGENT_CUSTOM_CODE_ENABLED` defaults to `false` (`403 sandbox_disabled`); AST inspection validates syntax/signature only and is never a security boundary. Missing `docker`/`podman` runtime fails closed (`503 sandbox_unavailable`) with zero local `python` fallback. Active container runs serialize behind `asyncio.Semaphore(1)`, strip all broker/auth secrets from host `env`, enforce `--network=none --read-only --cap-drop=ALL --security-opt=no-new-privileges --user 65534:65534 --memory=256m --cpus=0.5 --pids-limit=32` with zero host mounts, and kill the process tree + `rm -f <container_name>` on timeout, output cap overflow, or cancellation.
- **Authenticated `/api/agent/*` Surface (`backend/app/api/routes_agent.py`)**: Guarded by `AGENT_ENABLED=true` (`503` when `false`) plus `require_session`/`require_csrf`: `GET/PUT /api/agent/context`, `POST /api/agent/capture`, `GET /api/agent/objects`, `POST /api/agent/objects/undo`, `POST /api/agent/objects/redo`, `GET /api/agent/indicators`, `POST /api/agent/indicators/validate`, `POST /api/agent/indicators/preview`, `POST /api/agent/indicators/apply`, `DELETE /api/agent/indicators/{indicator_id}`, `GET /api/agent/mcp/tools`, `POST /api/agent/mcp/call`, and `POST /api/agent/mcp`. Chart object mutations (`create`/`update`/`delete`) enter via MCP tools (`create_chart_objects`, `update_chart_objects`, `delete_chart_objects` -> `ChartContextService` -> `CommandService`), `/api/agent/mcp/call` or `/api/agent/mcp`, or UI `/api/drawings/{symbol}` — there is no `POST /api/agent/objects` route.
- **MCP Bridge (`McpLocalBridge`) vs `--standalone` (`backend/app/mcp/server.py`)**: FastAPI lifespan (`--workers 1`) starts `McpLocalBridge` bound strictly to `127.0.0.1:0` (`SEC-003`) and writes `<DATA_DIR>/agent_mcp_bridge.json` with a per-process random `auth_token` (`hmac.compare_digest`). `python -m app.mcp.server [--data-dir <path>]` proxies JSON-RPC 2.0 over that loopback bridge to share live browser/WS context and fails closed (`-32002`) when the bridge is offline; `--standalone` runs an isolated `SqliteStore`/`ParquetStore`/`ChartContextService` on `--data-dir` without live UI/WS sync.
- **Epoch-Bound Reader Admission & 4-Exit Publication Fence (`DR-004`, `context_service.py`)**: `_require_no_startup_pending_fences` double-reads `(journal_mutation_epoch, has_intent)` around `SqliteStore.has_startup_pending_fences` (with at most 1 bounded retry on epoch drift), binds `admission_epoch` into single-flight keys (`sf_key`) for both forming (`list_indicators`) and dedicated MTF (`get_mtf_table`) paths, propagates `producer_epoch` to every coalesced waiter, and validates `_verify_publication_fence(..., producer_epoch)` immediately before returning at all 4 exits (forming, dedicated MTF, `run_indicator_preview`, and `apply_indicator`), failing closed (`422 DataQualityError`) on any storage-health or epoch mismatch.
- **No Future Leakage in Replay (`F08`)**: When `playback_mode == "replay"`, `replay_cursor_time` is mandatory and `get_bars` (including pre-resample `resample_from` filtering and mid-bucket `1m` straddling reconstruction), `list_chart_objects`, `get_selected_objects`, `create/update/delete_chart_objects`, `capture_chart`, and `run_indicator_preview` / `apply_indicator` enforce strict `<= effective_cursor` causality. Live/post-cursor captures and post-cursor drawing mutations are rejected or suppressed.

---

### §9.4 Frontend Agent Store & Context Bridge Lifecycle (`frontend/src/agent/agentStore.ts`)

```mermaid
stateDiagram-v2
    [*] --> IDLE: "reset() / unauthenticated"
    IDLE --> CONTEXT_SYNCED: "scheduleContextSync() 150ms debounce or syncContextNow() -> PUT /api/agent/context"
    CONTEXT_SYNCED --> CONTEXT_SYNCED: "applyWsContextUpdate() when !hasPendingLocalDirty and msg.context_revision >= contextRevision"
    CONTEXT_SYNCED --> DRAFT_VALIDATED: "validateDraft() -> POST /api/agent/indicators/validate"
    DRAFT_VALIDATED --> DRAFT_VALIDATED: "Draft edited -> invalidates validatedDraftFingerprint"
    DRAFT_VALIDATED --> PREVIEW_READY: "ensureContextSyncedForAction() + runPreview() -> POST /api/agent/indicators/preview"
    PREVIEW_READY --> DRAFT_VALIDATED: "Pane scopeKey changed, replay cursor invalidated custom preview, or 409 indicator_workflow_order"
    PREVIEW_READY --> CONTEXT_SYNCED: "applyCurrentIndicator() -> live_indicator / custom_code or one_off_draw OCC + loadScope()"
    CONTEXT_SYNCED --> IDLE: "reset() / 401 or 403 (except sandbox_disabled) -> abort controllers, clear timer, bump sessionEpoch"
```

**Invariants**:
- **Echo-Free Bidirectional Sync & Foreign Scope Guard**: `scheduleContextSync` canonicalizes `visible_time_range` (`[946_684_800, 4_102_444_800]`, integer `from <= to`), enforces `playback_mode === "replay"` iff `replay_cursor_time !== null`, serializes `PUT /api/agent/context` via `drainContextSyncQueue` with JSON fingerprint deduplication, drops stale WS `agent_context_update` frames while `pendingContextRequest !== null || localDirtyGeneration > syncedGeneration`, and marks `foreignWsScopePanes` when remote WS scope mismatches local rendered scope (blocking `loadPaneIndicators`, `runPreview`, `applyCurrentIndicator`, and `undoAgentScope`/`redoAgentScope` until local `PUT /api/agent/context` commits cleanly).
- **Fail-Closed Action Preflight & Replay Capture Guard**: `ensureContextSyncedForAction` blocks `runPreview`, `applyCurrentIndicator`, `undoAgentScope`, `redoAgentScope`, and `capturePaneSnapshot` if pending context sync fails; `capturePaneSnapshot` (`POST /api/agent/capture`) validates `renderedScopeKey`, `playbackMode`, `replayCursorTime`, `maxRenderedBarTime <= replayCursorTime`, and preserves explicit `null` `visibleTimeRange` in Bar Replay.
- **Timer Layer Isolation (`SLOP-002`)**: The `150ms` context sync debounce timer (`AGENT_CONTEXT_SYNC_DEBOUNCE_MS`) lives strictly inside `frontend/src/agent/agentStore.ts`; `ChartPane.tsx` and `drawings/` contain zero raw timers.
- **2-Primitive & Oscillator Scale Isolation**: `ChartPane.tsx` renders Agent boxes through `BacktestOverlayPrimitive` (`agentBoxes`) to preserve 2 attached `ISeriesPrimitive` instances per pane, and isolates `pane === "oscillator"` lines onto `priceScaleId: "agent-oscillator"` (`scaleMargins: { top: 0.72, bottom: 0.04 }`).

---

## 10. BT_7H Multi-Timeframe Indicator, 135m Revert Alerting & Telemetry Dataset

### §10.1 `405m` `BT_7H` Zone Lifecycle (`bt7h_v2`: `backend/app/engine/bt7h.py`, `AlertService`, `Bt7hDatasetService`)

```mermaid
stateDiagram-v2
    [*] --> WAIT_PAIR: "Stacked active_highs/active_lows + single pending_zone per contract"
    WAIT_PAIR --> ACTIVE: "Immediate >50% mid_body confirmation (Red->Green LOW or Green->Red HIGH)"
    WAIT_PAIR --> PENDING: "Reversal fails >50% anchor_mid_body -> track first_bar_open & anchor_mid_body"
    PENDING --> PENDING: "Continuation same-color bar still within anchor_mid_body"
    PENDING --> ACTIVE: "Continuation bar closes across anchor_mid_body OR virtual gap open crosses anchor_mid_body"
    PENDING --> CLOSED: "Virtual gap open confirms zone and same-bar close immediately breaches mid"
    PENDING --> WAIT_PAIR: "Non-gap opposite bar cancels pending -> falls through to fresh anchor check"
    ACTIVE --> ACTIVE: "Closed 405m bar does not breach mid (new stacked zones allowed; wick sweeps survive)"
    ACTIVE --> CLOSED: "Closed 405m close < mid (LOW) or close > mid (HIGH)"
    ACTIVE --> CLOSED: "Missing or defective (CORRUPTED/PROVIDER_GAP/TRUNCATED) 405m gap"
    CLOSED --> WAIT_PAIR: "Next pair starts from [bar_{k-1}, bar_k] or post-gap clean bars"
```

### §10.2 `135m` Case `1–4` (`REVERSE`) & Case `5–6` (`BREAK`) Claim, Outbox & Non-Destructive Historical Enrichment (`sqlite_store.py`)

```mermaid
stateDiagram-v2
    [*] --> DETECTED: "Closed 135m bar matches CASE_1..4 (REVERSE on eligible_bt7h_zones_for_ltf_bar) OR CASE_5_POST_BREAK/CASE_6_CLOSE_BREAK (BREAK on eligible_bt7h_break_zones_for_ltf_bar)"
    DETECTED --> CLAIMED_FIRST: "Live non-recovery path: INSERT OR IGNORE wins on (zone_id, claim_group) OR atomic REVERSE reclaim replaces legacy formation claim"
    DETECTED --> LOGGED_FOLLOWUP: "Live path: valid claim already exists for (zone_id, claim_group) -> is_first_in_zone=0, outbox_id=NULL"
    DETECTED --> HIST_ENRICHED: "Historical scan: upsert_bt7h_historical_events_batch (never claims/notifies)"
    CLAIMED_FIRST --> OUTBOX_PENDING: "Same SQLite transaction inserts alert_outbox (strategy_version :zone_id for REVERSE or :zone_id:break for BREAK) and links outbox_id"
    OUTBOX_PENDING --> OUTBOX_DELIVERED: "Confirmed Telegram HTTP 200 (after _claim_due_outbox_alerts_sync expires any pre-activation formation PENDING rows) -> telegram_sent=true"
    OUTBOX_PENDING --> OUTBOX_TERMINAL: "Retries exhausted, TTL expired, or superseded by cross-group live reclassification -> FAILED or EXPIRED"
    LOGGED_FOLLOWUP --> HIST_ENRICHED: "Same-group historical conflict updates observed_historical=1, case_type, OHLCV/MTF, flags & MFE/MAE preserving is_first_in_zone/outbox_id; cross-group relinks outbox_id/is_first_in_zone to new_group claim (or NULL/0)"
    OUTBOX_DELIVERED --> HIST_ENRICHED: "Same-group historical conflict refreshes case_type, OHLCV/MTF, flags & MFE/MAE preserving observed_live, is_first_in_zone, outbox_id; cross-group relinks outbox_id/is_first_in_zone strictly to new_group claim (or NULL/0)"
```

### §10.3 Bounded Historical Scan Job Lifecycle (`Bt7hDatasetService`, `POST /api/bt7h/scan`)

```mermaid
stateDiagram-v2
    [*] --> QUEUED: "submit_scan_job() passes bounds (span <= 365d, queue < max_queued_jobs)"
    QUEUED --> QUEUED: "Duplicate active (contract_id, live_mode, start_ts, end_ts) coalesced"
    QUEUED --> RUNNING: "Single worker dequeues job -> asyncio.to_thread causal scan"
    RUNNING --> RUNNING: "Duplicate active request coalesced; short SQLite write batches <= 200"
    RUNNING --> COMPLETED: "All batches committed (+1/+3/+6 MFE/MAE, zero Telegram outbox writes)"
    RUNNING --> FAILED: "Timeout, bar-limit breach, backfill error, or shutdown cancellation"
    COMPLETED --> [*]
    FAILED --> [*]
```

**Invariants**:
- **Causal & Gap-Safe `405m` State + Strict Post-Zone `135m` Eligibility (`F-02`, `F-03`, `R04`, `R05`)**: Zones activate only at `activated_at_close_utc` on closed `405m` bars (`[activated_at_close_utc, invalidated_at_close_utc)`), and any missing or defective (`CORRUPTED`, `PROVIDER_GAP`, `TRUNCATED`) `405m` interval expires unverified active zones cleanly so live and historical runs agree. Chart overlay selection (`_select_active_zones_for_side`) prioritizes active zones containing `reference_price` in `[bot, top]` before outer-boundary `primary` and strictly past-boundary `fallback` zones so intrabar mid crossings do not hide the live tested zone. Both `AlertService` and `Bt7hDatasetService` filter reverse candidate zones through `eligible_bt7h_zones_for_ltf_bar(zones, bar_open_utc=curr_135m.time, bar_close_utc=trigger_close_utc)` (`activated_at_close_utc <= bar_open_utc` and `bar_close_utc < invalidated_at_close_utc`) for `CASE_1..CASE_4` (`classify_bt7h_135m_case`) and freshly invalidated break candidate zones through `eligible_bt7h_break_zones_for_ltf_bar(zones, prev_bar_close_utc=prev_close_utc, bar_open_utc=curr_135m.time, bar_close_utc=trigger_close_utc)` (`activated_at_close_utc <= bar_open_utc`, `invalidated_at_close_utc is not None`, `closed_by_bar_time_utc is not None`, `activated < invalidated`, and `invalidated == prev_bar_close_utc` or `invalidated == bar_close_utc`, rejecting gap-expired unverified zones where `closed_by_bar_time_utc is None`) for `CASE_5_POST_BREAK` / `CASE_6_CLOSE_BREAK` (`classify_bt7h_135m_break_case` with proximity filter `curr.high >= bot` / `curr.low <= top`), remaining strictly disjoint per `(zone, bar_135m)`. In `ChartContextService`, closed `405m` source/direct quality checks (`_load_resampled_405m_from_source`, `_load_canonical_405m_closed_bars`) bound coverage inspection to half-open `[0, closed_405m_end)` (or `[0, min(effective_cursor, closed_405m_end))` in replay) using `latest_closed_bucket_end_utc(..., "405m", root_symbol=root_symbol)` so open forming `1m` minutes cannot falsely fail closed `405m` `BT_7H` evaluation while corrupted coverage inside `[0, q_end)` still fails closed with `DataQualityError`.
- **Atomic `1 REVERSE + 1 BREAK` Reservation, Idempotent Schema Migration & Reclassification-Safe Upserts (`F-04`, `F-05`, `F-07`)**: `SqliteStore._ensure_conn_locked()` atomically migrates legacy `bt7h_zone_alert_claims` (adding `claim_group` `'REVERSE'`/`'BREAK'` + composite `UNIQUE(..., zone_id, claim_group)`, and rebuilding any hybrid schema that still retains a legacy 5-column `UNIQUE` constraint) and legacy `bt7h_signal_events` (extending `case_type` `CHECK` for `CASE_5_POST_BREAK` and `CASE_6_CLOSE_BREAK`) inside `BEGIN IMMEDIATE` transactions while preserving 100% of rows and all 3 indexes idempotently. Live `135m` signals reserve `bt7h_zone_alert_claims` scoped by `claim_group = bt7h_claim_group_for_case(case_type)` (allowing 1 `REVERSE` + 1 `BREAK` Telegram alert per zone with `:zone_id` vs `:zone_id:break` `alert_outbox.strategy_version`), enqueue `alert_outbox`, and upsert `bt7h_signal_events` inside one SQLite transaction (`telegram_sent` derived solely from `alert_outbox.status == 'DELIVERED'`). Cross-group live reclassification (`REVERSE <-> BREAK` on the same `(zone_id, bar_135m_time_utc)`) expires any still-`PENDING` opposite-group `alert_outbox` row so at most one active pending direction exists per `(zone_id, bar_135m_time_utc)`, refreshes trigger OHLCV and 4-TF MTF features, resets `observed_historical = 0` and `+1/+3/+6` `MFE/MAE` to `NULL`, and relinks `outbox_id` / `is_first_in_zone` to the new claim group. Pre-upgrade formation-bar reclaim remains scoped strictly to `claim_group == "REVERSE"`, `_claim_due_outbox_alerts_sync` expires any remaining `PENDING` pre-activation formation outbox rows (`bar_135m_time_utc < zone_activated_at_close_utc`), and all `bt7h_signal_events` list/query/export reads enforce `e.bar_135m_time_utc >= e.zone_activated_at_close_utc` while leaving single-row audit lookup (`get_bt7h_signal_event`) intact. Historical scans never write `bt7h_zone_alert_claims` or `alert_outbox`: same-group historical conflict preserves `observed_live`, `is_first_in_zone`, and `outbox_id` non-destructively (`F-05`) while refreshing `observed_historical = 1`, `case_type`, trigger OHLCV/MTF features, merged `quality_flags_json`, `+1/+3/+6` `MFE/MAE`, and `updated_at_utc`; cross-group historical conflict (`REVERSE <-> BREAK`) preserves `observed_live` and leaves `alert_outbox` / `bt7h_zone_alert_claims` audit rows intact while refreshing `case_type`, trigger OHLCV/MTF features, group-reconciled `quality_flags_json`, and `+1/+3/+6` `MFE/MAE` and relinking `bt7h_signal_events.outbox_id` & `is_first_in_zone` strictly to `new_group`'s existing claim (or `NULL` / `0` if `new_group` has no claim for `event_id`) so a `BREAK` row never falsely reports `telegram_sent=True` from a `REVERSE` alert.
- **Null-Safe Forward Excursions (`D-02`, `F-08`)**: `compute_forward_excursions` measures non-negative ticks from trigger `curr_135m.close` using `bt7h_direction_for_case(zone.kind, case_type)` (`REVERSE`: `LOW -> LONG`, `HIGH -> SHORT`; `BREAK`: `LOW -> SHORT`, `HIGH -> LONG`) strictly across contiguous open-session clean closed `135m` bars at `+1/+3/+6`; incomplete or defective horizons remain `NULL` with `horizon_*_complete = False`.
- **Bounded API & Formula-Safe Export (`F01`, `F-06`)**: `/api/bt7h/zones`, `/api/bt7h/events` (`limit <= 1000` JSON, `<= 10_000` CSV with `Content-Disposition: attachment` and leading `=`, `+`, `-`, `@`, `\t`, `\r` neutralization), and `/api/bt7h/scan/{job_id}` enforce `require_session`, while `POST /api/bt7h/scan` (`202 Accepted`, `429` queue full, `400` validation) enforces `require_csrf`.
- **Default 7-Symbol Scanner & `bt7h_v3` FX Alias Handling (`instruments.py`, `rest_client.py`, `live_feed_service.py`, `ws_broadcaster.py`)**: `ALL_ROOT_SYMBOLS` covers `MES, MNQ, MYM, MGC, 6E, 6B, 6A` with `ROOT_SYMBOL_ALIASES = {"EU6": "6E", "BP6": "6B", "DA6": "6A"}`. `TopstepRestClient.resolve_symbol` strictly falls back from canonical FX root to its TopstepX alias (`6E -> EU6`, `6B -> BP6`, `6A -> DA6`) on `ContractNotFoundError` without ever matching unrelated contracts, `LiveFeedService._resolve_scanner_contracts_map` resolves all 7 symbols independently under `_scanner_lock` preserving healthy contracts on single-symbol errors, `WsBroadcaster.check_can_subscribe` and `build_market_clock` accept/canonicalize FX alias IDs on the `America/New_York` 18:00 ET Globex calendar (`R05`), and `bt7h_v3` suppresses `CASE_4_WEAK_REVERSE` on FX while emitting `🟢 OK (Aligned TM405)` / `🔴 COUNTER-TM405 — Avoid` non-blocking advisories.


---

## 11. WP4 / v3 Research & ML Monitor, Gated Shadow Capture & Fenced Milestone Alerts (`F01, F02, R05, SEC-001, SEC-002, SLOP-002`)

### §11.1 Gated `shadow_capture`, Fenced Dispatch Lifecycle & 5-Condition Milestone Alerts (`shadow_capture.py`, `milestone_alerts.py`, `daily_sync.py`)

```mermaid
stateDiagram-v2
    [*] --> PREFLIGHT: "daily_sync starts (2 GiB RAM default; 1x preflight RAM_LOW retry)"
    PREFLIGHT --> STOPPED_RESOURCE_GUARD: "RAM_LOW twice, RSS_LIMIT, or DISK_LOW (all later stages SKIPPED)"
    PREFLIGHT --> LOCAL_COMMITTED: "Stage 1 local_sync commits archive generation"
    LOCAL_COMMITTED --> SHADOW_SKIPPED_DISABLED: "enable_shadow_capture=False -> mirror/gdrive proceed; alerts SKIPPED_DISABLED"
    LOCAL_COMMITTED --> SHADOW_CAPTURING: "enable_shadow_capture=True -> Commit -> Project -> Acknowledge per campaign"
    SHADOW_CAPTURING --> SHADOW_COMPLETED: "All campaigns verified (no degraded roots)"
    SHADOW_CAPTURING --> SHADOW_PARTIAL_DEGRADED: "Subset verified (e.g. FUT verified, FX degraded)"
    SHADOW_CAPTURING --> SHADOW_FAILED: "Ordinary error -> mirror/gdrive proceed; alerts suppressed"
    SHADOW_CAPTURING --> STOPPED_RESOURCE_GUARD: "Post-start ResourceGuardError -> mirror/gdrive/alerts SKIPPED"
    SHADOW_COMPLETED --> FENCE_EVAL: "Stage 5 evaluates per-campaign 5-condition gate under dispatch_fence.lock"
    SHADOW_PARTIAL_DEGRADED --> FENCE_EVAL: "Only verified campaigns eligible; degraded campaigns suppressed"
    FENCE_EVAL --> FRESH_ACTIVE: "Gate 3 First Activation persists durable INSTANCE_INIT (global_claim_seq=1)"
    FRESH_ACTIVE --> RESTORED_DISARMED: "Fenced quiesce (quiesced=True, fence_epoch+=1) + restore_from_mirror disarms"
    RESTORED_DISARMED --> REARMED_ACTIVE: "rearm_post_restore_dispatch verifies GENESIS..terminal chain, merges ledger, appends INSTANCE_HANDOFF (no immediate send)"
    FENCE_EVAL --> DISPATCHING: "All 5 conditions + fence match + reconcile_fence_with_journal() pass"
    DISPATCHING --> ALERTED: "CLAIM fsynced to milestone_claims_journal.jsonl before senders run under dispatch_fence.lock"
    DISPATCHING --> STALE_FENCE_ABORT: "Quiesced or mismatched (dispatch_instance_id, fence_epoch, warehouse_id) -> 0 claims, 0 sends"
    DISPATCHING --> FENCE_RECONCILIATION_ERROR: "Corrupted/gap tail in journal -> fail closed, dispatch disarmed"
    SHADOW_SKIPPED_DISABLED --> [*]
    SHADOW_FAILED --> [*]
    STOPPED_RESOURCE_GUARD --> [*]
    ALERTED --> [*]
    STALE_FENCE_ABORT --> [*]
    FENCE_RECONCILIATION_ERROR --> [*]
```

### §11.2 Read-Only Warehouse Monitor, `campaigns_by_asset` & TTL Cache (`ResearchStatusService`, `GET /api/research/status`, `ResearchPanel.tsx`)

```mermaid
stateDiagram-v2
    [*] --> COLD_CACHE: "Backend startup (no DuckDB handle held open)"
    COLD_CACHE --> CACHE_FRESH: "GET /api/research/status -> zero-hold lock probe -> read_only=True DuckDB extract -> finally close() -> JSON reads"
    CACHE_FRESH --> CACHE_FRESH: "TTL hit (default 20s) returns deep-copied snapshot (top-level legacy v2 + campaigns_by_asset + heartbeat.shadow_capture)"
    CACHE_FRESH --> CACHE_FRESH: "TTL expired or ?refresh=true -> single-flight _refresh_lock query refreshes OK/DEGRADED/NOT_FOUND"
    CACHE_FRESH --> LOCK_BUSY_STALE: "Refresh hits 21:00 VN WarehouseWriterLock -> HTTP 200 warehouse_status=LOCK_BUSY, stale_cache=true (preserves campaigns_by_asset & shadow_capture)"
    COLD_CACHE --> LOCK_BUSY_COLD: "Initial read hits DuckDB lock -> HTTP 200 warehouse_status=LOCK_BUSY, zero 500"
```

**Invariants**:
- **Unified 6-State Eligibility, Permanent `INSPECTED_OCT_DEC_2026` Exclusion & `R05` Globex Calendar (`DR-005`, `DR-006`)**: Both `milestone_alerts.py` and `research_service.py` classify events strictly in UTC (`PRE_WINDOW`, `INSPECTED_OCT_DEC_2026`, `INSPECTED_AD_HOC`, `PRE_ACTIVATION`, `CLEAN_OOS_2027`, `POST_WINDOW`), respect `outcome_available_at_utc <= capture_horizon_utc` (fallback `exit_bar_utc + 60`) for terminal wins/losses and `rolling_20_25`, compute trading dates and ISO weeks strictly in `ZoneInfo("America/New_York")` at the 18:00 ET CME Globex boundary (zero naive `utcnow()`), and scope v3 `contract_rollover_ledger` counts strictly per campaign to `(provider, live_mode, source_kind='native', timeframe='15m', root_symbol IN campaign.root_symbols, latest revision_seq, ledger_available_at_utc <= capture_horizon_utc)` using `COUNT(DISTINCT (root_symbol, old_contract_id, new_contract_id))`.
- **5-Condition Per-Attempt Dispatch Gate & Rollback-Independent External Fence (`DR-008`, `DR-NEW-02`)**: Outbound v3 alerts require simultaneously: (1) `enable_shadow_capture is True`, (2) current run `shadow_capture.status in {"COMPLETED", "PARTIAL_DEGRADED"}`, (3) current run `campaigns[cid].verified is True`, (4) `acknowledged_generation_id == active_generation_id` and `acknowledged_commit_id == current_run.commit_id`, and (5) `post_restore_dispatch_armed is True`, plus holding `dispatch_fence.lock` (global lock order `WarehouseWriterLock -> dispatch_fence.lock`) through `reconcile_fence_with_journal()`, durable `CLAIM` fsync to `milestone_claims_journal.jsonl` (strictly monotonic `global_claim_seq` across `INSTANCE_INIT`, `CLAIM`, and `INSTANCE_HANDOFF`), and both sender invocations.
- **Backward-Compatible Read-Only API & Redaction (`SEC-001`, `SEC-002`)**: `GET /api/research/status` enforces `Depends(require_session)`, opens DuckDB strictly with `read_only=True` and closes before reading `ops/shadow_capture_state.json` and daily receipts, retains legacy-first top-level `campaign`/`policies`/`evaluations` alongside isolated `campaigns_by_asset` (`fut`, `fx`, `legacy_v2`), allowlists/redacts `summary_json` and `shadow_capture` fields, preserves `_last_ok_snapshot` (including `campaigns_by_asset` and `shadow_capture`) across consecutive `LOCK_BUSY` refreshes, coalesces concurrent refreshes via shielded single-flight `asyncio.Task`, guards non-finite numbers and nanosecond timestamps, and hardcodes `auto_mutate_strategy: false` in backend and UI.
- **Timer-Free Scoped Frontend Drawer (`SLOP-002`)**: `ResearchPanel.tsx` fetches on open and explicit `Refresh` via `AbortController` cleanup with zero raw timers, defaults to `fut` when `campaigns_by_asset.fut` is present (falling back cleanly to top-level payload when `campaigns_by_asset` is absent), binds Sections 2, 3, and 4 strictly to the selected cohort with an explicit missing-cohort badge when absent, and displays `last_successful_capture_utc` separately from `last_attempt_utc` in Section 1.

---

## 12. Countdown Clock, VLine Snap, `135m` Default Migration & Eager Multi-Pane Hydration (`F03, F06, R05, R06, SLOP-002`)

### §12.1 Current-Timeframe Bar Countdown Clock (`PaneCountdownController`, `BarCountdownPrimitive`)

```mermaid
stateDiagram-v2
    [*] --> UNINITIALIZED: "Pane mounts (clockSubGen = 1)"
    UNINITIALIZED --> MARKET_OPEN: "Valid clock (market_open=true, gen match, passes rank & fence)"
    UNINITIALIZED --> SESSION_CLOSED: "Valid clock (market_open=false) sets closedSessionFenceUtc"
    MARKET_OPEN --> MARKET_OPEN: "Higher-rank open sample (non-regressing active_bar_open_utc); <= 00:00 clamp on rollover"
    MARKET_OPEN --> SESSION_CLOSED: "Closed sample (outranks open at same ms) OR effectiveNowSec >= session_close_utc"
    SESSION_CLOSED --> REOPEN_REFRESH: "effectiveNowSec >= next_session_open_utc triggers deduplicated (clockSubGen, next_session_open_utc) fetch + bounded retries [1500, 3000]ms (max 3 total attempts)"
    REOPEN_REFRESH --> MARKET_OPEN: "Open snapshot or live WS clock passes fence (cancels pending/exhausted timer)"
    REOPEN_REFRESH --> SESSION_CLOSED: "3 retries exhausted -> wait for next WS open clock"
    MARKET_OPEN --> UNINITIALIZED: "Scope switch (A->B->A) or WS reconnect increments clockSubGen"
    SESSION_CLOSED --> UNINITIALIZED: "Scope switch (A->B->A) or WS reconnect increments clockSubGen"
```

**Invariants**:
- **Authoritative CME Clock (`R05`, `DR-001`)**: `GET /api/bars` and live non-recovered open `WsBroadcaster.publish_bar()` updates attach `clock` exclusively via `session_calendar.py` (`America/New_York` 18:00 reset, `root_symbol`-specific early-close holidays, 17:00–18:00 ET break). Closed or recovered historical WS updates emit `clock: null`.
- **Same-Millisecond Rank, Fence & Non-Regression**: Samples are strictly validated (`decodeMarketClock`), scoped by `clockSubGen`, ordered by `[server_now_ms, market_open ? 0 : 1, active_bar_open_utc ?? -1]` so closed (`1`) outranks open (`0`) at identical timestamps, and fenced by `closedSessionFenceUtc`.
- **Axis Mutual Exclusion & Zero Raw Timers (`DR-002`, `SLOP-002`)**: `countdownClock.ts` runs a single module-level `requestAnimationFrame` hub (paused when `document.visibilityState === "hidden"`). `BarCountdownPrimitive` (`zOrder: "top"`, `MM:SS` `< 1h` / `H:MM:SS` `>= 1h`) and native `lastValueVisible` share `shouldShowCountdownBadge()`, while `candleSeries` aligns `priceScaleId` (`"left"` / `"right"`) with `minimumWidth: 68` and `volumeSeries` remains on `""`.

### §12.2 Vertical Line (`vline`) Candle-Timestamp & Future-Slot Snapping (`snapTimeToCandle`)

- Creating or dragging (`handle-drag` / `body-drag`) a `vline` in `ChartPane.tsx` always invokes `snapTimeToCandle(pt.rawTime, bars, tfSec)` directly regardless of Magnet Mode (`bars.length === 0` -> `null` create no-op / unchanged drag anchor; left margin `rawTime <= bars[0].time` clamped to `bars[0].time`; loaded range `rawTime <= lastBar.time` snapped to nearest bar with earlier-bar equidistant tie-break; future whitespace `rawTime > lastBar.time` snapped to `lastBar.time + Math.max(0, Math.round((rawTime - lastBar.time) / stepSec)) * stepSec` using finite `tfSec > 0` else `bars[lastIdx].time - bars[lastIdx-1].time`, fallback `lastBar.time` when `stepSec <= 0`).
- A single UTC `anchor.time` is persisted and projected read-only via `timeToX()` across timeframe switches (`405m -> 135m -> 45m -> 15m -> 5m -> 405m`).

### §12.3 Default `135m` & Atomic Legacy Migration (`SqliteStore._ensure_default_layout_sync`, `DR-004`)

- Fresh defaults use `"135m"` across `DEFAULT_LAYOUT_PANES`, `PaneConfigPayload.timeframe`, and `layoutStore.ts`.
- `_ensure_default_layout_sync()` runs inside a single `BEGIN IMMEDIATE` transaction without early-returning on the marker: **Step A** is guarded by `user_preferences['migration.default_tf_135m.v1']` and migrates `WHERE id = 'layout-4-future'` only when baseline 4-pane `5m` (`UPDATE layouts` + `INSERT user_preferences` atomically); **Step B** unconditionally resolves (`ORDER BY is_default DESC, created_at_utc ASC, id ASC LIMIT 1`) or seeds `135m` if empty.
- `revert_default_tf_135m_migration()` atomically verifies `marker.status == "migrated"` and unchanged `panes_json == marker.migrated_panes_json`, restores `original_timeframes`, and sets marker `status: "reverted"`.

### §12.4 Eager Multi-Pane Indicator Hydration (`agentStore.ts`, `DR-005`)

```mermaid
stateDiagram-v2
    [*] --> PENDING: "scheduleContextSync(req, { layout_id }) initializes/bumps (paneId, hydrationGenByPane, scopeKey)"
    PENDING --> CONTEXT_FAILED: "Context-sync startup budget (3 attempts: 1 + [1500, 3000]ms) exhausted -> unhydrated panes terminal without charging GET attempts"
    PENDING --> PENDING: "loadPaneIndicators returns null due to !isPaneScopeReady -> queued in needsPostSyncHydration"
    PENDING --> HYDRATED: "Generation & scope-matched HTTP 200 (including empty [])"
    PENDING --> FAILED_PERMANENT: "HTTP 400 / 404 / 422 (0 retries)"
    PENDING --> RETRYING: "Transient error / synced-ready null (attempts < 3 -> scheduleRetry [1500, 3000]ms)"
    RETRYING --> HYDRATED: "Retry succeeds with matching (sessionEpoch, gen, scopeKey)"
    RETRYING --> FAILED_PERMANENT: "Retry hits HTTP 400 / 404 / 422"
    RETRYING --> EXHAUSTED: "3rd attempt fails"
    EXHAUSTED --> PENDING: "restartPaneHydration() or scopeKey change increments gen"
    CONTEXT_FAILED --> PENDING: "restartPaneHydration() or scopeKey change increments gen"
    FAILED_PERMANENT --> PENDING: "restartPaneHydration() or scopeKey change increments gen"
```

**Invariants**:
- **Separated Bounded Budgets & Generation Isolation**: Context-sync startup retries (`[1500, 3000]ms`) are isolated from per-pane `GET /api/agent/indicators` retries (`[1500, 3000]ms`). Repeated renders/context updates never reopen `retrying`, `exhausted`, `failed_permanent`, `context_failed`, or `hydrated` generations, and both `indicatorsByPane` / `indicatorScopeByPane` and `hydrationByPane` writes verify `(sessionEpoch, hydrationGenByPane[paneId], scopeKey)`.

### §12.5 Trend Magic MTF Table Single Active-Row Writer & Visibility Lifecycle (`agentStore.ts`, `chartSettingsStore.ts`, `TrendMagicMtfTable.tsx`)

```mermaid
stateDiagram-v2
    [*] --> HIDDEN: "trendMagicTableVisible=false (mtf_table_spec.eligible preserves TM Table: Off button)"
    [*] --> VISIBLE_PENDING: "trendMagicTableVisible=true with eligible Trend Magic rule"
    HIDDEN --> VISIBLE_PENDING: "User toggles TM Table: On -> mtfDemandGen += 1 -> requestPaneIndicatorsRefresh(table_shown)"
    VISIBLE_PENDING --> VISIBLE_READY: "Guarded GET /api/agent/indicators?include_mtf_table=true commits provenance-matched tables"
    VISIBLE_READY --> VISIBLE_READY: "Capability-only merges (POST /apply, GET/PUT /context, DELETE, WS) preserve matching tables; bar_close/mtf_boundary refresh (forming_tick only for intrabar)"
    VISIBLE_READY --> HIDDEN: "User toggles TM Table: Off -> mtfDemandGen += 1 -> strip tables (chart line retained)"
    VISIBLE_READY --> VISIBLE_PENDING: "Scope change or spec_digest change clears stale tables until fresh GET"
```

**Invariants**:
- **Closed-Bar Default Synchronization (`confirmation_timing="on_bar_close"`) vs Opt-In `intrabar`**: `_load_trend_magic_mtf_inputs` sets `include_forming = (replay_cutoff_utc is None) and (confirmation_timing == "intrabar")`. Under default `on_bar_close`, MTF table dots/levels exclude open forming bars (matching the Trend Magic chart line and Telegram `BT_7H`), `_compute_mtf_table_snapshot` / `_collect_relevant_keys_with_cutoffs` skip `forming_snapshot` and live forming source keys, and `agentStore.requestPaneIndicatorsRefresh` skips `forming_tick` polling while still refreshing immediately on `bar_close`, `mtf_boundary`, `resync`, and `table_shown`. Opt-in `confirmation_timing="intrabar"` retains live forming-bar evaluation and `2500ms` `forming_tick` refreshes.
- **Single Active-Row Writer & Zero-Blank Merges**: Guarded `GET /api/agent/indicators` (`include_mtf_table=true` when `trendMagicTableVisible` is `true`, fenced by `sessionEpoch`, `paneScopeGen`, `mtfDemandGen`, and `(paneId, scopeKey, playbackMode, replayCursorTime)`) is the sole writer of active pane `outputs.tables`. Capability-only responses (`GET/PUT /api/agent/context`, `DELETE /api/agent/indicators/{id}`, `POST /api/agent/indicators/apply` with `include_mtf_table=false`, and WS `agent_indicators_update`) pass through `mergeCapabilityOnlyIndicators` to preserve valid matching tables without flicker while dropping tables on scope/digest/visibility changes.
- **Persisted Preferences & Placement (`routes_chart_settings.py`, `ChartSettingsDialog.tsx`, `ChartPane.tsx`)**: `/api/chart-settings` persists `trend_magic_table_visible` (default `true`) and `trend_magic_table_position` (`"top_right" | "bottom_right" | null`, default `null` = follow indicator `mtf_table_spec.default_position`) with backward-compatible legacy JSON migration and partial-`PUT` preservation. `TM Table: On/Off` visibility in the `ChartPane` header relies strictly on `mtf_table_spec.eligible` (remaining clickable even when hidden and `outputs.tables` is suppressed), whereas `AgentPanel` always exposes the global `TM Table: On/Off` preference toggle, and `<TrendMagicMtfTable />` clears `ChartPane` `plotInsets` (`scrollBtnRight` and `scrollBtnBottom + (showScrollToRecent ? 36 : 0)`).

