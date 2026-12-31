# Trial for E7: the 55 existing tests against the startup rules of P1-C

Input for revision 9 and Task Packet P1-C version 6. **Trial record, not an approval and not a passed gate.** Base SHA `ebd6a1d5a8fedf930a6e337b6b39e124c1800391`, isolated copy, 2026-12-31. No product file was changed.

## Result

**The helper proposed as E7 is not enough.** Prepared history solves the closed part only. The open bucket is refused after every start (S5), and history cannot prepare that away.

| Run, 65 cases of the 55 tests | Failing cases |
|---|---|
| No fence, no preparation | 0 |
| No fence, prepared history | 13 |
| Fence for closed buckets, no preparation | 63 |
| Fence for closed buckets, **prepared history** | 28 |
| Fence for closed and open buckets, prepared history | 63 |

The two cases that pass in the last row: one has no startup (class 6), and in the other the existing recovery removes the trial fence.

**Why.** S4 allows the removal of the open part only after the minute with the possible loss has ended. In 60 of the 62 tests that start the feed and reach `LIVE`, that happens in the minute of the start. This was measured over 26 test files, among them `test_signalr_recovery_f03.py`: 533 tests. Many of these tests have a clock that stands still.

A second preparation helps: **start the feed in the daily break,** when no bucket is open, and then set the clock to the time of the test. With both, 19 of the 55 tests pass.

## Classes

| Class | Tests | Meaning | Proposal |
|---|---|---|---|
| 1 | 13 | History and a start in the break are enough. All actions and assertions stay | Candidate for one group approval |
| 2 | 6 | As class 1, but the test itself refuses a trade or adds a contract. The trial does not model S5 for that | Decide on the real code |
| 3 | 8 | The test expects `LIVE` in the same minute after a reconnect, or for a contract added in an open bucket. **S5 forbids this** | Named amendment for each: the clock moves on, or the expectation changes |
| 4 | 7 | Only the start is in the way, but the start in the break removes a condition that the test needs, or was not tried | Own preparation for each |
| 5 | 20 | The test is about missing history, fences, recovery or a dirty restart | Own decision for each. No group approval |
| 6 | 1 | The test calls the fence state without a startup | Own decision |

## Control

- Class 1 and 2 were run again with one `15m` bar missing in the prepared history: **all 19 tests fail.** The helper does not hide a real hole.
- All of them also pass with both preparations and without any fence, so the preparations do not change what the tests assert.
- Not done: a check that each test still finds its original defect after the preparation. The reviewer requires it for the approval.

## More tests than 55

- 14 further tests of the measured files reach `LIVE` in the minute of the start. They passed in the trial. The likely reasons, not checked one by one: existing recovery code removed the trial fence of the open bucket, or the contract was added after the start. **With the real S4 they conflict too.** Names are in `rule.json`.
- 9 tests reach `LIVE` in the minute of a later interruption.
- Files outside the measured ones were not checked. E2 to E6 need the second preparation as well.

## Limits

- The trial fence is simpler than S1 to S5, and the real S4 does not exist. So a pass in class 1 is an indication.
- The helper writes bars and `COMPLETE` through the ordinary store methods. The real settlement of P1-C does not exist yet. The final helper must use it, as the packet requires.
- The start in the break was simulated by replacing the clock of the service in the test process and moving the tests that use `BASE_T` from 09:00 to 18:00 New York time. In the final form this is a change of times in each test, and must be shown to keep its meaning.
- The table must be repeated on the merged P1-A1.

## Consequence for the texts

1. Section 2.2 of the packet: replace the one group by the six classes. A manifest names each test, its class and its exact change.
2. Section 2.1: E2 to E6 also name the preparation for the open bucket.
3. Section 3: the lists of tests that must stay unchanged name the approved exceptions of both sections.
4. Gate 4: only the exact changes approved in sections 2.1 **and** 2.2.

## All tests

| Class | File | Test | Reason |
|---|---|---|---|
| 1 | `signalr_recovery_f03` | `test_f03_aggregator_rejected_out_of_range_timestamp_quarantined_and_degrades` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_finite_tick_volumes_overflowing_to_inf_quarantined_and_degraded` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_gateway_quote_cumulative_volume_and_symbol_id_preserve_contract_ohlcv` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_gateway_trade_missing_volume_and_timestamp_quarantined` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_healing_historical_gap_while_new_open_bucket_malformed_stays_degraded` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_heartbeat_keepalive_and_key_rotation_watchdog_enforcement` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_htf_persistence_failure_self_heals_on_recovery_to_live` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_malformed_tick_with_huge_timestamp_does_not_crash_hub` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_overflow_bucket_stays_incomplete_and_degraded_across_same_bucket_retry` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_quarantine_backlog_bounded_under_slow_sqlite` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_recovery_timeout_or_error_transitions_to_degraded_and_keeps_alerts_disabled` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `signalr_recovery_f03` | `test_f03_stop_fences_hub_ingress_before_draining_workers` | Passes with both preparations; refuses with one missing `15m` bar |
| 1 | `ws_broadcaster_r06` | `test_r06_signalr_hub_cancel_rollback_resyncs_hub_contracts` | Passes with both preparations; refuses with one missing `15m` bar |
| 2 | `signalr_recovery_f03` | `test_f03_delayed_subscribe_ack_across_minute_boundary_marks_new_minute_incomplete` | An interruption or a new contract inside the test, then `LIVE` in a later minute |
| 2 | `signalr_recovery_f03` | `test_f03_dynamic_mid_candle_contract_add_keeps_first_partial_minute_incomplete` | An interruption or a new contract inside the test, then `LIVE` in a later minute |
| 2 | `signalr_recovery_f03` | `test_f03_quarantine_delayed_after_quality_issues_cannot_overwrite_complete` | An interruption or a new contract inside the test, then `LIVE` in a later minute |
| 2 | `signalr_recovery_f03` | `test_f03_retry_within_same_minute_keeps_malformed_bar_degraded_until_close` | An interruption or a new contract inside the test, then `LIVE` in a later minute |
| 2 | `signalr_recovery_f03` | `test_f03_self_healed_recovery_resets_unresolved_gaps_to_zero` | An interruption or a new contract inside the test, then `LIVE` in a later minute |
| 2 | `signalr_recovery_f03` | `test_f03_slow_quarantine_worker_cannot_overwrite_healed_complete_coverage` | An interruption or a new contract inside the test, then `LIVE` in a later minute |
| 3 | `bt7h_wp3_scanner_and_atomicity` | `test_wp3_on_auth_connected_mode_switch_races_stop_on_empty_and_jwt_rotation` | Reconnects and mode switches |
| 3 | `signalr_recovery_f03` | `test_f03_dynamic_subscribe_missing_or_error_ack_never_live_and_reconnects` | New contract added in an open bucket, reconnects |
| 3 | `signalr_recovery_f03` | `test_f03_dynamic_subscribe_non_live_and_buffered_while_ack_pending` | New contract added in an open bucket |
| 3 | `signalr_recovery_f03` | `test_f03_live_contract_ticks_preserved_while_new_contract_awaits_ack` | New contract added in an open bucket |
| 3 | `signalr_recovery_f03` | `test_f03_reconnect_outage_overlapping_rest_reconciliation_and_watermark_persistence` | Reconnects in an open bucket |
| 3 | `signalr_recovery_f03` | `test_f03_rest_triggered_jwt_refresh_reconnects_hub_via_watchdog` | Reconnects in an open bucket |
| 3 | `signalr_recovery_f03` | `test_f03_rest_triggered_transient_jwt_refresh_failure_recovers_via_watchdog` | Reconnects in an open bucket |
| 3 | `signalr_recovery_f03` | `test_f03_transient_jwt_refresh_failure_retries_and_recovers_to_live` | Reconnects in an open bucket |
| 4 | `alert_outbox_f07` | `test_f07_f03_live_feed_signal_suppression_integration` | Has its own times; start in the break not tried |
| 4 | `signalr_recovery_f03` | `test_f03_failed_rest_recovery_marks_open_bar_incomplete_across_boundary` | Needs a watermark from a recovery before the test |
| 4 | `signalr_recovery_f03` | `test_f03_live_and_watchdog_persistence_failures_degrade_without_crashing` | Needs a watermark from a recovery before the test |
| 4 | `signalr_recovery_f03` | `test_f03_malformed_signalr_tick_quarantined_and_blocks_incomplete_bar` | Needs a watermark from a recovery before the test |
| 4 | `signalr_recovery_f03` | `test_f03_missing_subscribe_completion_with_pings_times_out_without_live` | Must observe the first failed connection |
| 4 | `signalr_recovery_f03` | `test_f03_subscribe_completion_error_prevents_live_and_triggers_reconnect` | Must observe the first failed connection |
| 4 | `tm_table_packet2b_scoped_recovery` | `test_per_contract_recovery_isolates_mes_while_mnq_remains_live` | Has its own times; start in the break not tried |
| 5 | `15m_htf_dirty_startup_deadlock` | `test_6a_deadlock_repro_scanner_on_and_off` | Its own hole is fenced |
| 5 | `1d_omitted_tail_rest_recovery` | `test_1d_direct_journal_intent_and_r7_g2_hard_defer` | Passes with history; only the open bucket is left |
| 5 | `1d_omitted_tail_rest_recovery` | `test_1d_multi_day_omitted_tail_fence_retires_cleanly` | Its own hole is fenced |
| 5 | `1d_omitted_tail_rest_recovery` | `test_1d_omitted_tail_with_1m_pgap_and_complete_15m_heals_via_rest` | Its own hole is fenced |
| 5 | `1d_omitted_tail_rest_recovery` | `test_1d_rest_barrier_fail_closed_on_truncated_or_missing_bar` | History itself changes the test |
| 5 | `1d_omitted_tail_rest_recovery` | `test_fx_6a_utc_midnight_1d_omitted_tail_heals_to_globex_open` | Its own hole is fenced |
| 5 | `bt7h_wp3_scanner_and_atomicity` | `test_wp3_bootstrap_15m_honest_readiness_under_defects_and_unaligned_partial` | History itself changes the test |
| 5 | `feed_recovery_deadlock` | `test_case_a_clean_htf_fallback_does_not_overwrite_with_stale_1m_bars` | Its own hole is fenced |
| 5 | `feed_recovery_deadlock` | `test_case_a_heals_when_15m_complete_covers_bucket_despite_partial_unrecorded_1m` | Its own hole is fenced |
| 5 | `feed_recovery_deadlock` | `test_case_a_rejects_invalid_15m_source_bar_and_preserves_corrupted` | Its own hole is fenced |
| 5 | `feed_recovery_deadlock` | `test_case_a_rejects_off_boundary_15m_source_bar_and_preserves_corrupted` | Its own hole is fenced |
| 5 | `feed_recovery_deadlock` | `test_corrupted_htf_healed_from_complete_15m_despite_ancient_1m_pgap` | Its own hole is fenced |
| 5 | `feed_recovery_deadlock` | `test_corrupted_htf_transitions_to_pgap_on_verified_ancient_1m_pgap` | History itself changes the test |
| 5 | `feed_recovery_deadlock` | `test_non_managed_chart_tf_parquet_does_not_block_live_release` | History itself changes the test |
| 5 | `htf_batch_recovery_and_dirty_scope` | `test_dr007_dirty_startup_scoping_rollover_mode_toggle_and_unreadable_journal` | History itself changes the test |
| 5 | `overflow_open_bucket_deadlock` | `test_recovery_self_heals_preexisting_unclosed_1d_corrupted_and_startup_fence` | Passes with history; only the open bucket is left |
| 5 | `signalr_recovery_f03` | `test_f03_rest_out_of_window_bar_during_recovery_quarantined_and_degrades` | History itself changes the test |
| 5 | `tm_table_packet2b_scoped_recovery` | `test_active_writer_drain_timeout_global_takeover_and_age_gap_rule` | History itself changes the test |
| 5 | `tm_table_packet2b_scoped_recovery` | `test_dirty_startup_r8_r9_u_direct_union_u_omitted_and_coupled_retirement` | History itself changes the test |
| 5 | `tm_table_packet2b_scoped_recovery` | `test_g4_round2_dirty_inventory_batch_journal_and_bounded_takeover` | History itself changes the test |
| 6 | `daily_alignment_and_orphan_repair` | `test_dr004_epoch_bound_single_flight_and_4_exit_publication_fence` | Only the start value *unknown*; no startup in the test |

## Evidence

`C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-e7-evidence`: `MANIFEST.sha256` has SHA-256 `2bc7d2fd5481393b70ba11d0bb116e578b8989caa0d374b1da824e7578afc80d` and 25 entries. The folder is temporary. `settled_history.py` is the helper, `conftest.py` switches it on and records the events, `trial.diff` is the trial fence, `runs` has the output. `restore-and-publication` has the two reproductions of the review findings on revision 8.
