# Scoped Design Review Request: Feature 12, P1-A2 Revision 2

You are the independent reviewer from cycle `TP-20261230-01`. Your scoped errata review returned `REVISION_REQUIRED` for P1-A2 with two corrections: DR-NEW-010 and the release rule after a fault. This is one patch with both.

**Please review the design of P1-A2 only.** P1-A1 is approved and unchanged. The whole v4 stays `ESCALATED` at 3/3, and its other findings are not resubmitted. **A design approval does not authorize implementation.**

## 1. What to review

Folder: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`

| Item | File | SHA-256 |
|---|---|---|
| **P1-A2 revision 2**, to review | `12-feed-degraded-resilience-erratum-p1-a2-r2.patch` | `15c8471d3a84b395d8b9cfaa75111083c5a9a2c05ee55acfae9ffffa3be2107d` |
| P1-A2 as reviewed, applied first | `12-feed-degraded-resilience-erratum-p1-a2.patch` | `b147d20ffa0ca97a5a8f1e90187f7c47ed3d0cb34b19911852337458d7ec6834` |
| P1-A1, approved, unchanged | `12-feed-degraded-resilience-erratum-p1-a1.patch` | `8685551e7614e96a729b669c1e4ae90837d0c00f726269f20862bb6dad20f369` |
| SPEC v4, unchanged | `12-feed-degraded-resilience-spec-candidate-v4.md` | `928664c462d13819c47d210411e047c7c3f8a884f6121cfd55d620df701a7447` |
| PLAN v4, unchanged | `12-feed-degraded-resilience-plan-candidate-v4.md` | `1e868a3287ec42eba0cb5d0e5f587692e0c235a32b3f48c3809e348e9595a84f` |

**Code baseline:** `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`

| State | SPEC SHA-256 | PLAN SHA-256 |
|---|---|---|
| Base: v4 + reviewed P1-A2 | `a941eb947eff838818ef2968a84ef3d9f7878f7fe85189688f93cfe327985992` | `7e6d481cd2e6dd77e027b55509343eb1135779b998a08e42562981818c8c3918` |
| **Result: base + revision 2** | `eed41c2794e16b102c31b92f55f85aea3af1ff37f306067223f7ba7d3108c67f` | `f9baaa4713bd8eccbfb28c1c54acb8dff8a727c0825eb7513630ee18ade59e9f` |
| Result with P1-A1 as well | `2632fbeb98ae47870a3828ef82143acb50e90203ba0db0fe58f3b0655617c7e3` | `556869b814bae3eec3bf6605fefc9d79d96ebc29ba822ae2b02e29aece36e0ba` |

To check, copy the two v4 files into the same relative path of an empty Git folder. Apply the reviewed P1-A2 patch and then revision 2, each with `git -c core.autocrlf=false apply`. P1-A1 can be applied at any point.

## 2. What changed

| Your requirement | Correction | Clause | Evidence so far | Still to run in V-1b |
|---|---|---|---|---|
| **DR-NEW-010:** isolate label-only messages | Own message type `feed_display` with its own listener and no operational field. P1-A2 adds no `feed_status` | SPEC 5.5, INV-19; PLAN P1-A2 | Real `App`: the reviewed text aborts the running retry and starts a new one; `feed_display` changes the label and does neither. The operational control still restarts the retry | Same on the candidate, with the retry running to its end |
| Keep the boot and sequence checks | Both checked. `feed_display` does not move the operational sequence | SPEC 5.5 | Old sequence and other boot ID ignored. A REST status with the same sequence is still accepted | Reconnect and new boot |
| Label follows the 60 s limit and a new fault | Watchdog tick sends `feed_display` | SPEC 5.5 | Real service: one `feed_display` and no `feed_status` in both cases; none at 59 s | On the candidate, end to end |
| **Release only after the fault** | Four conditions on one repair, per minute | SPEC 5.5 | Reviewed wording releases at once on an old `COMPLETE` bar. The new rule holds through an omitted reply and a changed generation, then releases only the proven minute | Each contradicting cause, single-contract and batch path |
| Name the evidence for "after" | Repair number `fence_seq`, issued before the request, greater than the number stored with the fault | SPEC 5.5 | Read in code; used by the prototype | Fault after the request was sent |
| **O-6:** same alerts on A1 and A1+A2 | Rule unchanged; test made exact | PLAN P1-A2 | 11 replays with the real alert service and a fake Telegram: table below | A **live** close blocked while the label shows `LIVE` |

**Two points to check closely**
1. **A newer `COMPLETE` is not proof either.** A repair records `COMPLETE` again for a minute that it took from the cache and that the reply omitted. This was observed in the test. The rule therefore requires the minute in the repair's own reply.
2. **`feed_display` leaves the operational sequence alone.** The server can advance `status_seq` for an operational change without sending it (`live_feed_service.py:1276-1277`). Moving the mark would make the browser refuse a REST status with that change.

## 3. Alert comparison

P1-A1 against P1-A1 + P1-A2 on the same ticks, REST replies and clock, with a restart in each replay. Real alert engine gate, alert service, outbox and dispatcher; fake Telegram. A test rule proposes one alert for each closed `5m` bar.

| Compared | Result in 11 replays |
|---|---|
| Closes, tags, allow or block decision, permission timeline | Equal |
| Alert result per `5m` close | Equal |
| Telegram messages: number, text, send cycle, order per contract | Equal; 5 to 12 sent per replay |
| `feed_status` messages without the new fields | Equal |
| REST calls | Equal |
| `5m` closes not alerted while the label is `LIVE` and the operational state is not | 16 to 22 per replay |

- **Order between contracts:** in 3 of the 4 two-contract replays, `6A` and `6B` messages of one send cycle changed places. Repeated runs of P1-A1 alone do the same, so the order is not fixed today. The plan now compares the order per contract.
- **Not covered:** all blocked closes above are recovered ones (`RECOVERED_HISTORICAL`). A blocked live close under a `LIVE` label did not occur, so V-1b now requires one.

## 4. Limits of the evidence

- P1-A1 and P1-A2 are prototypes on scratch copies of the baseline. Nothing here is a V-1b result.
- For the old `COMPLETE` test, the fault was recorded directly, without damaging the coverage. In the runs with a really rejected tick, the app marked the minute `CORRUPTED` itself, and the reviewed wording also held.
- No `feed_display` was needed in the 11 replays. The two cases that need it were run separately: 60 s expiry and a fault during a retry.
- The full suites were not run again for this revision.

**Artifacts** on the same host, temporary folder: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\v42-evidence\`. `SHA256SUMS.txt` has SHA-256 `40682073637a7babb3a3e7ff938c7768718cdffc345f7bd64c9d68ce0e604551`.

| File | Content |
|---|---|
| `mkfe42.py`, `label_only.txt`, `ui_suites.txt` | Label-only message in the real `App`. The one listed failure is the reviewed text, as intended |
| `clear42.py`, `clear_a2w.txt`, `clear_a2x.txt` | Release rule: reviewed wording (`a2w`) and corrected rule (`a2x`) |
| `display.txt` | 60 s expiry and a fault during a retry |
| `parity_x.py`, `cmpx.py`, `parity_alerts.txt`, `px_*.json`, `repeat\` | Alert comparison and repeated runs |
| `mk_a2x.py`, `a2x_from_a2w.patch` | Prototype |

## 5. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 6. What to return

1. **P1-A2:** `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. Whether DR-NEW-010 and the post-fault release rule are each closed at the design stage.
3. The hashes and `HEAD` you saw, and whether the patch applies.
4. New findings only if this patch causes them, with `file:line` and the smallest sufficient change.
5. In three separate columns: Task Packet can be written; checks before merge (P1-A1 merged first, then V-1b and the full suites); Owner authorization (**not given**).
