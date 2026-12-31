# Review Request: P1-C Native `15m`, Revision 4

You are the independent reviewer from cycle `TP-20261230-01`. This answers your review of revision 3 and is **final round 3 of 3** for this amendment.

- **In scope:** DR-P1C15-002 and DR-P1C15-004, both `OPEN_PARTIAL`.
- **Closed at design stage in round 2:** -001 and -003. Section 5 lists what revision 4 adds near them.
- **Not in scope:** the P1-A1 packet. It is unchanged at `bef87fedae782532eada4e4a0c2e6e73ef2076b72f8c2d84d77b589eba2befd0`, the SHA you approved.
- The whole v4 stays `ESCALATED` at 3/3. **No approval here authorizes dispatch or implementation.** The Owner has not given that authorization.

## 1. Inputs

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`.

| File | SHA-256 |
|---|---|
| **To review:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r4.patch` | `74ef93e1ad4f32cc63aa5c5de16156cf02c791bd91ee728df6987db5f52e793a` |
| Base: `docs\features\12-feed-degraded-resilience-spec-v4.1.md` | `c0883fc0f91d5ef7f37f489dbabada59bf60ccf33aaf0e9cf0034e750ad774dc` |
| Base: `docs\features\12-feed-degraded-resilience-plan-v4.1.md` | `e8edb009926e2abe174587bf8a603af94f37181e9d1139bf7be22c70ed22e283` |
| Result: SPEC with revision 4 | `8b16ae90b0968d89b447b5e37d854a1bddf0416a947f0d280b3157c3c2b81683` |
| Result: PLAN with revision 4 | `6eba1e90fc30123d869cb2aac6dea4667fc12a4cb89c5c08f7bb5e47b39b2150` |
| Replaced: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r3.patch` | `ceafe438d8ff7a2c0d35e10a2e57d348bcc35dd82d9f774d3e22bef61c1bf7f5` |
| Your review: `TP-20261230-01-P1-A1-P1-C-15m-r3-review.md` | `5def4735bee0b7721f38ade126111b3026d98ec9d3e66089d70c16ccb21fbc78` |

**Revision 4 replaces revisions 1 to 3.** Apply it alone to the two v4.1 files, in an empty Git folder, with `git -c core.autocrlf=false apply`.

## 2. DR-P1C15-002 — ACCEPT

You were right, and the problem is larger than the 10 s. The alert permission reads SQLite on the event loop. With the store lock held for 1.5 s, that read waited 1.39 s, the whole loop stood still, and the answer was then "no fence". A timer on the same loop would have been late as well.

| You asked for | Revision 4 |
|---|---|
| 240 s as the fail-closed limit, also with a blocked store | **N6, cut-off.** The permission and the release check compare the time with values in memory, before and after their SQLite reads. No timer, task or write is needed. The extra 10 s are gone |
| Released only after durable protection or fresh proof | The values move only after the commit of the fence or after a trust check |
| Storage-outage exception and startup | Stated in N6 and INV-23. Memory is empty at start, so the contract is refused until discovery has finished |
| N1 trust at the deadline; unknown means refused | N1: every decision uses trust, not the state alone |
| Existing `PROVEN` and `UNPROVEN` rows are kept | N1: `PENDING` is inserted only if no row exists |
| Tests | C15-9, extended with every case you listed |

**What N6 does not promise.** An alert permitted before the limit may arrive after it. During an outage the displayed state can be late if the event loop is stopped. One fact can be lost if the process dies during the outage; N6 names it.

## 3. DR-P1C15-004 — ACCEPT

| You asked for | Revision 4 |
|---|---|
| Source proof, source coverage and exact target bound to the removal | **N8, removal table.** Each source row with `revision` and digest, both coverage snapshots, both stamps, the fence IDs and the generation are checked again inside the locks |
| Release tied to the same check | **N9.** The final check and the change to `LIVE` use the same stamps, without a wait in between, at both places (`LFS:14548`, `:15139`) |
| Trigger and startup backstop for a derived close | **N8.** Every derived bucket ends together with a `15m` bucket, so the step that confirms that bucket also checks it. If it does not run, the same 240 s limit refuses. After a restart, discovery repeats it before release |
| Barriers stay until a guarded result | N8: a failed check leaves source and target fences |
| More than eight buckets | See below |

- **Common end:** in 28,420 derived buckets (MES, 6B, MGC, 180 days, five timeframes) none ended apart from a `15m` bucket. PLAN keeps early closes in the cases.
- **More than eight buckets.** All current writers of finite entries write one bucket per entry: `LFS:5294`, `:5497`, `:16605`, `:16838`. Entries are joined only if they overlap (`LFS:12115`). An entry left on disk by an older build is not excluded, and today it would be deferred forever. N8 therefore rebuilds in batches of eight, keeps the whole entry, and removes it only when all its buckets are current.

## 4. Isolated trial

We tried both points in a separate copy of the base SHA before writing revision 4. **It is a model of the rules, not a candidate.**

| Trial | Result |
|---|---|
| SQLite accepts no write from before the 60 s check on; bar stored | Alerts, release and `R04` allowed at 59, 60 and 239 s; refused at 240, 249 and 250 s |
| The same, bar missing | Allowed at 59 s; refused from 60 s |
| Fence-only rule, writes blocked | Alerts still allowed at 240, 249 and 250 s |
| Permission check starts at 239 s, its read returns after 240 s | Fence-only: allowed. Cut-off: refused |
| Restart, also while blocked | Refused until checked; no new grace |
| Changed digest, defective coverage, `UNPROVEN` row | Row unchanged by the 60 s check; fenced at 240 s |
| Proof against deadline fence, 40 times | Both outcomes occurred; alerts were allowed exactly when no fence existed |
| Eight kinds of change between comparison and derived removal | Never removed. One of them changed only a source row and no stamp |
| Contradiction, derived write or coverage change between final check and release | Not released |
| Derived bucket closes between passes, also with a restart | Wrong bar fenced without a recovery pass |
| Ticks close a `45m` bar without coverage | Equal: confirmed, no fence. Different, defective, or source changed meanwhile: fenced |
| Old entry over ten buckets | Baseline: still there after four passes. Trial: 10, 2, 0 buckets left, with a restart between batches |
| Six random runs of 8 s with parallel writers | Alerts were allowed 1012 times, never with an unproven source or a wrong derived bar |

The three failing cases in the logs are intended: two show the fence-only rule and one shows the baseline.

**Three rules came from the trial and from checking revision 3 against the code:**
- The first model registered the bucket and looked for the bar in one step, which needs SQLite. N6 now looks for the bar with a Parquet read only.
- `latest_closed_bucket_end_utc` returns the session opening right after a break. Used directly, it would refuse for 16 minutes after each reopening. N6 therefore uses expected buckets.
- A derived bar closed by ticks has the right values but no coverage. Under the text of revision 3 it was not current, so every derived close would have fenced the contract. N8 now confirms an equal bar and fences only a wrong or defective one.

**The trial does not cover:** native REST and the settlement that changes a bar; the separate clock task; the enforcement inside the stores; the two complete recovery paths, because the final step was called directly; derived timeframes other than `45m`; a real process kill, because a restart was modelled by empty memory; the alert service with a sender. C15-6 to C15-10 cover these before merge.

## 5. Changes that touch closed findings or other rules

- **-001:** the steps for native fences are unchanged. N1 adds that every write of a row or protected fence changes the scoped stamp.
- **-003:** the rules of N3 are unchanged. Discovery now also sets the values of the cut-off.
- **N9:** revision 3 said that the alert permission, the release check and `R04` do not change. Now each has one more reason to refuse. It can never allow something that was refused before.
- **O-6:** the rule that decides whether a signal fires is unchanged, and nothing reads the published state. P1-A2 on and off is compared on the same fences **and** the same cut-off values.
- **Derived writers:** if history or another route is about to change a closed derived bar, the store fences that bucket first (N8). This can stop alerts of a contract that is `LIVE`, until the bar is checked. Without it, INV-24 could become false right after a release.

## 6. The 240 s policy

The Owner chose 240 s on 2026-12-30, on the text of revision 2. The Owner will be asked to confirm it for revision 4 once you find it eligible. It is **not** presented here as an approval of revision 4.

The rule: a stored `15m` bar without contradiction can be used for alerts until 240 s after its canonical end. From that second on, no alert is permitted until native REST has confirmed the bar. This also holds when storage is blocked.

## 7. Limits of the evidence

- No candidate implementation exists. All C15 cases are tests for the merge stage.
- Still to be measured before landing: how often REST differs from a tick bar, the total time of the first run, discovery with a cold cache, and the time without alerts, separately for fences and for the cut-off.

**Artifacts**, temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r4-evidence\`. `SHA256SUMS.txt` has SHA-256 `874d77369cd55808e2a6c7f98730c18332f71e60764e1261f34ab8376a26ae26`.

| File | Content |
|---|---|
| `native15.py`, `trial_wiring.diff` | The model, and its connection to the baseline service |
| `test_p1c_r4_deadline.py`, `test_p1c_r4_derived.py`, with helpers in `test_feed_settlement_p1a1.py` | The trials |
| `trial_deadline_a.txt` | 2 passed, 2 failed as intended (fence-only) |
| `trial_deadline_b.txt` | 11 passed |
| `trial_derived.txt` | 20 passed, 1 failed as intended (baseline) |
| `trial_random_1.txt`, `trial_random_2.txt` | 3 and 3 passed |
| `baseline_checks.py`, `baseline_checks.txt` | Stopped event loop, stamp, and common ends |

## 8. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 9. What to return

1. Verdict: `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. DR-P1C15-002 and -004: closed or open, each with the reason and the smallest sufficient change.
3. Whether -001 and -003 remain closed.
4. Whether the P1-C Task Packet may now be written as a whole.
5. Whether the 240 s rule of section 6 is ready for the Owner to confirm.
6. The hashes and `HEAD` you saw, and whether revision 4 applies.
7. New findings only if revision 4 causes them, with `file:line`.
8. In three separate columns: packet can be written; checks before merge; Owner implementation authorization (**not given**).

If something stays open, please say whether it can be settled as a condition of the Task Packet or needs an Owner decision, because this is the last round.
