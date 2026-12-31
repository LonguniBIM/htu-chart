# Scoped Recheck: P1-C Native `15m`, Revision 5 — N6/N9 Handoff

To the independent reviewer of cycle `TP-20261230-01`. This is the scoped verification you described after final round 3 of 3. **It is not a new full round.**

- **In scope:** the one shared defect left in DR-P1C15-002 and DR-P1C15-004.
- **Not changed:** N2 to N5, N7, N8, the 240 s limit from the canonical end, the Phase 1 alert firing condition, and the independence from the displayed `LIVE` label.
- The whole v4 stays `ESCALATED` at 3/3. **Nothing here authorizes dispatch or implementation.**

## 1. Candidate

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`.

| File | SHA-256 |
|---|---|
| **Patch:** `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` | `5c221520cb22764d474d6b84e933408e9f37264d40dd7c3eca73824f88460d7c` |
| Base: `docs\features\12-feed-degraded-resilience-spec-v4.1.md` | `c0883fc0f91d5ef7f37f489dbabada59bf60ccf33aaf0e9cf0034e750ad774dc` |
| Base: `docs\features\12-feed-degraded-resilience-plan-v4.1.md` | `e8edb009926e2abe174587bf8a603af94f37181e9d1139bf7be22c70ed22e283` |
| Result: SPEC with revision 5 | `84a31c7b06118462f72d1e4c1b428c6e8f6f5871a84502e8e268e7c50594bf4a` |
| Result: PLAN with revision 5 | `c8653705b99e2240e724d7fd35e9a5f967ca1fc8e1b3081a406f9aa4a60c1f11` |
| Replaced: `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r4.patch` | `74ef93e1ad4f32cc63aa5c5de16156cf02c791bd91ee728df6987db5f52e793a` |
| Your review: `TP-20261230-01-P1-C-15m-r4-final-review.md` | `64326f617bfebe80871440b44e0f9a44fc8b33ee7f0f99f38134e76ec8173928` |

Apply revision 5 alone to the two v4.1 files, in an empty Git folder, with `git -c core.autocrlf=false apply`.

## 2. Mapping to the two findings

Your counterexample is correct. We reproduced it on the model of revision 4 in all five readers (section 3).

| Finding | Your requirement | Revision 5 |
|---|---|---|
| **-002**, N6 | A positive answer must not span hold → fence → clear | **Decision version** per contract and mode. It moves when a hold starts and when it ends. A positive answer needs the same version, and no hold, from before the first check until after the last one |
| -002, N6 | Alert permission | Notes the version before the health flags. Checks version, holds, storage flags and time limits after the last read |
| -002, N6 | `R04` admission and publication | `get_journal_fence_state` (`LFS:1505`) returns the journal epoch plus the version. The existing comparisons at `context_service.py:1252`, `:1269`, `:1291` and `:1309` then notice the change. That file does not change |
| -002, N6 | Coverage-only and derived changes | The store takes the hold around every write of a protected fence, an `UNPROVEN` row, or coverage that ends trust |
| **-004**, N9 | Existing fence checks and derived check in one decision | Version and all six stamps are captured **before** the existing release check, on both recovery paths |
| -004, N9 | Check again at `LIVE`, in the existing lock order | Under the scoped stamp lock, then one small lock that is always last. The state changes before they are released. A refusal acts like a refused release check today |
| Both | Invariant and tests | INV-25; C15-9 "Handoff from hold to fence" |

**Two consequences:**
- The hold now also covers the deadline fence and the missing-bar fence. These writes start at 240 s and 60 s, not earlier, so the limits stay the same.
- For a contract or mode that the feed does not track, the time limits do not apply to `R04`, because there is no live check. Holds and version do. Revision 4 did not say this.

## 3. Deterministic test

`test_p1c_r5_handoff.py`. A barrier stops the reader directly after SQLite reported no fence. A writer thread starts the hold, commits the fence and ends the hold. Then the reader goes on.

- The readers are the real methods of the base SHA with the model connected: the alert permission, `R04` admission and publication, `trigger_contract_recovery` and `trigger_recovery`.
- The writer asserts that the hold exists during the commit and is gone afterwards. It also asserts that clock, journal, bar values and all coverage defects are unchanged.
- For the release, every change of the state after the pause is recorded, not only the last one.
- `after_fence_read` is the variant in which the fence commits **before** revision 4 captures its stamps.

**Revision 5:**

```text
RESULT alert r5 none allowed: True
RESULT alert r5 native allowed: False
RESULT alert r5 derived allowed: False
RESULT r04 admission r5 none | fence reads: [False] | passed
RESULT r04 admission r5 native | fence reads: [False, True] | refused: dirty-startup pending verification fence active
RESULT r04 admission r5 derived | fence reads: [False, True] | refused: dirty-startup pending verification fence active
RESULT r04 publication r5 none | fence reads: [False] | passed
RESULT r04 publication r5 native | fence reads: [False] | refused: fence epoch drifted (1 -> 11, has_intent=False)
RESULT r04 publication r5 derived | fence reads: [False] | refused: fence epoch drifted (1 -> 11, has_intent=False)
RESULT release single after_fence_read r5 none | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
RESULT release single after_fence_read r5 native | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT release single after_fence_read r5 derived | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT release single after_all_checks r5 none | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
RESULT release single after_all_checks r5 native | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT release single after_all_checks r5 derived | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT release global after_fence_read r5 none | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
RESULT release global after_fence_read r5 native | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT release global after_fence_read r5 derived | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT release global after_all_checks r5 none | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
RESULT release global after_all_checks r5 native | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT release global after_all_checks r5 derived | states after the pause: ['DEGRADED'] | owner: RECOVERY_OWNED
RESULT crossed read r5 allowed: False
22 passed in 7.26s
```

The state appears twice in the successful runs because the guarded step sets `LIVE` and the existing code then sets it again.

**The same test on the model of revision 4**, the ten cases that show the defect:

```text
RESULT alert r4 native allowed: True
RESULT alert r4 derived allowed: True
RESULT r04 admission r4 native | fence reads: [False] | passed
RESULT r04 admission r4 derived | fence reads: [False] | passed
RESULT r04 publication r4 native | fence reads: [False] | passed
RESULT r04 publication r4 derived | fence reads: [False] | passed
RESULT release single after_fence_read r4 native | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
RESULT release single after_fence_read r4 derived | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
RESULT release global after_fence_read r4 native | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
RESULT release global after_fence_read r4 derived | states after the pause: ['LIVE', 'LIVE'] | owner: LIVE
10 failed, 12 passed in 7.56s
```

The other 12 cases pass on revision 4: controls, the variant after all checks, and the crossed read.

| Identity of the test run | SHA-256 |
|---|---|
| `native15.py` (model; `proto` selects revision 4 or 5) | `ed11b3bd34e58b19cff0bcd87684a3a395bfb56af0d7b102ff1756bb1abe29a5` |
| `trial_wiring.diff` (connection to the base service) | `6c0893c7fe4a012dff7a070a486856fab3eff71c433bdd4653038043d15a4a00` |
| `test_p1c_r5_handoff.py` | `a3417d6fb9ac51d9beddb0ca26865f2105b69984987dafb0c6b6a411f7a55d9e` |
| `test_feed_settlement_p1a1.py` (helpers) | `6a803ac836751e8a371b0ef72bf08c214dcc53c6c2b4b7e5cf27919cba73c1fb` |
| `handoff_r5.txt` (complete output) | `a73202e2ac6d0995d77817e29b24e7a7b7468084217a4b14102d4c8ed5feee64` |
| `handoff_r4.txt` (complete output) | `8661261fa9b383ed2091e7e2861317ad3a93e8eff027f0ecdcf42ab8eec0fb7c` |

Both outputs start with these identities, the patch hash and the base commit.

## 4. Earlier trials on the new model

| Log | Result |
|---|---|
| `regress_deadline.txt` | 13 passed; 2 failed as intended (fence-only rule) |
| `regress_derived.txt` | 20 passed; 1 failed as intended (baseline, old journal entry) |
| `regress_random_1.txt`, `regress_random_2.txt` | 6 passed; 880 permitted alerts, none with wrong data |

**Two earlier tests were corrected.** They started the due write before 60 s and the deadline write before 240 s. With the wider hold this refused too early. The writes now start at 60 s and 240 s, as N6 requires. The expected results did not change.

## 5. Limits

- The model is not an implementation. It has no enforcement inside the store, no clock task, no REST settlement that changes a bar, no process kill and no real alert sender. These remain in C15-6 to C15-10.
- The case with only a coverage change and the case of a failed write are specified in C15-9 and were not run here.
- O-6 with P1-A2 on and off was not run, because no candidate exists. It stays a merge gate, like V-3b and V-3d.

Evidence folder, temporary, on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c-r5-evidence\`. `SHA256SUMS.txt` has SHA-256 `dc7aea19de23340877069e7d949cb2413c2ab31bf3f9ac6815c18c7dfe471737`.

## 6. What to return

1. DR-P1C15-002 and -004: closed or open at design stage, each with the reason.
2. Whether the change affects any closure you already gave (-001, -003, and the closed parts of -002 and -004).
3. Whether the P1-C Task Packet may now be written as a whole.
4. Whether the 240 s rule is ready for the Owner to confirm, together with the two points you named: an alert permitted before the limit may finish after it, and the one fact that can be lost in a crash (N6).
5. The hashes and `HEAD` you saw, and whether revision 5 applies.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
