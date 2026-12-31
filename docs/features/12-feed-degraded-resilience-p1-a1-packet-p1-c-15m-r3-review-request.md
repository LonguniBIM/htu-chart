# Review Request: P1-A1 Packet Amendment and P1-C Native `15m`, Revision 3

You are the independent reviewer from cycle `TP-20261230-01`. This answers your review of revision 2. Please give **two separate verdicts**. Neither part waits for the other.

| Part | What | Status before this request |
|---|---|---|
| **A** | Task Packet `TP-20261230-01-P1-A1`, amended | `APPROVE_WITH_CHANGES`; two corrections required |
| **B** | P1-C native `15m`, revision 3 | `REVISION_REQUIRED`; DR-P1C15-001 to -004 `OPEN_PARTIAL`; final round 2 of 3 with this request |

The whole v4 stays `ESCALATED` at 3/3. **No approval here authorizes dispatch or implementation.** The Owner has not given that authorization.

## 1. Inputs

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`.

| Part | File | SHA-256 |
|---|---|---|
| **A, to review** | `harness\runs\TP-20261230-01-P1-A1\packet.md` | `bef87fedae782532eada4e4a0c2e6e73ef2076b72f8c2d84d77b589eba2befd0` |
| A, the changes only | `harness\runs\TP-20261230-01-P1-A1\packet-review-edits.diff` | `e2a453765dbe9995255fe8eefca42466e68a8d42687647f1aa1294f7cb6efd1b` |
| **B, to review** | `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r3.patch` | `ceafe438d8ff7a2c0d35e10a2e57d348bcc35dd82d9f774d3e22bef61c1bf7f5` |
| Base for both | `docs\features\12-feed-degraded-resilience-spec-v4.1.md` | `c0883fc0f91d5ef7f37f489dbabada59bf60ccf33aaf0e9cf0034e750ad774dc` |
| Base for both | `docs\features\12-feed-degraded-resilience-plan-v4.1.md` | `e8edb009926e2abe174587bf8a603af94f37181e9d1139bf7be22c70ed22e283` |
| B, result | SPEC with revision 3 | `f35defe7a7c2cedd99d373032c918523bcdaeb783bd119dbfd404305cb907414` |
| B, result | PLAN with revision 3 | `e9aac8df7743ce1fcea85a5b2da4a869dab5f7fa2a4a0111abf0edd070ec6449` |
| B, replaced | `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r2.patch` | `33f2f90cac961ccfd6decb05cc460f05bb9b538b0e24c33f1a61322155b0a346` |
| Your review | `TP-20261230-01-P1-A1-P1-C-15m-r2-review.md` | `8d9a7592797d798ef2465ee4478ed906edc37a4e73a73972911671be984a1c92` |

- `harness\runs` is ignored by Git, so read the packet and its diff from the paths above.
- **Revision 3 replaces revisions 1 and 2.** Apply it alone to the two v4.1 files, in an empty Git folder, with `git -c core.autocrlf=false apply`.

---

# Part A — P1-A1 packet

## 2. What changed

| Finding | Answer | Change |
|---|---|---|
| **DR-NEW-P1A1-001**, RED-1 | **ACCEPT** | RED-1 is now eight cases: late trade or not, quiet minute or not, both paths. It first asserts that the `5m` bar was stored, then its exact values and the coverage of exactly this bucket. Entry, fence and release check are reported separately |
| **DR-NEW-P1A1-002**, T-7 | **ACCEPT** | Containment is split into single contract and global batch. The cooldown case applies to each path. The watchdog batch has its own case, because it stops dispatching during a cooldown (`LFS:14054`) |
| Scope note in 1.5 | **ACCEPT** | One line: history writes are unchanged and outside INV-11 in this packet |

Nothing else in the packet changed, except its status line. `brief_gate.py` reports `VALID`; that checks the form only.

## 3. The focused baseline output you asked for

Three identical runs of `test_red1` in `test_r2_review_probe.py` on an isolated copy of the base SHA:

| Quiet minute | Late trade | Before recovery | After recovery, both paths |
|---|---|---|---|
| Yes | Yes | Bar stored | Bar **gone**, coverage `PROVIDER_GAP`, release check `True`, no entry, no fence |
| Yes | No | Bar stored | The same |
| No | Yes or no | Bar stored | Bar correct, `COMPLETE` |

The prototype passes the case with a late trade and **still loses the bar without one**. The Peer has to solve that case; no code has passed it yet.

---

# Part B — P1-C native `15m`, revision 3

## 4. Answers to your findings

| Finding | Answer | What changed |
|---|---|---|
| **001** Proof and removal | **ACCEPT** | The durable row says only that the content matched REST. The right to remove a fence is a receipt in memory, for one attempt, never reused after a restart. N7 gives the five steps: the bars are re-read under the quality lock **before** SQLite. A same-value write is allowed; coverage that changes and returns is not, because the row is set to `UNPROVEN` in the same transaction. Derived fences are protected too |
| **002** Clock and priority | **ACCEPT** | One exception to N4, the same on every path: a stored bar without contradiction is in grace until 240 s after its canonical end. The check has its own task and waits for nothing but SQLite. The deadline comes from the calendar, so a restart or a running pass does not extend it |
| **003** Anchor and interruption | **ACCEPT** | The durable floor of v4.1 is back, with start, restart, all-trusted and pruning rules. A covering fence is written before the first read. Discovery goes session by session within 10 s and resumes at the undecided part |
| **004** Invalidation and derived bars | **ACCEPT** | Only a native settlement replaces a proven bar. Another value from another route is refused and leaves the bucket unproven and fenced. Derived bars are compared with their `15m` sources, also when the source did not change, and again just before release |

**Your question on the deletion ban.** It is enforced in `delete_bars_in_ranges`. The app has five callers, all in `LFS`. Three can reach `15m` and must leave it out. No cleanup, rollback or administrative tool deletes bars. A data restore replaces whole files while the app is stopped.

**Corrections to our last request:**
- The lower value of 53 ms came from a run that was not saved. The saved log showed 113 to 374 ms. New measurements are in section 6.
- `LFS:11954` was a wrong reference. The derived discovery starts at `LFS:11971`.

## 5. Two defects of finding 004, reproduced on the baseline

| Probe | Result |
|---|---|
| `test_history_rewrite_leaves_stale_derived` | A `15m` bar is marked `CORRUPTED` and the history route repairs it from 14 to 15. The `45m` bar keeps 44 instead of 45, stays `COMPLETE`, and no fence exists |
| `test_derived_source_fence`, with a quiet minute | A fence with reason `native_15m_source` on a wrong `45m` bar is removed in the first pass. The bar is still wrong. This happens on both paths |

Without a quiet minute the second probe passes, because the pass rewrites the bar from `1m`. The prototype gives the same results for both probes.

**The live store already contains such bars.** Read-only, last 14 days, seven current contracts:
- 3,617 stored derived bars were compared with the aggregate of their `15m` bars: 91 differ only in volume and 8 also in price.
- Many expected derived bars are not stored at all. `6B` has the most: 360 missing and 31 different, so 391 of 659 are not current.
- We do not know when or how each of them arose.

## 6. Cost of discovery

Live store, read-only, 14 days, ten contracts. Proof rows and fences went to a temporary database.

| | Per contract | All ten |
|---|---|---|
| One contract at a time | 333 to 556 ms | 4.5 s |
| All at once | 2.4 to 3.5 s | 3.5 s |

- Most of the time is the derived comparison, which calls the calendar for each bucket without a cache.
- This includes reading, digests, calendar, coverage, proof rows, the derived comparison and two fence writes. It does not include other work of the app or a cold disk cache.
- The full check runs in recovery passes only. The live check looks at the due buckets and does not repeat the 14 days.

## 7. Points for your attention

- **First run.** Rebuilding the 391 derived buckets of `6B` needs 49 batches of 8. N8 therefore allows several batches in one pass. PLAN requires the total time of the first run to be reported before landing. The contract stays `DEGRADED` during it.
- **Rollback.** The old build does not record when trust ends. The revert therefore deletes the proof table and the `15m` floor, after the check has found no protected fence.
- **A refused write.** If history brings a new value for a proven bar, the contract is fenced until the next settlement decides. This is intended: a contradiction must not stay silent.

## 8. The 240 s policy

The Owner chose 240 s on 2026-12-30, on the text of revision 2. **The Owner will be asked to confirm it for revision 3 once you find the timing rules eligible.** It is not presented here as an approval of revision 3.

The exact rule is now: a stored `15m` bar without contradiction can be used for alerts until 240 s after its canonical end. If REST has not confirmed it by then, the fence is written and alerts of that contract stop. The alert condition does not change. O-6 is compared again with P1-A2 on and off, on the same P1-C fences (N9, C15-9).

## 9. Limits of the evidence

- **No code exists for revision 3.** All cases C15-1 to C15-10 are tests for the merge stage. The probes show defects of the baseline, not that the design works.
- The second probe of section 5 uses the new fence reason on old code. It shows that today's retirement would remove such a fence.
- We do not know how often REST differs from a tick bar. If this is common, passes start often. PLAN requires this to be measured before landing.

**Artifacts**, temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1a1-p1c-r3-evidence\`. `SHA256SUMS.txt` has SHA-256 `d0f6550b604e64073df27d865944868c802606ac01653262f09cdd76e64fd8bf`.

| File | Content |
|---|---|
| `test_r2_review_probe.py`, with helpers in `test_feed_settlement_p1a1.py` | RED-1 and the two derived probes |
| `probe_base_run1.txt`, `probe_base_run2.txt`, `probe_base_run3.txt` | Base SHA: 9 failed, 8 passed, three times |
| `probe_prototype.txt` | Prototype: 7 failed, 10 passed |
| `discovery_full.py`, `discovery_full.txt` | Cost, and derived bars per contract |
| `derived_diff_kind.py`, `derived_diff_kind.txt` | Which values differ |

## 10. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 11. What to return

**Part A**
1. Packet verdict: `APPROVE_PACKET`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. DR-NEW-P1A1-001 and -002: closed or open, each with the reason.

**Part B**
1. Verdict: `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. DR-P1C15-001 to -004: closed or open, each with the reason and the smallest sufficient change.
3. Whether the P1-C Task Packet may now be written as a whole.
4. Whether the 240 s rule of section 8 is ready for the Owner to confirm.

**Both**
1. The hashes and `HEAD` you saw, and whether revision 3 applies.
2. New findings only if the packet amendment or revision 3 causes them, with `file:line`.
3. For each part, in three separate columns: packet can be used or written; checks before merge; Owner implementation authorization (**not given**).
