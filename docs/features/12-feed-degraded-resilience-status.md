# Feature 12: Feed `DEGRADED` Resilience, Status and Order of Work

As of 2026-12-31. No product code of this feature exists yet. **Nothing here authorizes dispatch, implementation or merge.** The Owner gives those in writing, tied to the exact packet hash.

## 1. Work packages

| Package | Design | Packet | What is missing before a Peer may start |
|---|---|---|---|
| **P1-A1** settlement fix | Approved | Version 3, reviewed as `APPROVE_WITH_CHANGES` in version 2 | Focused recheck, then the Owner's approval of the test exceptions X-1 to X-6, of the packet hash, and of the dispatch |
| **P1-A2** published state | Approved (r4) | Not written | P1-A1 merged, then the packet, its review and the Owner's authorization |
| **P1-C** contract-wide flags and `15m` | Approved (r11, 2026-12-31) | Version 8, `APPROVE_WITH_CHANGES`, no open text change before P1-A1 merges | P1-A1 merged, then section 3 |
| **P1-D** calendar rows | Not approved separately | Not written | V-3d and its own design decision. Only the inactive version and mismatch reports |
| **P1-B** backfill | Not approved | Not written | DR-NEW-002 and DR-NEW-007. Only the dry run at first. The write is a separate Owner gate |
| **Phase 2** (P2-A to P2-G) | Not approved | Not written | Phase 1, and the open findings of each package |

The whole v4 stays `ESCALATED` at 3/3 review rounds. The approvals above are scoped to their package.

**Only P1-A1 is next.** Every other package waits for its merge.

## 2. Order

`P1-A1 -> P1-A2 -> P1-C -> P1-D -> P1-B dry run -> Owner gate -> P1-B write -> Phase 2`

While a P1-A1 candidate is in work, the P1-A2 packet may be drafted. P1-A2 and P1-C may not be dispatched, because their Base SHA and test diffs depend on the merged P1-A1.

## 3. P1-C after the merge of P1-A1

1. Pin the merged commit as Base SHA. Refresh the route inventory and line numbers.
2. Run RED-1 to RED-13 and the checks of sections 2.1 and 2.2 of the packet. E6 comes first.
3. Verify the E7 inventory of 69 tests, one entry for each test and parameter set.
4. If this needs a prototype, get a separate Owner authorization first.
5. Freeze the packet, the helper and the exact diffs. Get the independent review, then the Owner's approvals tied to the hash, then the dispatch.

Before P1-C merges: V-3b, V-3d, the full suite, the alert comparison with P1-A2 on and off, the snapshot rehearsal, and all gates of the packet.

## 4. Approved design

Apply the patches to a copy of `12-feed-degraded-resilience-spec-v4.1.md` and `-plan-v4.1.md`. Do not edit those two files.

| Scope | Files, in this order |
|---|---|
| P1-A1 and P1-A2 | Already consolidated in v4.1 |
| P1-C | `12-feed-degraded-resilience-erratum-p1-c-15m-r5.patch` to `-r11.patch` |

- Result for P1-C: SPEC SHA-256 `7fe8bdd098f2aea125728f86216e32baf794c5f6d4e660cd5fa1876aa9935fd7`, PLAN `7416c53c49ca20b47cae42828dcc798bf09ac9b82c7170311b33ce245d074727`.
- The approvals are tied to file hashes. `docs/features/.gitattributes` therefore switches off line-ending conversion for the files of this feature.
- The other `12-*` files are the history: earlier candidates, review requests and trial records. The packets are in the git-ignored folder `harness/runs/`.

## 5. Rules that stay

- 60 s for a missing `15m` bar and 240 s for a stored, unconfirmed one, counted from the canonical close.
- The Phase 1 alert condition does not depend on the displayed `LIVE` label.
- After an interruption, alerts and R04 stay blocked until the bar is rebuilt. After a data restore, they stay blocked until the Owner confirms the start date and closes the contract list.
