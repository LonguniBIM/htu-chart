# Scoped Design Review Request: Feature 12, P1-A2 Revision 3

You are the independent reviewer from cycle `TP-20261230-01`. Your review of revision 2 closed DR-NEW-010 and left one point open: **a restart could release a fault without proof.** This patch closes that point and adds the matching V-1b sequence.

**Please review only the restart clause and its V-1b cases, then give the design verdict for P1-A2.** P1-A1 is approved and unchanged. The whole v4 stays `ESCALATED` at 3/3. **A design approval does not authorize implementation.**

## 1. What to review

Folder: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`

| Apply order | File | SHA-256 |
|---|---|---|
| Base | `12-feed-degraded-resilience-spec-candidate-v4.md` | `928664c462d13819c47d210411e047c7c3f8a884f6121cfd55d620df701a7447` |
| Base | `12-feed-degraded-resilience-plan-candidate-v4.md` | `1e868a3287ec42eba0cb5d0e5f587692e0c235a32b3f48c3809e348e9595a84f` |
| 1, reviewed | `12-feed-degraded-resilience-erratum-p1-a2.patch` | `b147d20ffa0ca97a5a8f1e90187f7c47ed3d0cb34b19911852337458d7ec6834` |
| 2, reviewed | `12-feed-degraded-resilience-erratum-p1-a2-r2.patch` | `15c8471d3a84b395d8b9cfaa75111083c5a9a2c05ee55acfae9ffffa3be2107d` |
| **3, to review** | `12-feed-degraded-resilience-erratum-p1-a2-r3.patch` | `d5f9aa104f9532c9d07ca4992eb4e8426f9eda563d9e71103951686c885fa156` |
| At any point, approved | `12-feed-degraded-resilience-erratum-p1-a1.patch` | `8685551e7614e96a729b669c1e4ae90837d0c00f726269f20862bb6dad20f369` |

**Code baseline:** `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`

| State | SPEC SHA-256 | PLAN SHA-256 |
|---|---|---|
| Base: v4 + 1 + 2 | `eed41c2794e16b102c31b92f55f85aea3af1ff37f306067223f7ba7d3108c67f` | `f9baaa4713bd8eccbfb28c1c54acb8dff8a727c0825eb7513630ee18ade59e9f` |
| **Result: base + revision 3** | `8a6779805ebc867a6d4bc007ffc4b551e3258e462bd05ce9e86a53462c63c690` | `afa00f85ad1581c49e8373b8d7ab44a1f34f7d639f1800af4790346faed89323` |
| Result with P1-A1 as well | `a1931b406d4300ce680aa71bd0722e4c068bd5c522c9eb4c5a7e85eab9e0d268` | `fcb3a2a49dd47ed02af1c6fda725c73e15829343792b3e33fc24ffe7c288bb4e` |

Copy the two v4 files into the same relative path of an empty Git folder and apply each patch with `git -c core.autocrlf=false apply`.

## 2. What changed

| Your point | Correction (SPEC 5.5) | Evidence so far |
|---|---|---|
| Restart must not release | Clause removed. Neither a restart nor a full pass releases a fault | Your counterexample is reproduced on revision 2: label `LIVE` after the restart. Revision 3 stays `DEGRADED` |
| Keep minute and cause | `feed_fault_ledger.json`, written in the same step that records the fault, removed only after the proving bar is committed | Process killed directly after the fault, and between commit and removal: still blocked |
| Strict order across the restart | The repair counter starts at least at the highest stored fault number | Database had 3, fault had 6: the first repair after the restart gets 7. Without this step it got 4, and its valid proof was refused |
| Stay closed when proof cannot be restored | Ledger missing or unreadable: every earlier in-session minute that the first pass requests is unproven | Missing, damaged and failed write: label stays `DEGRADED`; only minutes in the reply are released |
| Only the exact minute clears | The four conditions of revision 2 are unchanged | See the sequence below |
| Alerts and operation unchanged | Nothing operational reads the ledger | 11 replays against P1-A1, each with a restart: equal, as for revision 2 |

**Why a new file.** For the faults in question, the existing records are not enough: a discarded tick writes no quality issue, the coverage can stay `COMPLETE`, and no record holds a fault number. The file follows the close journal, which the app already writes synchronously with `fsync`.

## 3. The V-1b sequence, run on the prototype

Real feed service and stores, a new process per start. Two bars are stored and `COMPLETE`, then a fault is recorded for both without touching coverage. Another quiet minute keeps the contract operationally `DEGRADED`.

| Step | Coverage of 14:50 | Still blocked | Label, revision 2 | Label, revision 3 |
|---|---|---|---|---|
| Fault, orderly stop, **restart**, first full pass without both minutes | `COMPLETE`, written again from the cache | 14:50, 14:52 | **`LIVE` (wrong)** | `DEGRADED` |
| Second restart, same reply | `COMPLETE`, newer again | 14:50, 14:52 | Not run | `DEGRADED` |
| Reply with 14:50, generation changed | `CORRUPTED`, repair not finished | 14:50, 14:52 | Not run | `RECOVERING` |
| Reply with 14:50, rejected again after the request | `CORRUPTED` | 14:50, 14:52 and others | Not run | `DEGRADED` |
| Reply with 14:50 only | `COMPLETE` | **14:52** | Not run | `DEGRADED` |
| Reply with both | `COMPLETE` | None | Not run | `LIVE` |

The second restart ran in one chain (`r_clean_r3.txt`); the steps after it ran in one process after a first restart (`r_seq_r3.txt`).

## 4. Limits of the evidence

- Prototype on scratch copies of the baseline. **None of this is a V-1b result.**
- The fault in the main sequence is recorded through the ledger call, as in your fault-only fixture. The kill cases use a real rejected tick.
- The test database is only one session old. The app therefore fences older `45m` to `1d` history after a restart. The test removes those fences on both prototypes, because they would hide the difference.
- In the kill, missing-file, damaged-file and failed-write cases, other startup conditions also keep the label `DEGRADED`. There the list of blocked minutes is the evidence, not the label.
- No replay has an open obligation at its restart. In the restart sequences, the operational state was the same on revisions 2 and 3.
- Not run: the batch path across a restart, each other cause, the retry of a failed write, a contract removed and added back, power loss, and the full suites. They are V-1b cases.

**Two consequences to accept or reject**
1. If the provider never returns the minute, or no later pass requests it, that contract's label follows the operational state for the rest of Phase 1. It is not falsely `LIVE`, and no extra request is made for it.
2. If the disk refuses both the write and the removal of the old ledger, **and** the app then stops before a retry succeeds, that one fault is lost. No local record can cover this case.

**Artifacts**, temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\v43-evidence\`. `SHA256SUMS.txt` has SHA-256 `6a8ab9ad6ffbf1a99ab62483d1c84db8a85a35c01a7b4da68a360b1d90b5b29b`.

| File | Content |
|---|---|
| `restart43.py`, `r_*.txt` | Restart sequences; `_r2` is revision 2, `_r3` is revision 3 |
| `r_floor_r3.txt`, `r_nofloor_r3.txt` | Repair counter with and without the restored number |
| `cmp43.py`, `parity_a3x.txt`, `px_a3x_*.json` | Alert comparison with P1-A1 |
| `mk_a3x.py`, `a3x_from_a2x.patch` | Prototype |

## 5. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 6. What to return

1. **P1-A2:** `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. Whether the post-fault release finding is closed at the design stage, and your view on the two consequences in section 4.
3. The hashes and `HEAD` you saw, and whether the patch applies.
4. New findings only if this patch causes them, with `file:line` and the smallest sufficient change.
5. In three separate columns: Task Packet can be written; checks before merge (P1-A1 merged first, then V-1b with the restart sequence and the full suites); Owner authorization (**not given**).
