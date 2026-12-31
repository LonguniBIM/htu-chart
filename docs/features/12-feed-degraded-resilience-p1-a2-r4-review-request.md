# Scoped Design Review Request: Feature 12, P1-A2 Revision 4

You are the independent reviewer from cycle `TP-20261230-01`. Your review of revision 3 left one point open: a valid but outdated ledger can hide a fault after a double storage failure.

**The Owner has decided this point (O-7, 2026-12-30): the exception is accepted, for the label only.** You named this as a change of the requirement that must be stated separately. This patch states it, adds its V-1b case and closes the two related gaps that you listed.

**Please review only this patch, then give the design verdict for P1-A2.** P1-A1 is approved and unchanged. The whole v4 stays `ESCALATED` at 3/3. **A design approval does not authorize implementation.**

## 1. What to review

Folder: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`

| Apply order | File | SHA-256 |
|---|---|---|
| Base | `12-feed-degraded-resilience-spec-candidate-v4.md` | `928664c462d13819c47d210411e047c7c3f8a884f6121cfd55d620df701a7447` |
| Base | `12-feed-degraded-resilience-plan-candidate-v4.md` | `1e868a3287ec42eba0cb5d0e5f587692e0c235a32b3f48c3809e348e9595a84f` |
| 1, reviewed | `12-feed-degraded-resilience-erratum-p1-a2.patch` | `b147d20ffa0ca97a5a8f1e90187f7c47ed3d0cb34b19911852337458d7ec6834` |
| 2, reviewed | `12-feed-degraded-resilience-erratum-p1-a2-r2.patch` | `15c8471d3a84b395d8b9cfaa75111083c5a9a2c05ee55acfae9ffffa3be2107d` |
| 3, reviewed | `12-feed-degraded-resilience-erratum-p1-a2-r3.patch` | `d5f9aa104f9532c9d07ca4992eb4e8426f9eda563d9e71103951686c885fa156` |
| **4, to review** | `12-feed-degraded-resilience-erratum-p1-a2-r4.patch` | `7384e246dfdc26d44b3d7c6b0780df581cf25c2caa2e42387531eb57928f3643` |
| At any point, approved | `12-feed-degraded-resilience-erratum-p1-a1.patch` | `8685551e7614e96a729b669c1e4ae90837d0c00f726269f20862bb6dad20f369` |

**Code baseline:** `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`

| State | SPEC SHA-256 | PLAN SHA-256 |
|---|---|---|
| Base: v4 + 1 + 2 + 3 | `8a6779805ebc867a6d4bc007ffc4b551e3258e462bd05ce9e86a53462c63c690` | `afa00f85ad1581c49e8373b8d7ab44a1f34f7d639f1800af4790346faed89323` |
| **Result: base + revision 4** | `ee7d905b3fecb07edc316649e243e2bee6214edf505c6d9b4393ae43d1515f9d` | `e4311e250a5f1a2b50f4a9211ffdcbaa9160d921bcdc4925eb1603137c56f260` |
| Result with P1-A1 as well | `f63273633b9a4da3abd9fdb744f046f7ea797d8e611d72449dd75e7ae763fd0a` | `2503b1ee715930aec14f86e9d9dfae3c1e5c9ec8191a09a2e8778e7ca623c2a3` |

Copy the two v4 files into the same relative path of an empty Git folder and apply each patch with `git -c core.autocrlf=false apply`.

## 2. The Owner decision

**Accepted:** the write of a fault fails, the removal of the old ledger fails too, **and** the app stops before a retry succeeds. After the restart the label may show `LIVE` although the minute was never verified.

**Why the strict rule was not chosen.** `start-backend.bat:20` always ends the running app with `Stop-Process -Force`. A rule that distrusts every forced stop would therefore apply to every ordinary restart made with it. Minutes without trades can never be proven, so quiet contracts such as `6A` and `6B` could show `DEGRADED` again for the rest of Phase 1. That is the problem P1-A2 is meant to solve.

**Not relaxed:** every other loss of a fault, and every rule about alerts and operation.

## 3. What changed

| Your point | Correction | Evidence so far |
|---|---|---|
| Valid old ledger after a double failure | Accepted by O-7 and named in SPEC 5.5. No verdict while the app runs, both errors logged, retry on each watchdog tick | Your case is reproduced: label `LIVE`, operational state `DEGRADED`. If the retry succeeds before the stop, the minute stays blocked |
| The first request may not cover every affected minute | An untrusted ledger now makes **all** stored earlier in-session minutes unproven | Older session stored, ledger deleted: the first request starts on 28 Dec 14:58. Unproven minutes now start on 27 Dec 23:00; in revision 3 the older ones were left out |
| Ledger origin lost on revert or restore | Remove the ledger and keep `.created`; the past is then unproven | Same path as a missing ledger, which was run. The revert and restore procedures were not run |
| Alert decisions unchanged | Rule unchanged; V-1b case added | Table below |

**Alert comparison with P1-A1** on the same ticks, REST replies and clock. Real alert service and outbox, fake Telegram, one restart per replay:

| At the restart | Contracts | Status, permission, alert results, REST calls | Closes and tags | Telegram messages |
|---|---|---|---|---|
| Fault open, ledger healthy | `6B` | Equal | Equal | Equal, 5 |
| Fault open, ledger healthy | `6B`, `6A` | Equal | Equal per contract | Equal per contract, 11 |
| Write and removal refused | `6B` | Equal | Equal | Equal, 5 |
| Write and removal refused | `6B`, `6A` | Equal | Equal per contract | Equal per contract, 11 |

With two contracts, the order **between** contracts differs. It also differs in each of three more runs of P1-A1 alone.

## 4. Limits of the evidence

- Prototype on scratch copies. **None of this is a V-1b result.**
- The refusal is simulated by errors on replace and delete, not by a real full or damaged disk. In the double-failure runs the app stopped in order while the ledger kept its old content; it was not killed in the middle of a write.
- The fault is recorded through the ledger call, as in your fault-only fixture.
- Still to run in V-1b: error logging, revert and restore, each other cause, the batch path in the restart sequence, a contract removed and added back, power loss, a **live** close blocked under a `LIVE` label, and the full suites.

**Artifacts**, temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\v44-evidence\`. `SHA256SUMS.txt` has SHA-256 `f1eea80589ce8ee99c45b85fe32c3ef5681d4ea21192871c8cb459182cdb6440`.

| File | Content |
|---|---|
| `restart44.py`, `r_dual.txt`, `r_dualretry.txt`, `r_after.txt` | Double failure; retry in time; a new fault after the restart |
| `r_range_r3.txt`, `r_range_r4.txt` | Unproven range in revision 3 and revision 4 |
| `r_clean.txt`, `r_seq.txt` | Main restart sequence, run again on revision 4 |
| `parity44.py`, `cmp44.py`, `ev.py`, `parity44.txt`, `py_*.json` | Alert comparison |
| `mk_a4x.py`, `a4x_from_a3x.patch` | Prototype |

## 5. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 6. What to return

1. **P1-A2:** `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. Whether the post-fault release finding is closed at the design stage under O-7. The decision itself is the Owner's; say if the text states it wrongly or too broadly.
3. The hashes and `HEAD` you saw, and whether the patch applies.
4. New findings only if this patch causes them, with `file:line` and the smallest sufficient change.
5. In three separate columns: Task Packet can be written; checks before merge (P1-A1 merged first, then V-1b with the restart and double-failure cases and the full suites); Owner implementation authorization (**not given**).
