# Final Review Request, Round 3: Feature 12 — Feed `DEGRADED` Resilience (Candidate v4)

You are the independent reviewer from cycle `TP-20261230-01`. Round 2 returned `REVISION_REQUIRED`. This is **final review round 3 of 3**. Nothing has been implemented, and the Owner has **not** authorized implementation.

**Please give three separate verdicts:** P1-A1, P1-A2, and the whole v4. P1-A2 is submitted as its own scope: SPEC 5.5, PLAN P1-A2, Appendix A and V-1b. An open Phase 2 finding should not hold it back.

## 1. What to review

All paths are under `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`.

| Item | File | SHA-256 |
|---|---|---|
| SPEC v4 (**review target**) | `12-feed-degraded-resilience-spec-candidate-v4.md` | `928664c462d13819c47d210411e047c7c3f8a884f6121cfd55d620df701a7447` |
| PLAN v4 (**review target**) | `12-feed-degraded-resilience-plan-candidate-v4.md` | `1e868a3287ec42eba0cb5d0e5f587692e0c235a32b3f48c3809e348e9595a84f` |
| Response to round 2: dispositions, evidence `Z-1`–`Z-13` | `12-feed-degraded-resilience-final-review-response-2.md` | `93566a3d678bac72cb180f514616ee1ef823356801d926160e2af18f499aa089` |
| SPEC v3, unchanged | `12-feed-degraded-resilience-spec-candidate-v3.md` | `18bb8be97d82638e9834352e263e0c1e214ca66e5cc439cded46b0d786cbd80d` |
| PLAN v3, unchanged | `12-feed-degraded-resilience-plan-candidate-v3.md` | `5bd6bf159bd6b94fcc187d715a01f7da05bda5528f9f65c68b70fe656c3cc40d` |
| Response to round 1: evidence `Y-n` | `12-feed-degraded-resilience-final-review-response-1.md` | `c0db6035fa230c00f7eaf036755b043b83b4e68544b5acaef6ad64f4ba2e7000` |
| Counter-review: evidence `X-n` | `12-feed-degraded-resilience-counter-review.md` | `bbd1bbb6599ac21a6b8f110ad71ef327c47f33544ec05312f0a1501347797b6e` |

- **Code baseline:** `main` at `ebd6a1d5a8fedf930a6e337b6b39e124c1800391`, unchanged.
- **Your round 2 report:** `C:\Users\Admin\Downloads\TP-20261230-01-feed-degraded-resilience-final-review-round-2.md`
- **Project rules:** `AGENTS.md`, `docs/WORKSPACE_PROTOCOL.md`

The Feature 12 documents are untracked. Check the hashes and `HEAD` first. If anything differs, say so at the top and state what you reviewed. A diff of v3 against v4 is the fastest way to see the changes.

## 2. Rules

- **Read-only.** Do not edit, commit, push, restart the app or run a backfill. Put findings in your reply.
- The backend on `127.0.0.1:8001` is live. **Do not call `/api/bars`**: it writes to the live store.
- Open `data/metadata.db` only with `mode=ro`. Run experiments only in a copy outside the repository.
- Do not open `.env` or print credentials or tokens.
- Any order, position or user-hub access in the design is a blocking finding.

## 3. Owner decisions

D1–D10 and O-1–O-5 are unchanged. **O-6 is new:** Phase 1 keeps today's alert condition, even when P1-A2 shows a contract as `LIVE`, and P1-A1 does not wait for P1-A2 or Phase 2. Challenge a decision only if it is unsafe, impossible or contradictory, and show evidence.

## 4. Where each open finding is answered

| Finding | SPEC v4 | PLAN v4 |
|---|---|---|
| DR-002, DR-NEW-006 | 7.3, 7.4 | P2-D, V-5c |
| DR-003 | 4.3, 5.1 | P2-B |
| DR-004 | 5.4, 8.3 | P1-C, V-3b |
| DR-005, DR-NEW-005 | 6 | P2-C, V-6a, V-6b |
| DR-007 | 5.5, 10 | P1-A2, section 5, V-5a–c |
| DR-008 | — | Section 4, Appendix A |
| DR-NEW-002, DR-NEW-007 | 9 | P1-B, V-10 |
| DR-NEW-003 | 4.4 | P2-B |
| DR-NEW-004 | 5.5, INV-19 | P1-A2, Appendix A, V-1b |

DR-001, DR-006 and DR-NEW-001 were closed or gated in round 2. The response lists the small additions.

## 5. Points to test first

**P1-A2**
1. Is there any reader of the published state that changes an alert, tag, write or recovery? The design claims none.
2. Can a fault reach the verdict without opening an obligation? Look at every place that sets `had_gap` in `_recover_single_timeframe_rest`.
3. Is it right that a valid reply clears a failed request but not a rejected tick?

**P1-A1**
4. The five F03 tests that the prototype breaks: is "must pass unchanged" enough to close that gap for the Task Packet?

**Later packets**
5. Alert ledger: is there an order of events that sends an obsolete original or loses the next touch?
6. Permits: can a request keep one across a login, or lose one?
7. Calendar: is there a crash point where the app starts with mixed data?
8. Storage scan: can an old missing bucket end up neither settled nor fenced?
9. Data restore: can the merge bring back an obsolete `PENDING` row or drop a claim?

The planner's own choices are C-6 to C-10 in section 4 of the response.

## 6. Strength of the evidence

| Strength | Items |
|---|---|
| Run on baseline code in scratch copies | Z-1, Z-13 |
| Run on prototype code | Z-2 to Z-6 |
| Run with real stores and process kills, prototype command | Z-12 |
| Simulated with the real REST and login clients, fake server | Z-7 to Z-9 |
| Model only | Z-10, Z-11 |
| Design checked by reading code, no run | Known-empty records, scan floor and its fence, rollback merge |
| Only on the implementation candidate | V-1b, V-2, V-3a–c, V-5a–c, V-6b, V-10 |
| Not established | CME hours, power loss, busy-hour timing, the writer in F-7 |

**Artifacts,** if you have access to the same host. The folder is temporary and may disappear:
`C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\v4-evidence\`

`SHA256SUMS.txt` lists every file; its own SHA-256 is `48f1998c576286113a5ca7148e0836e87de4d0d4d1c611cca004d70049ed02f5`.

| File | Evidence |
|---|---|
| `slowexec.py`, `pair1.sh`, `pair_idle_*.txt`, `pc_tick.txt`, `pc_tick_wait.txt`, `pc_login.txt` | Z-1 |
| `a1_from_base.patch`, `a2_from_a1.patch` | The two prototypes |
| `parity.py`, `parall.sh`, `parcmp3.py`, `parity_result.txt`, `parity\` | Z-3, Z-5 (`a2` is v3's rule) |
| `suite12.sh`, `s4_a1_*.txt`, `s4_a2p_*.txt`, `s4_a2p_final.txt` | Z-4 |
| `inval.py`, `inval.txt` | Z-6 |
| `gate4.py`, `gate4.txt` | Z-7, Z-9 |
| `adm4.py`, `adm4_*.txt` | Z-8 |
| `handover.py`, `handover.txt` | Z-10 |
| `ledger4.py`, `ledger4.txt` | Z-11 |
| `cal4.py`, `cal4_a.txt` (v3 order), `cal4_b.txt` (v4) | Z-12 |
| `scan4.py`, `scan4.txt` | Z-13 |

If the folder is unavailable, mark the affected claims as unverified rather than rejecting them for that reason alone.

## 7. What to return

1. **Three verdicts,** each `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`: **P1-A1**, **P1-A2**, **whole v4**.
2. **Baseline check:** hashes and `HEAD` you saw.
3. **Every open finding:** `CLOSED`, `CLOSED_BY_VALIDATION` (name the `V-n` gate) or `OPEN`, with one reason.
4. **New findings:** ID, severity (P0–P3), section, evidence with `file:line`, failure scenario, smallest sufficient change, and the packet it blocks.
5. **Answers** to the nine questions in section 5.
6. **Packet readiness,** in three separate columns: Task Packet can be written; checks needed before merge or activation; Owner authorization, which is **not given** for any packet.
7. **Claims you could not verify.**

If the whole v4 is still not approvable, please say which packets are approved on their own, so the Owner can decide on a split.
