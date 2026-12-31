# Final Review Request, Round 2: Feature 12 — Feed `DEGRADED` Resilience (Candidate v3)

You are the independent reviewer from cycle `TP-20261230-01`. Round 1 returned `REVISION_REQUIRED` with 11 open findings. This is **final review round 2 of 3**. Nothing has been implemented.

Decide whether each finding is closed and whether the v3 documents are safe enough to split into Task Packets.

## 1. What to review

All paths are under `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`.

| Item | File | SHA-256 |
|---|---|---|
| SPEC v3 (**review target**) | `12-feed-degraded-resilience-spec-candidate-v3.md` | `18bb8be97d82638e9834352e263e0c1e214ca66e5cc439cded46b0d786cbd80d` |
| PLAN v3 (**review target**) | `12-feed-degraded-resilience-plan-candidate-v3.md` | `5bd6bf159bd6b94fcc187d715a01f7da05bda5528f9f65c68b70fe656c3cc40d` |
| Response to round 1: dispositions, evidence `Y-1`–`Y-9` | `12-feed-degraded-resilience-final-review-response-1.md` | `c0db6035fa230c00f7eaf036755b043b83b4e68544b5acaef6ad64f4ba2e7000` |
| Counter-review: evidence `X-1`–`X-16` | `12-feed-degraded-resilience-counter-review.md` | `bbd1bbb6599ac21a6b8f110ad71ef327c47f33544ec05312f0a1501347797b6e` |
| SPEC v2, unchanged | `12-feed-degraded-resilience-spec-candidate-v2.md` | `fb7a14fc45284ea27dabde518e66c3f74650fbfacecce355a1125cfcf1ae879e` |
| PLAN v2, unchanged | `12-feed-degraded-resilience-plan-candidate-v2.md` | `f497edf6c290c0a13ec0a4ac52de3d0eb7cbe50a81f355fcc1a899a0a609b201` |
| Original v1, unchanged | `12-feed-degraded-resilience-spec-plan.md` | `85637388e8cead7d106dea414eed68070c52a7e80df6bcf0543589ebe9d91047` |

- **Code baseline:** `main` at `ebd6a1d5a8fedf930a6e337b6b39e124c1800391`, unchanged since round 0.
- **Your round 1 report:** `C:\Users\Admin\Downloads\TP-20261230-01-feed-degraded-resilience-final-review-round-1.md`
- **Project rules:** `AGENTS.md`, `docs/WORKSPACE_PROTOCOL.md`

The Feature 12 documents are untracked. Check the hashes and `HEAD` first. If anything differs, say so at the top of your report and state what you reviewed.

A diff of v2 against v3 is the fastest way to see the changes. Sections 1, 2, 8.4 and 13 of the SPEC and section 6 of the PLAN are the same or nearly the same.

## 2. Rules

- **Read-only.** Do not edit, commit, push, restart the app or run a backfill. Put findings in your reply.
- The backend on `127.0.0.1:8001` is live. **Do not call `/api/bars`**: it writes to the live store.
- Open `data/metadata.db` only with `mode=ro`. Run experiments only in a copy outside the repository.
- Do not open `.env` or print credentials or tokens.
- Any order, position or user-hub access in the design is a blocking finding.

## 3. Owner decisions

D1–D10 and O-1–O-5 are in SPEC section 2 and are unchanged. Do not reopen them for preference. Challenge one only if it is unsafe, impossible or contradictory, and show evidence. Implementation approval, the backfill write and removal of the switch remain with the Owner.

## 4. Where each finding is answered

| Finding | SPEC v3 | PLAN v3 |
|---|---|---|
| DR-001 | 4.3, 5.3, 5.4 | P1-A1, P2-B, V-2, V-3a, V-3c |
| DR-002 | 7.2, 7.3, 7.4 | P2-D, V-5c |
| DR-003 | 5.1, 5.2 | P2-B, P2-C |
| DR-004 | 5.4, 8.1, 8.3 | P1-C, P2-E, V-3b |
| DR-005 | 6 | P2-C, V-6a, V-6b |
| DR-006 | 9 | P1-D, P1-B, V-4 |
| DR-007 | 5.5, 10 | P1-A2, section 5, V-1a, V-1b, V-5a–c |
| DR-008 | 11 | Section 4, Appendix A |
| DR-NEW-001 | 4.2, 4.4, 5.5 | P2-B |
| DR-NEW-002 | 9 | P1-D, P1-B |
| DR-NEW-003 | 4.4 | P2-B, P2-C |

## 5. Points to test first

1. **The `1m` status rule (SPEC 5.5).** The rule in v2 would not have worked: it kept healthy contracts `DEGRADED`. The new rule has four conditions and a 30 s grace. Can any real fault pass all four? Look at the places that set `had_gap` in `_recover_single_timeframe_rest`.
2. **Phase 1 alerts (SPEC 5.5).** The alert gate keeps the old gap result while the state becomes `LIVE`. Does any other consumer read the state directly and start alerting? This gate is not in the spike.
3. **Equal path (SPEC 5.3, step 0a).** Are the four checks under the existing lock order enough to mint a repair receipt without a repair?
4. **Phase 1 markers (SPEC 5.4, 8.3).** Is a finite `startup_pending_fences` row with a new reason safe for every current reader and retirement path?
5. **Shared admission (SPEC 6).** Does putting the priority inside the REST client break retries, 401 recovery or paging, or create a deadlock?
6. **Alert ledger (SPEC 7.3, 7.4).** Is there a sequence of retraction, restart and in-progress send that gives two originals, or loses the next real touch?
7. **Reconnect handover (SPEC 4.4).** Is it acceptable that only volume is approximate until the REST check?
8. **Calendar activation (SPEC 9).** Is there a crash point where the active version and the stored data disagree and are trusted?
9. **Rollback (SPEC 10).** Is any state still missing?
10. **Acceptance (PLAN 4).** Can unresolved work or an undelivered alert still produce a pass?
11. **Consistency.** Do SPEC and PLAN disagree anywhere, or does a packet depend on something delivered later?

The planner's own choices are C-1 to C-5 in section 4 of the response. Say so if one contradicts an Owner decision.

## 6. Strength of the evidence

| Strength | Items |
|---|---|
| Reproduced on the baseline in scratch copies | Y-1, Y-2, Y-3, Y-5, Y-6 |
| Spike on prototype code | Y-7, Y-8 |
| Simulated with the real client and a fake server | Y-4, Y-9 |
| Design only, no run | Alert ledger, reconnect handover, calendar activation, watermark, clocks, Phase 1 alert gate |
| Not established | CME hours; real process kill or power loss; busy-hour timing; the writer in F-7 |

**Artifacts,** if you have access to the same host. The folder is temporary and may disappear. Copy files elsewhere before running anything:
`C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\v3-evidence\`

| File | Evidence |
|---|---|
| `r1a.py`, `r1b.py`, `r1_out.txt` | Y-1, Y-2, Y-3 |
| `cap3.py` | Y-4 (script) |
| `r1d.py`, `pad.txt` | Y-5 |
| `inv11b.py`, `invb_0.jsonl` to `invb_4.jsonl` | Y-6 |
| `a2_rule.patch` (difference from the P1-A1 prototype), `a2_v7.py` | Y-7, selected rule |
| `rq_*.txt`, `rv_*.txt`, `rx_30_*.txt` | Y-7 replays: no cause tags; no grace; selected rule |
| `sz_0.txt` to `sz_7.txt` | Y-7, full suite on the selected rule |
| `replay_e6.py`, `e6_a2_*.txt`, `e6_a3_*.txt` | Y-8; `a3` is the rejected variant |
| `adm2.py`, `adm_*.txt` | Y-9 |

If the folder is unavailable, mark the affected claims as unverified rather than rejecting them for that reason alone.

## 7. What to return

1. **Verdict:** `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. **Baseline check:** hashes and `HEAD` you saw.
3. **DR-001 to DR-008 and DR-NEW-001 to DR-NEW-003:** `CLOSED`, `CLOSED_BY_VALIDATION` (name the `V-n` gate) or `OPEN`, with one reason each.
4. **New findings:** ID, severity (P0–P3), section, evidence with `file:line`, failure scenario and smallest sufficient change. Mark whether each blocks all work or one packet.
5. **Answers** to the 11 questions in section 5.
6. **Packet readiness:** ready, ready after a named gate, or not ready, for each packet. State separately whether **P1-A1** and **P1-A2** can start: together they stop the current incident.
7. **Claims you could not verify.**

Separate what you verified in code from what you infer. A finding that belongs to a later packet should not block P1-A1 or P1-A2.
