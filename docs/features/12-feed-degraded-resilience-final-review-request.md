# Final Review Request: Feature 12 — Feed `DEGRADED` Resilience (Candidate v2)

You are the independent reviewer from cycle `TP-20261230-01`. Your first report rejected the original draft for packetization with findings DR-001 to DR-008. This is the planner's response and **final review round 1 of 3**. Nothing has been implemented.

Decide whether each finding is closed and whether the v2 documents are safe enough to split into Task Packets.

## 1. What to review

All repository paths are under `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`.

| Item | File | SHA-256 |
|---|---|---|
| SPEC v2 (**review target**) | `12-feed-degraded-resilience-spec-candidate-v2.md` | `fb7a14fc45284ea27dabde518e66c3f74650fbfacecce355a1125cfcf1ae879e` |
| PLAN v2 (**review target**) | `12-feed-degraded-resilience-plan-candidate-v2.md` | `f497edf6c290c0a13ec0a4ac52de3d0eb7cbe50a81f355fcc1a899a0a609b201` |
| Counter-review: dispositions, evidence `X-1`–`X-16`, validations `V-1`–`V-9` | `12-feed-degraded-resilience-counter-review.md` | `bbd1bbb6599ac21a6b8f110ad71ef327c47f33544ec05312f0a1501347797b6e` |
| Original SPEC/PLAN v1, unchanged | `12-feed-degraded-resilience-spec-plan.md` | `85637388e8cead7d106dea414eed68070c52a7e80df6bcf0543589ebe9d91047` |
| Prior decisions on expired fences and `1d` padding | `10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v6.md` | — |

- **Code baseline:** `main` at `ebd6a1d5a8fedf930a6e337b6b39e124c1800391`, the same as your first review.
- **Your first report:** `C:\Users\Admin\Downloads\TP-20261230-01-feed-degraded-resilience-independent-review.md`
- **Project rules:** `AGENTS.md`, `docs/WORKSPACE_PROTOCOL.md`

The Feature 12 documents are untracked. Check the hashes and `HEAD` first. If anything differs, say so at the top of your report and state what you reviewed.

## 2. Rules

- **Read-only.** Do not edit, commit, push, restart the app or run a backfill. Put findings in your reply.
- The backend on `127.0.0.1:8001` is live. **Do not call `/api/bars`**: it writes to the live store.
- Open `data/metadata.db` only with `mode=ro`. Run experiments only in a copy outside the repository.
- Do not open `.env` or print credentials or tokens.
- Any order, position or user-hub access in the design is a blocking finding.

## 3. Owner decisions

D1–D10 are locked. On 2026-12-30 the Owner also approved:

| # | Decision |
|---|---|
| O-1 | P1-C and P1-D are in scope |
| O-2 | The approved `1m` status rule (D7) applies in Phase 1, subject to V-1 |
| O-3 | Alert after the +10 s check, with one correction; a retracted alert frees its zone |
| O-4 | The next `5m` request replaces the separate +30 s check for `5m` (amends D3 for `5m`) |
| O-5 | An alert suppressed after 10 min still counts as the zone's touch |

Do not reopen these for preference. Challenge one only if it is unsafe, impossible or contradictory, and show evidence. Implementation approval, the backfill write and removal of the switch remain with the Owner.

## 4. Response to your findings

| Finding | Disposition | Where | Not adopted as proposed |
|---|---|---|---|
| DR-001 | ADAPT | SPEC 5.3–5.5, 4.3; PLAN P1-A1, P2-B | No new receipt store: the existing paired repair is the logical commit |
| DR-002 | ADAPT | SPEC 7; PLAN P2-D | — |
| DR-003 | ADAPT | SPEC 5.1–5.2; PLAN P2-B, P2-C | No mixed traded/no-trade aggregation: absent sources withhold derived bars |
| DR-004 | ACCEPT | SPEC 8; PLAN P1-C, P2-E | — |
| DR-005 | ADAPT | SPEC 6; PLAN P2-C | No permanently reserved slot |
| DR-006 | ACCEPT | SPEC 9; PLAN P1-D, P1-B | — |
| DR-007 | ADAPT | SPEC 5.5, 10; PLAN P1-A1, P1-A2, section 5 | Phase 1 changes one legacy rule: P1-A2 |
| DR-008 | ACCEPT | SPEC 11; PLAN section 4, Appendix A | — |

## 5. Points where we disagree or added something

Please test these first.

1. **P1-A2 (DR-007).** You asked P1-A to keep all legacy release semantics. X-15 shows that with every blocker cleared the release check returns `True`, yet `6B` stays `DEGRADED` because of empty `1m` minutes. Is this reading of `contract_had_gap` correct, and is the narrow exception in SPEC 5.5 safe?
2. **No new receipt (DR-001).** Is there a crash point in SPEC 5.3 where a reader sees a wrong bar as trusted? Consider a crash between steps 2 and 3 over an existing `COMPLETE` bar, and the reconciliation in 5.4.
3. **Phase 1 without the settlement table.** P1-A1 records results in coverage only. Is anything in SPEC 5.4 impossible until P2-B?
4. **`R04` (SPEC 4.3).** `SETTLING` bars do not refuse, and a `5m` bucket confirmed `ABSENT` after the session no longer refuses. Does either let unverified data through that is blocked today?
5. **Store check (INV-11).** The checker found 29 `COMPLETE` commits without a stored bar across the test suite. Can the check in P1-A1 break a legitimate commit, such as a partial session or the open bucket?
6. **Zone release (SPEC 7.4).** Can releasing a claim cause a repeated alert, given in-flight sends, restart and the separate `REVERSE`, `BREAK` and `UNIFIED` claim groups?
7. **Correction key.** Is a `strategy_version` suffix safe for every reader of the outbox, including history, statistics and cleanup queries?
8. **Look-back requests (SPEC 6).** Can re-reading three hours of `15m` bars every quarter hour create repair churn or repeated corrections?
9. **30-minute deferral deadline (SPEC 8.1).** Could a long 429 cooldown or a maintenance window produce false `STUCK` messages?
10. **Calendar (SPEC 9).** Does the change affect the approved `1d` padding beyond the two named sessions?
11. **Rollback (SPEC 10).** Which state that Phase 2 can create is missing from the table?
12. **Consistency.** Do SPEC and PLAN disagree anywhere, or does any packet depend on something delivered later?

## 6. Strength of the evidence

| Strength | Items |
|---|---|
| Reproduced in scratch copies on the baseline | X-1 to X-9, X-15 |
| Prototype comparison | X-6, X-14 |
| Measured from stored data | X-10, X-13 |
| Simulated with a fake server | X-11, X-12 |
| Calculated only | +21.4 s for the selected queue |
| Not established | The writer in F-7; CME hours for 2027; busy-hour timing; real process kill or power loss |

X-10 has only five relevant cases, and the three lags of about six hours may be delayed replay.

**Artifacts,** if you have access to the same host. The folder is temporary and may disappear. Read them there, but copy them elsewhere before running anything:
`C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\`

| File | Evidence |
|---|---|
| `cr1.py` | X-1 to X-4 |
| `inv11.py`, `inv_0.jsonl` to `inv_4.jsonl` | X-5 |
| `replay_orph.py`, `or_base.txt`, `or_fix.txt` | X-6 |
| `test_al.py` | X-7 to X-9 |
| `e3.py`, `e9.py` | X-10, X-13 |
| `cap.py`, `cap2.py` | X-11, X-12 |
| `replay_rb.py`, `replay_rc.py`, `rb_*.txt`, `rcA.txt` to `rcC.txt` | X-14, X-15 |
| `suite_fix_*.txt` | Names of the prototype failures in PLAN Appendix A |

If the folder is unavailable, mark the affected claims as unverified rather than rejecting them for that reason alone.

## 7. What to return

1. **Verdict:** `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. **Baseline check:** hashes and `HEAD` you saw.
3. **DR-001 to DR-008:** `CLOSED`, `CLOSED_BY_VALIDATION` (name the `V-n` gate) or `OPEN`, with one reason each.
4. **New findings:** ID, severity (P0–P3), section, evidence with `file:line`, failure scenario and smallest sufficient change. Mark whether each blocks all work or one packet.
5. **Answers** to the 12 questions in section 5.
6. **Packet readiness:** ready, ready after a named gate, or not ready, for each packet. State clearly whether **P1-A1** can start.
7. **Claims you could not verify.**

Separate what you verified in code from what you infer. A finding that belongs to a later packet should not block P1-A1.
