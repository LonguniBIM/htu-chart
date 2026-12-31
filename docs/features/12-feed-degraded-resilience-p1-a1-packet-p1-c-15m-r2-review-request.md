# Review Request: P1-A1 Task Packet and P1-C Native `15m`, Revision 2

You are the independent reviewer from cycle `TP-20261230-01`. This request has two parts with **two separate verdicts**. Neither part waits for the other.

| Part | What | Status |
|---|---|---|
| **A** | Task Packet `TP-20261230-01-P1-A1` | Design approved by you. Packet text approved by the Owner on 2026-12-30. First independent review of the packet |
| **B** | P1-C native `15m`, revision 2 | Answers DR-P1C15-001 to -004 from your review of revision 1 (`APPROVE_WITH_CHANGES`) |

The whole v4 stays `ESCALATED` at 3/3. **No approval here authorizes dispatch or implementation.** The Owner has not given that authorization.

## 1. Inputs

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`.

| Part | File | SHA-256 |
|---|---|---|
| **A, to review** | `harness\runs\TP-20261230-01-P1-A1\packet.md` | `94f380b0f6495a8e134cab2e845a1bb2d0a4addcfc09cb404546025ad2f10522` |
| Base for both | `docs\features\12-feed-degraded-resilience-spec-v4.1.md` | `c0883fc0f91d5ef7f37f489dbabada59bf60ccf33aaf0e9cf0034e750ad774dc` |
| Base for both | `docs\features\12-feed-degraded-resilience-plan-v4.1.md` | `e8edb009926e2abe174587bf8a603af94f37181e9d1139bf7be22c70ed22e283` |
| **B, to review** | `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m-r2.patch` | `33f2f90cac961ccfd6decb05cc460f05bb9b538b0e24c33f1a61322155b0a346` |
| B, result | SPEC with revision 2 | `d5ca48f0e4bb47d1bfc9e2e0b4258e64000901f9044ddeded958e57dfdb57ae0` |
| B, result | PLAN with revision 2 | `9f625c0186f20ea4469bb313d28d0c47194554ed64038cb6ea1ed2e70fda4be3` |
| B, replaced | `docs\features\12-feed-degraded-resilience-erratum-p1-c-15m.patch` | `53b37c10cdd997293ae69b355c01bf5a6c8a719838892fb82c92bc64b998fc9b` |
| B, your review | `TP-20261230-01-P1-C-15m-independent-design-review.md` | `8c6f02318959539366b28a4d453eb88f0f37052b9573c4922cde6c0815a06125` |

- `packet.md` is ignored by Git, so read it from the path above.
- **Revision 2 replaces revision 1.** Apply it alone to the two v4.1 files, in an empty Git folder, with `git -c core.autocrlf=false apply`.

---

# Part A — Task Packet P1-A1

## 2. What to check

The packet turns the approved P1-A1 design into work for a Peer that sees no other document. Please check that it is complete, consistent with SPEC 5.3 and 5.4, and testable. `brief_gate.py` reports `VALID`; that checks the form only.

**Four points deserve the most attention:**
1. The settlement order and the equal path (1.4) match SPEC 5.3, including the lock order.
2. The exclusion of the settlement set from existing retirement (1.3, item 6). Part B relies on it.
3. The list of write paths covered by the store check (1.5).
4. The RED cases below.

## 3. RED cases were run on the baseline

The Owner asked for this before approval. It changed three rows of the packet.

| Case | Baseline, both paths | What changed in the packet |
|---|---|---|
| RED-1 | Fails only if the bucket contains a quiet minute | The packet expected a leftover entry or fence. In fact the stored `5m` bar is **deleted** and the release check is `True`. A variant without a late trade was added |
| RED-2 | Fails only if the bucket contains a `1m` gap | The gap is now required |
| RED-3 | Fails only if the bucket contains a `1m` gap | The gap is now required |
| RED-4 | Fails as expected | — |
| RED-5 | Fails as expected | — |

- Three runs gave the same result: 12 of 20 test cases fail. The 8 that pass are the variants of RED-1, RED-2 and RED-3 without a gap, which the packet now requires as guards.
- The prototype passes RED-1 (with a late trade), RED-2 and RED-3. It fails RED-4 and RED-5, so no code has yet passed those two. It also loses the `5m` bar in the variant without a late trade.
- RED-5 uses a simulated write that stores nothing.
- The variant without a late trade was run with the P1-C probe, which prints the lost `5m` bar but asserts the `15m` bar.

## 4. One open question for the packet

While tracing Part B we found that the **history route** also marks a bucket `COMPLETE` without a bar. If REST returns some bars of a range but omits one in the middle, `history_service.py:746` records the whole range as `COMPLETE`. We ran this on the baseline: no stored bar, coverage `COMPLETE`.

Packet 1.5 does not name this route. We propose to **leave P1-A1 as it is**: the approved store check covers only the paths that P1-A1 adds or changes. For `15m`, Part B stops relying on `COMPLETE`. For `5m`, the P1-C scan finds a missing bar, but a short tick bar under such a `COMPLETE` stays undetected until Phase 2. Please say if you disagree.

---

# Part B — P1-C native `15m`, revision 2

## 5. Answers to your findings

| Finding | Answer | What changed | Evidence |
|---|---|---|---|
| **001** Fence mutations | **ACCEPT** | The store itself refuses to remove or shorten a native `15m` fence unless every bucket removed is proven. Own reason `native_15m_unproven`; the `15m` part of `storage_reopen` has the same protection. Rollback counts both (N7, SPEC 10) | Source: `:8329` and `:10874` pass no fence IDs. A finite reason that is not known today is treated as any finite fence by all readers |
| **002** Detection without ticks | **ACCEPT** | Clock-driven check, due 60 s after the real close, with a fence deadline of 240 s that does not depend on REST (N6). New proof table, because `COMPLETE` is not proof (N1) | `history_probe.txt`: `COMPLETE` over an omitted bucket, with no bar and with a short tick bar. `run_watchdog_tick` returns early when signed out or after a heartbeat timeout |
| **003** Protection and the repair cap | **ADAPT** | Discovery covers the whole window in every pass and is **not** split into batches; only REST settlement is limited to two sessions. The fence is written before the first request, so an interruption loses nothing (N3 to N5) | 53 to 374 ms per contract for 14 days, up to 321 ms for 45 days, without REST. Three contracts of the live store, read-only |
| **004** Routes and derived bars | **ACCEPT** | Every route traced in PLAN P1-C. The store refuses every `15m` deletion (N2). Derived buckets get a fence before their source changes, and use only proven sources (N8) | `mutation_calls.txt`. Three routes listed in revision 1 cannot reach `15m`: `:11285`, `:11296`, `:11383`. The derived recovery checks `15m` coverage only (`LFS:12270-12290`) |

**Changes against earlier text, for your attention:**
- P1-C now adds one small table. v4.1 said that Phase 1 needs no settlement table.
- For native `15m` fences only, removal can continue after a crash from the durable proof row, without a new REST request. SPEC 5.3 restarts at step 0.
- The `15m` scan floor is computed from the proof table and is not stored separately.
- "Previous expected bucket" in revision 1 was unclear. It now means the bucket that has just closed.

## 6. Life of a native `15m` fence

| Event | State afterwards | If the process dies here |
|---|---|---|
| Bucket closes, bar stored from ticks | No mark yet, at most 60 s | Discovery at startup finds it in the calendar |
| Due, bar stored | `PENDING`, one request | As above |
| Due, no bar stored | Fence at once, recovery pass | Fence remains |
| 240 s after close, not proven | Fence, recovery pass | Fence remains |
| Discovery in a pass | One fence per unproven run, before any request | Fence remains |
| REST differs from the stored bar | Derived fences first, then steps 1 to 3, `PROVEN` | `CORRUPTED` or proven; fences remain |
| `PROVEN` written | Fence still there | Next discovery removes it by the same check |
| Protected removal | Only proven buckets leave; the rest gets a new ID | Transaction is complete or absent |
| Generic removal, scanner, history | Refused | No change |
| Rollback check | Refuses while one is left | Can be repeated |

## 7. Discovery, repair and release

| Situation | Discovery | Repair | Release |
|---|---|---|---|
| All buckets proven | No fence, no request | None | As today |
| More than two unproven sessions | All fenced at once | Two oldest sessions per pass | Refused until the last one is proven |
| Pass interrupted after discovery | Kept | Resumes in the next pass | Refused |
| Discovery itself fails | Not complete | None | Refused, pass failed |
| Change behind the floor, inside 14 days | Found by digest or coverage | As any other bucket | Refused |
| REST never returns one bucket | Stays fenced | Retried with backoff; later buckets continue | Refused until an Owner decision |
| Rate-limit cooldown | Marks and fences still written | Waits | Refused once fenced |
| Derived buckets not rebuilt yet | Own fence | Existing limits per pass | Refused |
| Another contract is blocked | Not affected | Own deadline | Not affected |

## 8. Owner decision: 240 s

**Decided by the Owner on 2026-12-30.** If a tick bar exists but REST has not confirmed it, the fence is written **240 s** after the canonical close, and alerts of that contract stop from then on. Today they would continue.

- The alert condition itself does not change; the new fence triggers it.
- Accepted consequence: for up to 240 s after a close, an alert can use a `15m` bar that REST has not confirmed.
- The rejected alternative was to stop alerts 60 s after the close, before the first request, on every `15m` bar.
- Revision 2 already contains 240 s (N6), so the patch and its hash are unchanged.

Please say whether this conflicts with a rule you have approved, in particular O-6.

## 9. Limits of the evidence

- **No code exists for revision 2.** The proof table, the store rules, the live check and the derived fences are design only. All cases C15-1 to C15-10 are tests for the merge stage.
- The 12-of-12 result in your copy of the earlier evidence belongs to revision 1.
- The times in 003 cover reading and comparing, not writing fences, and come from an idle process.
- We do not know how often a tick bar differs from REST. If this is common, the live check starts a pass at many derived closes. PLAN requires this to be measured before landing.
- A last check of the call list against the PLAN table added several routes, among them late trades, the live tail of history and quarantine calls. None of them needs a new rule.
- The routes come from a syntax-tree search of `backend/app` and reading. Only the history and `1m` recovery routes were run.

**Artifacts**, temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1a1-p1c-r2-evidence\`. `SHA256SUMS.txt` has SHA-256 `763471d35da761388598f58bb1ee9813c33328fb25a24186f76a7705e2285bd0`.

| File | Content |
|---|---|
| `test_feed_settlement_p1a1.py`, `red_base_run1.txt`, `red_base_run2.txt`, `red_base_run3.txt`, `red_prototype.txt` | Part A: RED cases |
| `test_p1c_history_probe.py`, `history_probe.txt` | History route |
| `mutation_calls.py`, `mutation_calls.txt` | Every call that changes bars, coverage or fences |
| `discovery_time.py`, `discovery_time.txt` | Discovery time, second run |

The earlier evidence, with manifest `2a697467046ccadb9bff61c07edbd97426678dac142c4fae8342ee223256efa4`, is unchanged.

## 10. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 11. What to return

**Part A**
1. Packet verdict: `APPROVE_PACKET`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. For each change: the packet section, the reason, and the smallest sufficient text.
3. Your answer to section 4.

**Part B**
1. Verdict for the native `15m` part: `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. DR-P1C15-001 to -004: closed or open, each with the reason.
3. Whether the P1-C Task Packet may now be written as a whole.
4. Whether the decision in section 8 conflicts with an approved rule.

**Both**
1. The hashes and `HEAD` you saw, and whether revision 2 applies.
2. New findings only if the packet or revision 2 causes them, with `file:line`.
3. For each part, in three separate columns: packet can be used or written; checks before merge; Owner implementation authorization (**not given**).
