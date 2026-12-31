# Review Request: Spec 12 — Feed `DEGRADED` Resilience

You are the independent reviewer of a **design document**. Nothing has been implemented. Decide whether the spec is correct, complete and safe enough to split into Task Packets.

## 1. What to review

| Item | Value |
|---|---|
| Document | `docs/features/12-feed-degraded-resilience-spec-plan.md` |
| Document SHA-256 | `85637388e8cead7d106dea414eed68070c52a7e80df6bcf0543589ebe9d91047` |
| Code baseline | `ebd6a1d5a8fedf930a6e337b6b39e124c1800391` (`main`) |
| Related approved work | `docs/features/10-feed-recovery-early-close-1d-watchdog-expired-fences-spec-candidate-v6.md`, `docs/features/09-tm-table-feed-stability-plan.md` and its patches |
| Project rules | `AGENTS.md`, `docs/WORKSPACE_PROTOCOL.md` |

The document is untracked, so check the hash first. If the hash or `HEAD` differs, say so at the top of your report and state what you reviewed.

## 2. Rules

- **Read-only.** Do not edit, commit, push, restart the app or run a backfill. Put your findings in your reply.
- The backend on `127.0.0.1:8001` is live. **Do not call `/api/bars`**: it writes coverage and bars to the live store.
- Open `data/metadata.db` only in read-only mode (`mode=ro`). Run any experiment in a copy outside the repository.
- Do not open `.env`, and do not print credentials or tokens.
- The product is strictly read-only market data. Any order, position or user-hub access in the design is a blocking finding.

## 3. Background

Three of seven contracts (`6A`, `6B`, `MYM`) are looping between `DEGRADED` and `RECOVERING`. The Owner works on `5m`, `15m`, `45m`, `135m`, `405m` and `1d`, and wants every future cause of `DEGRADED` handled, not just this incident.

Decisions **D1–D10** in section 2 of the spec are locked by the Owner. Do not reopen them for preference. Do challenge one if it is unsafe, impossible, or contradicts another decision, and show the evidence.

**Not yet approved by the Owner:** packets P1-C and P1-D, and bringing the FX and metals calendar into scope.

## 4. What the evidence is worth

| Evidence | Can you verify it? |
|---|---|
| Code references (`LFS:line`) | Yes, at the baseline commit |
| Database and Parquet counts | Partly. The live data has changed since the 03:44Z snapshot, so expect different numbers |
| Snapshot replays, the prototype and its test results | **Author-reported.** They ran in temporary scratch clones that are not in the repository |
| REST timing and burst results | **Author-reported.** About 30 minutes, outside US market hours, while three contracts were looping |
| Early-close times | Repository data plus third-party calendars. CME's own pages could not be reached |

Judge the root causes from the code. If a conclusion rests only on author-reported evidence, say so and name the test that would settle it.

## 5. Questions to answer

### A. Root causes
1. Do sections 3.1 and 3.6 follow from the code? Is there another path that keeps a contract from being released?
2. Is F-1 correct that `_non_overflow_storage_unhealthy` is never cleared while the app runs? Is F-2 correct for the unreadable-journal flag?
3. F-7 has no established cause. Can you find the path that writes `COMPLETE` without a stored bar?

### B. Consistency with earlier decisions
4. **Expired-contract fences.** On 2026-12-29 the Owner approved keeping existing `Z26` fences (spec 10, `DR-004`). Spec 12 now keeps them too (Non-goals and F-6). Does any packet, invariant or acceptance criterion still delete or alter them, directly or as a side effect? Is F-6 right that the growth cap in `fefef95` starts at 2027-01-01 00:00Z?
5. **`R04` admission.** `_require_no_startup_pending_fences` in `context_service.py` rejects indicator evaluation while fences exist. Do the new release rule, INV-7 and per-timeframe states preserve that protection?
6. **`1d` padding.** Spec 10 anchors `1d` fetch padding to the calendar's session close. What does changing the FX and metals early closes in P1-D do to it, and which tests need to change?

### C. Design safety
7. Can the narrowed release rule (section 4.2) show `LIVE` or send an alert while a required bar is missing or wrong?
8. INV-7 retires the journal entry before the fence. Is every crash point between the bar commit, the coverage commit and the two retirements recoverable?
9. INV-8 clears storage and journal flags without a restart. What must be re-verified first, so that bars lost during the failure are not treated as complete?
10. Is the `NO_TRADE` rule safe? Consider a provider outage, a quiet `15m` bucket, and a late trade after the bucket was settled.
11. Is INV-10 (keep a REST bar that falls outside the calendar) compatible with `resample_complete_buckets`, session bounds and the coverage model?

### D. Timing and alerts
12. Bursts of 14 requests took 12.6 s and 13.9 s. Can the +10 s and +30 s checks overlap? Is the 35 s p95 alert target realistic with "`15m` first" and 4 upstream requests at a time?
13. The +30 s check must reach REST. Could existing coverage or caching turn it into a read of the stored bar?
14. Does BT7H read any `1m` or `5m` data that makes removing that veto unsafe? Does the correction rule work with the existing outbox deduplication?

### E. Plan
15. Are the packets correctly ordered and independently safe to land? In particular, is P1-A safe **before** the state split in P2-B?
16. Is `FEED_AUTHORITY_MODE` a real rollback once P1-B has rewritten bars and P2 has added new states?
17. Of the 18 prototype test failures in section 3.9, are the 15 labelled "old `1m` policy" really policy, or do some protect data integrity?
18. Which failure cause is missing from section 5? Which acceptance criterion could pass while the problem remains?

## 6. Output

Write in English.

1. **Verdict:** `APPROVE`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. **Findings**, most severe first:

| Field | Content |
|---|---|
| ID and severity | `P0` data loss, false alert or compliance breach; `P1` must be fixed before implementation; `P2` fix within the named packet; `P3` optional |
| Location | Spec section, plus `file:line` where code is involved |
| Problem | What is wrong |
| Failure scenario | Specific state or inputs, and the wrong result |
| Evidence | What you checked, marked `verified` or `inferred` |
| Smallest fix | The exact change to the spec |

3. **Answers to questions 1–18**, one or two sentences each. Write "not verified" where that is true.
4. **Claims you could not verify**, and the test that would settle each one.
5. **Packet readiness:** `ready`, `ready after <finding ID>` or `not ready` for each of P1-A, P1-B, P1-C, P1-D and P2-A to P2-G.

Report only problems that would change the design, the plan or an acceptance criterion. Skip wording and style. If you find no blocking problem, say so plainly.
