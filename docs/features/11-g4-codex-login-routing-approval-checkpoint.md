# Lightchart G4 Codex Login Routing — Design Approval Checkpoint

**Task** `TP-20261229-02`  
**State** `APPROVED`  
**Technical verdict** `CONDITIONAL_PASS`  
**Approval source** Long Dang explicitly approved SPEC v6, PLAN v5, Amendment 1 and Addenda 1–3, with GATE-1 through GATE-3, in the [G4 review thread](https://chatgpt.com/c/6b3343c4-3ff8-83ee-9e36-cca6aa2e610b) in direct response to the round 5 approval request. Long directed that implementation and real-model execution remain on hold.  
**Binding review** [Final Design Review, round 5](https://chatgpt.com/library?file_id=libfile_15f7b3232bc8819182a2772c3ebc2dbe&account_id=e05722e4-027b-4883-886b-f3dba7ec5f8c)

## Exact approved design

Reviewed code baseline: `main@fefef959b4e6a660cf197101332d813865479c55`. The named amendments apply to SPEC v6 and PLAN v5 in the order recorded by round 5.

| Document | SHA-256 |
|---|---|
| SPEC v6 | `979fd1f03e868e5d1226f544173ba0cf80bfb3fbb4ce781db5a4b4f98baa767c` |
| PLAN v5 | `e93fc7ba3961ee866f79e4aec178227c69fff40ee3fc705b99a678fe030added` |
| Amendment 1 | `1feb09566f25fc30cb6306629a2edd57a9f79ba7cef4c1c8c382250b9f684acb` |
| Addendum 1 | `6dd1b561c0204a8087ca3171c75835cf6bdd92396be34bd3d2decc85dd134c89` |
| Addendum 2 | `ccbf93dafff96278784a35bb21296fe53b724576205901c96894d85d79e9dc13` |
| Addendum 3 | `17e4213c3f3ddabfe1c0f3b1dca03698f5cf12b4a42a89ffbf43fb12e8b4ac45` |

## Handoff

DR-002 and DR-004 are resolved at design stage. Previously resolved DR-001, DR-003, DR-005 and DR-006 remain closed. The approval is bound to the reviewed candidate, including the Windows containment and per-launch gate, transient credential hand-over under D10, and the verified outer sandbox requirement under D11.

All round 5 conditions carry forward in full.

- **GATE-1** requires the actual harness to prove the DR-002 transport boundary, same-process launch checks, cleanup, credential handling and fail-closed paths before the new Codex launcher is enabled. API-key dispatch remains blocked pending its own qualification.
- **GATE-2** requires the actual harness to prove DR-004 execution and capability controls, full SHA-256 rehearsal matching, and read-only protections before using its reports for G4.
- **GATE-3** requires the independent pinned AGY G4, existing recovery and receipt compatibility, and separately authorized L5/L4/L1 checks before G5 acceptance. A failed mandatory gate blocks acceptance.

The review cycle ends with three default rounds and two individually authorized extensions consumed. The next work package, when separately authorized, is the synthetic harness integration for GATE-1 and GATE-2. Implementation is on hold, and real-model execution has no authorization.
