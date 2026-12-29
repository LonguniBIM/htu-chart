# Lightchart G4 Codex Login Routing — Final Design Review, Round 5

**Task** TP-20261229-02  
**Verdict** CONDITIONAL_PASS · **State** AWAITING_APPROVAL  
**Scope** DR-002 and DR-004 only · **Budget** 3/3 default rounds and both individually authorized one-round extensions consumed  
**Review thread** [G4 Codex Login Routing](https://chatgpt.com/c/6b3343c4-3ff8-83ee-9e36-cca6aa2e610b)

## Exact candidate and evidence

The exact candidate is **SPEC v6 + PLAN v5, as amended by Amendment 1 and Addenda 1–3**, in that precedence order. The repository was checked through Desktop Commander on DESKTOP-DBD6QJO (`47cefa77-3894-4706-b9c8-f7cae599bc4a`). The root was `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, branch `main`, HEAD `fefef959b4e6a660cf197101332d813865479c55`. No tracked drift was shown. The prior verdict remains [round 4](https://chatgpt.com/library?file_id=libfile_38b2acd50b60819196f75dd92324c03a&account_id=e05722e4-027b-4883-886b-f3dba7ec5f8c). Administrative evidence checks between rounds 4 and 5 consumed no review budget.

The file paths below are relative to the confirmed repository root. The raw SHA-256 values matched the prior pinned reads.

| Ref | Path | SHA-256 |
|---|---|---|
| S | `docs/features/11-g4-codex-login-routing-spec-candidate-v6.md` | `979fd1f03e868e5d1226f544173ba0cf80bfb3fbb4ce781db5a4b4f98baa767c` |
| P | `docs/features/11-g4-codex-login-routing-plan-candidate-v5.md` | `e93fc7ba3961ee866f79e4aec178227c69fff40ee3fc705b99a678fe030added` |
| A | `docs/features/11-g4-codex-login-routing-amendment-1.md` | `1feb09566f25fc30cb6306629a2edd57a9f79ba7cef4c1c8c382250b9f684acb` |
| A1 | `docs/features/11-g4-codex-login-routing-amendment-1-addendum-1.md` | `6dd1b561c0204a8087ca3171c75835cf6bdd92396be34bd3d2decc85dd134c89` |
| A2 | `docs/features/11-g4-codex-login-routing-amendment-1-addendum-2.md` | `ccbf93dafff96278784a35bb21296fe53b724576205901c96894d85d79e9dc13` |
| A3 | `docs/features/11-g4-codex-login-routing-amendment-1-addendum-3.md` | `17e4213c3f3ddabfe1c0f3b1dca03698f5cf12b4a42a89ffbf43fb12e8b4ac45` |

**Evidence pins.** Under `docs/features/11-g4-codex-login-routing-amendment-1-addendum-{1,2,3}-evidence/`, the three `run/results.json` digests are respectively `b2424e1db5d44ef6076657050fd56bd27b37dadca3ae69e7ca154a85a90fda58`, `918e2e865329bd31df221ff6a63117efaefe28d3b3ca4e7ce4666079eac35ead2` and `977cb1ec2cd16a7f915904bfb0c464d1158ee1fb6e01e43ec777f5d562e34f6e`. Addendum 3 `fixture.diff` is `c823a4d94904957e6737044be0d3d0152fc8e9bd458602d8592e83c0017854fc` and `run/logs.sha256` is `8058e0281cfae1fcd5d4c617fe97e06e033b77cbcd49fcc9edb9e3135f2eded6`.

I independently checked the 104/104 log file hashes against the manifest, the two 52-case result counts and the targeted raw JSON outcomes. I read the successive fixture changes and refreshed the launch, verification, cleanup and production integration seams in the pinned code. The reported run used Windows 11 Home 26H2 build 26300.10251 without elevation, with Codex 0.170.0 and 0.179.0 and the binary and script-host hashes recorded in A1 §3 and A3's result environment. These are saved results of synthetic tests, with matching evidence bytes. They were not replayed by the reviewer. The production harness has not implemented the amended design at this baseline. No real model, real login or provider call was used for this round. The older E51 trial belongs to a superseded design and is not closure evidence.

## Closure matrix

| ID | Planner delta | Reviewer result | Relevant evidence |
|---|---|---|---|
| DR-002 | Replace the rate-limited job with a verified zero-network-capability AppContainer, a per-launch relay, a host gate and qualification after complete cleanup and credential checks. | **RESOLVED_AT_DESIGN_STAGE.** The synthetic evidence establishes a viable preventative transport boundary and meaningful fail-closed qualification checks for the pinned Windows context. | A A1–A4, cases 1–9 and 13; A1 S1–S3, D1–D7; A2 T1–T2, E1–E3c; A3 U1, G1a–G1c. |
| DR-004 | Probe local capabilities in the running reviewer, admit only approved actions, guard script bindings, hold tool fragments and require a validated independent rehearsal record. | **RESOLVED_AT_DESIGN_STAGE.** The evidence discriminates wire-equivalent local capability drift, streamed calls and failed or malformed admissions. Production enforcement remains an implementation gate. | A B1–B6, cases 10–12; A1 S4–S6, C1–C9; A2 T3–T4, F1/F2; A3 U2, G2a–G2f. |

DR-001, DR-003, DR-005 and DR-006 remain resolved at design stage. They were not reopened. No new finding IDs are issued.

### DR-002 — Preventive transport and final qualification

The earlier proxy and rate limit could not establish exclusive routing. A1–A3 replace that premise with Windows isolation and a validated process token before resume, an explicit relay outside the reviewer's authority, a per-launch gate, and process-tree cleanup. Microsoft documents AppContainer as a restrictive execution environment that limits process and child-process access to specifically granted resources. The package shows positive controls reaching denied test receivers and zero deliveries from the corresponding contained processes for the tested paths. It distinguishes this preventive containment evidence from E1's injected outside delivery, which tests the final disqualification rule. D4 records the job terminating after gate loss, and E2 covers the job and the independent container-SID check. [Microsoft AppContainer for legacy applications](https://learn.microsoft.com/en-us/windows/win32/secauthz/appcontainer-for-legacy-applications-) · [Microsoft Windows application isolation](https://learn.microsoft.com/en-us/windows/security/book/application-security-application-isolation)

The pinned folder remains the source of login state under D7. D10 keeps the genuine login outside the reviewer and authorizes only transient hand-over to the fixed destination through the host-side gate. The synthetic helper cases cover a first 401, one renewal, a second 401, refusal when an API-key hand-over is unproved, and no direct fallback. G1a/G1b record 14/15 readable command lines after renewal, zero credential matches and exit 0. Both are disqualified. G1c qualifies at 15/15. The fixture implements this final decision at `launcher.py:159–178`. The App Server reference documents account and quota methods. It does not certify the private upstream route or production credential integration. [Codex App Server](https://learn.chatgpt.com/docs/app-server)

### DR-004 — Enforce local tool eligibility independently of the wire schema

The amendment separates declared tools from the code-mode host's local tools. The first request is held locally until the running process reports its local tool set. Every script is guarded before the model-supplied code runs, and only approved bindings are presented. The gate validates direct calls, assembles fragmented tool items before delivery, and disqualifies a pass with an unanswered delivered call. This is stronger than post-execution log detection. C2/C3 use matching declared tools with a different local capability, with unprotected controls and zero forbidden calls through the protected route. C4–C7 test complete, incomplete, forbidden and inconsistent streamed items. F1 shows that a missing tool result disqualifies even exit 0.

A3 completes the independent admission contract. G2a captures a rehearsal hash and then fails real fixture cleanup. The stale record is removed, no replacement is published, no reviewer is created and zero requests are forwarded. G2b–G2d refuse empty, missing and malformed hashes. G2e qualifies with successful cleanup and a matching independently captured hash. G2f proves a missing expected hash cannot bootstrap from the first request. The checked source validates the record before launch (`launcher.py:42–71`), publishes only after final checks (`:159–178`), and enforces the independent expected hash (`gate.py:81–82`). The fixture's 16-character digest is a test seam. A3 §5 requires the full 64-character SHA-256 in production.

## Consistency and conditions of eligibility

The combined design keeps the cap and reservation order, qualified AGY boundary, evidence-based frozen-source read, interrupted-run accounting and independent AGY/receipt sequence. The new first-read shell form belongs to the verified Windows mode and leaves the read-evidence requirement in place. Per-pass box and gate evidence still binds reuse and recovery to the producing launch. A missing qualification cannot be restored through consolidation alone. Production implementation should use the existing lifecycle seams in `harness/scripts/schema_utils.py:449`, `harness/scripts/codex_room_review.py:1218,3949` and `harness/scripts/task_runner.py:3104`. The design moves credential access and network forwarding into explicitly owned host-side components. The reviewer remains isolated, with writes confined to its designated scratch paths. The D11 `danger-full-access` setting is eligible only when this particular reviewed process is verified inside the outer policy required by A and the addenda.

No pre-approval blocker remains for these two design findings. The conditional pass is limited to the established synthetic feasibility and the documented Windows baseline. The following gates apply before the dependent steps.

| Gate | Owner and success criterion | Blocks and stop action |
|---|---|---|
| **GATE-1 · DR-002 production integration** | Harness implementer. Reproduce containment, positive/negative receiver controls, same-process suspension and token checks, per-launch transport attribution, loss handling, completely readable process inventory, cleanup, synthetic renewal stop conditions and secret non-retention through the actual harness entry points. Unknown or failed enforcement must refuse dispatch. Keep API-key dispatch blocked with `api_key_handover_unproven` until its own qualification. | Blocks enabling the new Codex launcher. On failure, keep the new route ineligible and use qualified AGY only under its existing policy. |
| **GATE-2 · DR-004 production integration** | Harness implementer. Reproduce running-process tool probe, script and direct-call restrictions, streamed-call completion, unanswered-call refusal and valid rehearsal publication with full SHA-256. Verify executed binary and relevant script-host identity for the supported profile. Retain effective approvals, model/effort and tool checks before dispatch or forwarding as applicable. Verify no candidate or user-folder writes under the real outer policy. | Blocks enabling the new launcher and using its reports for G4. On failure, reject the pass or refuse the launch as applicable, and keep the new route disabled for acceptance. |
| **GATE-3 · Existing acceptance sequence** | Coordinator. Preserve recovery/reuse regressions and pinned independent AGY G4 evidence. Before G5, run the separately authorized L5/L4/L1 sequence on the integrated design. L5 must show the real credential hand-over and private upstream route on the new path, with credential handling verified and the prohibited actions denied. L4 keeps 4/4 per backend. L1 requires distinct qualified transport records for both passes. | Blocks G5 acceptance. Failure stops the new path. No direct fallback around the gate and no waiver of the mandatory checks. |

Other Windows builds and newly qualified binaries, real credential-store support, managed contexts, API-key hand-over and live provider/renewal behavior remain within their documented exclusions or gates. No production performance or usage result is inferred from fixture runs. No live check is authorized by this report or by an approval of the design alone.

## Approval handoff and checkpoint

**Approval requested:** Long's explicit design approval of the exact six-document candidate identified above, including D10's in-memory credential hand-over, D11's verified-outer-sandbox boundary and GATE-1 through GATE-3. The current review instruction authorizes this round only. It is not candidate approval, implementation permission or live provider authorization.

| LIGHT receipt | Retrieval calls | Returned UTF-8 bytes | Prior evidence bundles reused / invalidated | Open blockers | Verdict |
|---|---:|---:|---:|---:|---|
| TP-20261229-02/final/5 | 6 | 22245 | 4 / 0 | 0 | CONDITIONAL_PASS |

Boundary: three Desktop Commander retrievals, one local checkpoint retrieval and two official-reference lookups. Counts include returned evidence text only; setup, delivery and prior-turn retrieval are excluded. Reused bundles are the pinned baseline, historical checkpoint, earlier candidate/evidence and unchanged source contracts. No model input, usage or production-runtime measure is inferred.

- **Previous final round:** Round 4, SPEC v6 / PLAN v5 before Amendment 1, REVISION_REQUIRED, DR-002 and DR-004 open. **Current candidate:** exact S/P/A/A1/A2/A3 and evidence identities above.
- **State:** `AWAITING_APPROVAL`. **Latest verdict:** `CONDITIONAL_PASS`. **History:** 3 default rounds and 2 separately scoped one-round extensions completed. Material progress in round 5. No further review rounds authorized by this turn.
- **Open design blockers:** none in the authorized scope. DR-002 and DR-004 resolved at design stage. Previously resolved IDs remain unchanged.
- **Approval:** requested in the delivery message for this exact candidate and these three gates. Await explicit owner approval. Implementation and any actual model usage require separate authorization.
