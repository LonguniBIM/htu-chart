# G4 Codex Login Routing — Response to Final Review, Round 3

- **Task:** `TP-20261229-02`
- **Answers:** `TP-20261229-02-lightchart-g4-codex-login-routing-final-review-round-3.md` (`REVISION_REQUIRED`, 3 of 3 rounds)
- **Extension:** the Human allowed **exactly one more round, only for DR-002 and DR-004** (2026-12-29)
- **Frozen package of round 3:** Spec v5 `f04c93c7…c88d`, Plan v4 `f70ed59d…9e8c`, response 2 `710342c9…a71d`. All are kept unchanged.
- **Baseline:** `main@fefef959b4e6a660cf197101332d813865479c55`, no tracked change
- **New pair:** `11-g4-codex-login-routing-spec-candidate-v6.md`, `11-g4-codex-login-routing-plan-candidate-v5.md`
- **Status:** `READY_FOR_REVIEW` of DR-002 and DR-004. No code was changed.

---

## 1. Dispositions

| ID | Disposition | What changed | Evidence | Where |
| :--- | :--- | :--- | :--- | :--- |
| DR-002 | **ACCEPT** | The review is right: v5 only filtered what reached the proxy. Now Windows itself keeps the whole codex program tree off the network. The gate is the only way out. Each start has its own gate and its own record. | E39–E42, E44, E46, E48 | Spec 3.3, T22, T26, T28 |
| DR-004 | **ACCEPT** | The tools of the **real** folder are listed before dispatch, by codex itself, with a fake model. In the pass, every real request is checked **before** it is forwarded. | E40, E42, E43, E45, E47, E49 | Spec 3.2, 3.3, T27, T29 |
| DR-005 (interaction) | **ACCEPT** | A `transport` record of the pass's own gate is part of the qualification. Without it there is no reuse and no qualified recovery. | — | Spec 3.7, 3.8, T19, T25 |
| DR-001, DR-003, DR-006 | Kept closed | No change of content. The macOS/Linux form of the first read is removed because of D9. | — | — |

---

## 2. DR-002 — Exclusive Route

| Request of the review | Answer |
| :--- | :--- |
| A real preventive outbound policy for each launch | A Windows job object with 1 byte per second for outgoing traffic, set before the program is resumed. Loopback is not affected. No administrator rights. [Microsoft reference](https://learn.microsoft.com/en-us/windows/win32/api/winnt/ns-winnt-jobobject_net_rate_control_information) |
| A child that does not cooperate | Tested: a grandchild process, and a command ordered by the fake model that ignores the proxy. Both could not connect. **Without the box the same command reached the TLS step** |
| A gate that is not available | Tested: absent, and stopped after the first answer. No outside connection by codex |
| Independent observation | The connection list of Windows, for all programs of the job |
| Evidence for each pass, not for a sibling | One gate, port and random name for each start. A request with the name of another pass was refused |
| Local refusal and `api_key_not_supported` | Both end as `BLOCKED_AUTH`. The local refusal now comes first, in every case |
| An existing upstream proxy | Out of scope; the preflight stops |

---

## 3. DR-004 — Capability Before Dispatch

| Request of the review | Answer |
| :--- | :--- |
| Restrictions of the actual context, before dispatch | **Context rehearsal:** real folder, real program, real options, fake model, nothing forwarded. codex lists its own tools |
| Proof that restrictions are enforced, not only configured | **Synthetic rehearsal:** the fake model orders a file write, `apply_patch`, a sub-agent and a direct connection. All failed in both versions |
| Managed or unknown context | Made-up `business` and `enterprise` logins stop in the box by themselves, in both versions |
| Allowed context | Real login and made-up login: same tool list, same hash |
| Drifted context | Old locks, and a catalog with one more tool: refused, **0 requests forwarded** |
| Stop before model invocation even when the rehearsal passed | The gate compares the tool hash of each real request before it forwards it |
| Expected program at launch | Hash checked right before each start |
| Rehearsal without exit to the network | Same box; the gate of a rehearsal has no forwarding at all |

The list from codex itself matters: 0.179.0 has four tools that the request does not name (E43). Checking requests alone would not have shown them.

---

## 4. Decisions of the Human (2026-12-29)

| # | Decision |
| :--- | :--- |
| D8 | The gate may receive the login header in memory, to check a request before it is forwarded. It goes only to the fixed target and is never logged or stored. **This replaces the v5 statement that the harness never sees a token.** |
| D9 | macOS and Linux: the codex route stops, gives the run back and names `--backend agy`. |

The Human also allowed one local test with the real login (E47). It used the box and the fake model. Nothing was forwarded, no quota was used, and `auth.json` did not change.

---

## 5. What Is Not Shown

- **Forwarding a real request with a real login.** The parts work, and the service answers a plain client with a normal 401 (E50). The first real test is L5. If the service does not accept it, the work stops and the design is decided again.
- The refusal by hash. The refusals above used the list of allowed names. T29 covers it.
- UDP, Windows 10 and Windows Server. T26 and the self-test on each PC cover them.
- Very long reviews in which codex may use another service address. The gate refuses it, so the pass stops.
- A real company-managed account.
- A tool that codex would add only locally, between the context rehearsal and the pass, with the same program, folder and options, and without a change in the request. Only the log check would find it.

The tests used throw-away scripts, not harness code. **No model was called and no quota was used in this round.** Besides E47, the real login was used only for the free account and quota calls (E48).

---

## 6. Documents for the Reviewer

1. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-final-review-response-3.md`
2. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-spec-candidate-v6.md`
3. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-plan-candidate-v5.md`

For comparison:

4. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-spec-candidate-v5.md`
5. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-plan-candidate-v4.md`
