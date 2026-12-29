# G4 Codex Login Routing — Response to Final Review, Round 1

- **Task:** `TP-20261229-02`
- **Answers:** `TP-20261229-02-lightchart-g4-codex-login-routing-final-review-round-1.md` (`REVISION_REQUIRED`)
- **Frozen pair of round 1:** Spec v3 `0ce534d4…6d46`, Plan v2 `36ca7206…4b49`. Both are kept unchanged.
- **Baseline:** `main@fefef959b4e6a660cf197101332d813865479c55`, no tracked change
- **New pair:** `11-g4-codex-login-routing-spec-candidate-v4.md`, `11-g4-codex-login-routing-plan-candidate-v3.md`
- **Status:** `READY_FOR_FINAL_REVIEW` (round 2). D6 was decided on 2026-12-29. No code was changed.

---

## 1. Dispositions

| ID | Disposition | What changed | Evidence | Where |
| :--- | :--- | :--- | :--- | :--- |
| DR-001 | **ACCEPT** | A read counts only if the command names a patch copy with an unguessable name, or an absolute path in this frozen tree, **and** the output holds candidate lines. Equal lines from another place never qualify. The 659/659 claim is withdrawn as proof for the new gate. | E27, E28 | Spec 3.5, matrix T9, R7; Plan slices 1, 3 |
| DR-002 | **ACCEPT** | Four account results; the API-key option applies only to exactly `apiKey`. `codex exec` is bound to the ChatGPT address, which refuses an API key. | E24, E25 | Spec 3.2, 3.3, 3.7, T22; slices 1–2 |
| DR-004 | **ACCEPT** | A rehearsal starts the real `codex exec` against a local server and checks the request it would send. Unknown tools stop before dispatch; harmless new log items only warn. L1, L4 and L5 cannot be waived. | E23, E26 | Spec 3.2, 3.5, 3.6, T14, T23, T24; Plan slices 1–4, section 3 |
| DR-005 | **ACCEPT** | The key also covers `codex_room_review.py`, where a pass is accepted. Each codex pass stores its qualification, which is checked on every reuse. | Code `:7427-7467` | Spec 3.7, T19; slice 3 |
| DR-003, DR-006 | Kept | One addition: the dispatch marker is written before the reused files, as asked in the implementation gate. | — | Spec 3.8, T25 |

---

## 2. Why These Mechanisms

**DR-001: a unique file name.** The review is right, and the case is worse than it says: the log has no working folder, and every matching read in 325 old passes used a relative path. A path check alone would therefore refuse almost every good pass. The unique name makes a relative read traceable. No list of commands is needed.

**DR-002: a fixed address, not a forced login method.**

| Option | API key at launch | Stored login | Result |
| :--- | :--- | :--- | :--- |
| Nothing (v3) | Used and billed | Kept | Refused |
| `forced_login_method="chatgpt"` | Stopped | **Deleted** in 0.170.0 and 0.179.0 | Refused; the warning of the review is confirmed |
| Fixed ChatGPT address | Refused by the service, not billed | Kept | **Chosen** |

Limits: the key is still sent to OpenAI, at another address. The address is internal and may change. Then the pass fails; it does not become an API call.

**DR-004: observe `exec` itself.** The request shows version, model, effort, sandbox rules and the full tool list. With today's locks it shows `spawn_agent`; with the new locks it does not. This checks the launch that matters and needs no list of allowed versions (D5). It cannot show tools that depend on the real account, so the log gate stays.

**DR-005: disqualify by code.** An unsafe codex version is written into `codex_launch.py`. That changes the key and refuses all earlier codex passes. A normal codex update does not.

---

## 3. Closure Cases

| Asked for | Test | Run today |
| :--- | :--- | :--- |
| Same lines in a non-frozen copy; success without a read; real read beside failures | T9 | Real read beside failures: E28. Others planned |
| Small, deleted and textless changes | T9 | Planned; rules in Spec 3.5 |
| Unknown account type with the API-key option | T22 | Planned |
| Same path, changed login mode | T22 | Service refusal: E24 |
| Valid matching case | T22, L1 | E24, E28 |
| Drift between app-server and `exec` | T23 | Rehearsal works on three launchers: E23 |
| Unclassified activity and harmless report | T14 | Planned |
| Time-outs cover wrapper and child | T11 | Planned; pass case: E10 |
| Only the gate call changes | T19 | Planned |
| Incomplete or disqualified evidence, both passes reused | T19 | Planned |
| Interruption while reused files are written | T25 | Planned |

---

## 4. New Findings of This Round

| # | Finding | Handling |
| :--- | :--- | :--- |
| NF-6 | **The live `AGENTS.md` reaches the reviewer today**, because the frozen folder is inside the repo. A test repo confirmed it. | Two options in the command; RC-11, T24 |
| NF-7 | **The clean canary case is not clean.** In one small run both codex passes returned `CHANGES_REQUESTED` for wrong results above 28 digits. The finding is true but has no meaning for futures prices. A 4-of-4 codex canary would probably fail. | D6: the case is corrected |
| NF-8 | The codex sandbox cannot read folders made by `tempfile.mkdtemp` with Python 3.14 on Windows. | Rule for the canary; Spec 3.6 |

**Not proven:** E28 is one small run on one PC. E23 did not use company-managed settings. A real ChatGPT login in the Windows credential store stays unverified and is not claimed.

**Quota used in this round:** two two-pass reviews of a tiny repo (about 254,000 input tokens reported in total, about three quarters cached) and two one-word calls (about 28,500 input tokens).

---

## 5. Decision D6

The Human decided: change the clean case so that it is really clean, for both backends, and keep the threshold at 4 of 4.

The case will calculate with `Fraction`. A trial outside the repo gave the same results for all inputs of the existing test and refused both off-tick inputs that the codex passes had reported. No review was run on the changed case, so a pass of the codex canary is not proven.

---

## 6. Documents for the Reviewer

1. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-final-review-response-1.md`
2. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-spec-candidate-v4.md`
3. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-plan-candidate-v3.md`
4. For comparison: `...\11-g4-codex-login-routing-spec-candidate-v3.md` and `...\11-g4-codex-login-routing-plan-candidate-v2.md` in the same folder
