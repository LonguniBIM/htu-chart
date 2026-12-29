# G4 Codex Login Routing — Response to Final Review, Round 2

- **Task:** `TP-20261229-02`
- **Answers:** `TP-20261229-02-lightchart-g4-codex-login-routing-final-review-round-2.md` (`REVISION_REQUIRED`)
- **Frozen package of round 2:** Spec v4 `ad68b2a1…8bbb`, Plan v3 `a396b263…b96e`, response 1 `358be592…4e24`. All are kept unchanged.
- **Baseline:** `main@fefef959b4e6a660cf197101332d813865479c55`, no tracked change
- **New pair:** `11-g4-codex-login-routing-spec-candidate-v5.md`, `11-g4-codex-login-routing-plan-candidate-v4.md`
- **Status:** `READY_FOR_FINAL_REVIEW` (round 3). D1–D7 are decided. No code was changed.

---

## 1. Dispositions

| ID | Disposition | What changed | Evidence | Where |
| :--- | :--- | :--- | :--- | :--- |
| DR-001 | **ACCEPT** | One designated first read. The file holds a secret that is not in the prompt. The command must be exact and the output must equal the file. Names and paths no longer count as proof. | E35 | Spec 3.5, T9 |
| DR-002, transport | **ACCEPT** | A network gate on `127.0.0.1` limits every pass to two hosts. The API host is refused before a request is sent. The gate sees host names only, never a token. | E32, E34, E38 | Spec 3.3, T22, T26 |
| DR-002, identity | **ACCEPT, narrowed by the Human (D7)** | The guarantee is now: the login **folder** is pinned. Another ChatGPT login in this folder is found after the passes and reported; the review stays valid. | E36, E37 | Spec goal 7, 3.3, section 8 |
| DR-004 | **ACCEPT** | Before dispatch: the real account must have no managed settings; the real program file is found, hashed and started directly; the rehearsal uses a made-up ChatGPT login and the real model catalog, and can reach only the gate. Unknown log items always stop. | E30, E31, E33, E38 | Spec 3.2, 3.5, T23, T27 |
| DR-003, DR-005, DR-006 | Kept closed | Recovery notes of the review are added: findings without the new proof are kept but never qualify; `--consolidate-only` is marked as not qualified. | Code `task_runner.py:3104-3165`, `codex_room_review.py:6616`, `receipt.py:458-509` | Spec 3.8, T25 |

---

## 2. The Three Contracts

### DR-001 — the returned text proves the read

| Case | v4 | v5 |
| :--- | :--- | :--- |
| Name mentioned, lines from another file | Accepted (wrong) | Refused |
| Mixed command with two sources | Partly accepted | Refused |
| Same lines from the live tree | Refused | Refused |
| Link, alias or relative path | Needs path rules | No effect: only the real file holds the secret |

This follows the review's own proposal of a designated bounded read. Free commands stay allowed afterwards. The proof covers the first 8 KB of the candidate. It does not claim a complete review.

### DR-002 — enforced by the network, not by an option

| Situation | Protection |
| :--- | :--- |
| `CODEX_API_KEY` in the environment | Removed for the child |
| API-key login at the check | Stopped by the account type (D4) |
| API-key login put into the folder after the check | Gate refuses `api.openai.com`; pass ends |
| codex ignores the fixed address | Gate still refuses the API host |
| codex ignores the gate | The rehearsal gets no answer: no dispatch. A pass without a gate tunnel is refused |
| Another ChatGPT login in the same folder | Found by comparison, reported (D7). Not shown with two real accounts; a login that is put back before the end is not seen |

The review asked for a source or a discrimination test of the configuration order. E32 is that test for 0.179.0: other addresses and another provider in the login folder, and an address in the environment, had no effect. It was not repeated for 0.170.0. This is why the design does not rest on it: the gate holds whatever address codex chooses.

### DR-004 — what is real and what is synthetic

| Check | Context |
| :--- | :--- |
| Account type, managed settings, config layers, model catalog, quota | **Real** login |
| Program file and hash | **Real**, the same file in all steps |
| Options, tools, sandbox text, use of the gate | Synthetic: made-up login |
| Hosts during the pass | **Real** |

**Scope:** a codex managed by a company is refused, not supported. This is where the synthetic check could be wrong. The tested account has no such settings (E30), so it is in scope. That a managed account is really detected was **not** tested: none was available.

**Remaining limit, stated openly:** if the service gave the real account an extra tool without any setting, the log check would find it only after its use. The sandbox and the network gate still hold in that case. L1, L4 and L5 cannot be waived.

---

## 3. What Was Tested and What Was Not

**Tested on 2026-12-29:** E30–E38 in Spec section 5. Routing, rehearsal and the API-key refusal used made-up logins. E30, E31, E34 (second part), E35, E36 and E38 used the real, existing login; it was not changed.

**Not tested**
- Gate and first read together in one real pass.
- A first read of the full 8 KB or with non-ASCII text.
- Detection of a company-managed account.
- The other-address settings of E32 with 0.170.0.
- Another proxy in front of the gate; a token refresh through the gate.
- Two real accounts in the same folder.
- The changed clean canary case with a model.

The tests T9 and T22–T27 are planned. The trials used throw-away scripts, not harness code.

**Quota used in this round:** one small pass (54,555 input tokens reported) and two one-word calls (28,441) on the real login. The round 2 report did not authorise paid runs, and the Human was not asked separately for these three calls. They are stated here for that reason. The figures are single observations.

---

## 4. Decision

**D7 (Human, 2026-12-29):** pin the login folder, not the account. If another ChatGPT login is found there after the passes, keep the review, warn, and record `account_changed=true`.

---

## 5. Documents for the Reviewer

1. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-final-review-response-2.md`
2. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-spec-candidate-v5.md`
3. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-plan-candidate-v4.md`

For comparison:

4. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-spec-candidate-v4.md`
5. `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\11-g4-codex-login-routing-plan-candidate-v3.md`
