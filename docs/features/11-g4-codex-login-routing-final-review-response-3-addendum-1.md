# G4 Codex Login Routing — Addendum 1 to Response 3

- **Task:** `TP-20261229-02`
- **Adds evidence to:** Spec v6 `979fd1f0…767c`, Plan v5 `e93fc7ba…dded`, response 3 `ecf92d7a…d55c`. These files are **not changed**.
- **Scope:** DR-002 and DR-004 only
- **Why:** Spec v6 section 5 and response 3 section 5 list "forwarding a real request with a real login through the gate" as not tested. The Human then asked for this test (2026-12-29).

---

## E51 — One real request through the box and the gate

**Setup:** codex 0.179.0 in the box (1 byte per second), the existing real ChatGPT login in a pinned AI Quota folder, the options of Spec 3.3, prompt "Reply with the single word OK". The gate checked the address name, login type, tool hash, model and effort, and then forwarded to `https://chatgpt.com/backend-api/codex/responses`. The test gate allowed **one** request at most.

| Observation | Result |
| :--- | :--- |
| Login check in the box, before the request | Account type `chatgpt`, no managed settings, quota call answered |
| Tool hash of the real request | Equal to the hash of the context rehearsal (E47); otherwise the gate would have refused it |
| Requests forwarded / refused by the check | 1 / 0 |
| codex | Exit 0 after 8.7 s. In all tests where the gate refused the request, codex ended with exit 1 |
| Direct outside connections of the program tree | None seen in 40 looks at the connection list |
| codex calls to `chatgpt.com` and `ab.chatgpt.com` past the check | Refused, without harm |
| `auth.json` | Not changed |
| Files left in the test folder | None contains the access token |

**Conclusion:** the service accepted a request that the gate forwarded. The main open risk of the design (Spec R11, Plan section 4) did not occur in this test.

## Limits

- **The details were lost.** The test script stopped with its own error after codex had ended, before it printed the HTTP status, the text of the answer and the token count. Success is concluded from exit 0 with exactly one forwarded request. The test was not repeated, because the Human had allowed one request.
- The check that codex's own output holds no token was lost for the same reason. T30 covers it.
- One short request without a command. Not shown: several requests in a row with a real model, a long review, two parallel passes, npm 0.170.0, a login renewal, and the first read through the gate.
- A throw-away script was used, not harness code. **L5, L4 and L1 stay mandatory** and are not replaced by this test.
- Quota used: one short request.
