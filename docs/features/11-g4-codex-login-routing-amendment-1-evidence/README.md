# Evidence for Amendment 1 (DR-002, DR-004)

Throw-away test scripts and their raw output, 2026-12-29. **Not harness code.** Only made-up logins, local receivers and a local fake model were used. No real account, provider or model call.

| Log | Script | Content |
| :--- | :--- | :--- |
| `raw-1-network-box.log` | `a1.py` | Box against receivers on loopback, LAN address and UDP; control, parent, child |
| `raw-2-valid-and-undeclared.log` | `q3.py` | Valid path; model asks for a tool that is not declared |
| `raw-3-local-tool.log` | `q2.py` | Forbidden local tool before and after admission, with controls |
| `raw-4a-gate-setup-siblings.log` | `d3.py` | Control outside the box, gate absent or lost, setup failure, parallel and retry, scripts against the guard |
| `raw-4b-direct-drift-first-read.log` | `d2.py` | codex told to go direct, changed declared tools, wrong address, 0.170.0, first read of 8 KB |
| `raw-6-writes-and-user-folder.log` | `c3.py` | Writes, user folder, direct connection from commands in the box; without the guard |
| `raw-5-login-handover.log` | `t1.py` | Login header from a login helper, made-up logins |

- The scripts load parts of each other (`r1` → `r4` → `n3` → `c1` → `q1` → `q2` → `d3` → `d2`) and contain paths of this PC. `d2.py` also needs a captured request file that is not included, because it lists the user's skills.
- Tracebacks in `raw-4a` come from the test server: the test closes its socket on purpose to remove the gate.
- `d1.py` is an earlier version. Two of its cases were invalid (own mistakes: a missing comparison in the test gate, and an overwritten address). `d2.py` replaces them.
