# Codex Room Review — Pass 2 (Security, Prop Firm Read-Only & Reliability F01–F08 / R01–R06)

Review **strictly read-only** against immutable git commit:
- **Candidate SHA**: `{{CANDIDATE_SHA}}`
- **Base SHA**: `{{BASE_SHA}}`
- **Frozen Snapshot Dir**: `{{FROZEN_SRC_DIR}}`
- **Candidate Diff Patch**: `{{PATCH_PATH}}`

## Changed Files
```text
{{CHANGED_FILES}}
```

## Diff Stat
```text
{{DIFF_STAT}}
```

## Task Packet / Acceptance Contract
{{TASK_PACKET}}

## Mandatory Inspection Instructions
1. Inspect ONLY the immutable frozen snapshot at `{{FROZEN_SRC_DIR}}` and the candidate patch at `{{PATCH_PATH}}` (never read dirty working-tree files outside the frozen snapshot):
   - Read changed files inside `{{FROZEN_SRC_DIR}}` and review the diff in `{{PATCH_PATH}}` (or read-only git inspection if `.git` is available).
   - Check `implementation_plan.md` Audit Findings `F01–F08` and `R01–R06`, plus `AGENTS.md` and `docs/WORKSPACE_PROTOCOL.md` inside `{{FROZEN_SRC_DIR}}`.
2. Verify Prop Firm Hard Read-Only Compliance:
   - Confirm zero `/api/Order/*`, `/api/Position/*`, `/hubs/user`, or order placement paths in backend, frontend, or MCP tools.
3. Verify Security & Reliability Boundaries:
   - `F01`: Loopback/Tailscale bind, caller session + CSRF + Host/Origin validation, zero secret leakage in responses/logs/frontend.
   - `F02`/`F04`/`F05`/`R04`: `(provider, live_mode, contract_id, timeframe)` isolation, OHLCV validation, per-dataset locking + Windows-safe atomic replacement.
   - `F03`/`F07`/`R03`/`R06`: Non-blocking startup, REST timeouts, reconnect reconciliation, durable TTL alert outbox, WS bounded queue.
   - `R01`/`R02`: Backtest `ProcessPoolExecutor` isolation and fail-closed OS/container sandbox for arbitrary Python.
4. Evidence & Reproduction Contract (mandatory for blocking findings):
   - Every finding MUST provide a non-empty `evidence` string (`>= 1` non-whitespace character) citing exact `file:line` or command observation from `{{FROZEN_SRC_DIR}}`.
   - Every `critical`, `high`, or `medium` finding MUST include a non-null `reproduction` object (`{"kind": "pytest" | "vitest" | "static_assert", "command": "...", "expected_failure_pattern": "..."}`) that fails on `{{FROZEN_SRC_DIR}}` (`static_assert` accepts `"arch_check"` or `"grep:<rel_path>:<regex>"`). Blocking findings without a verified failing reproduction are downgraded to `UNSUPPORTED` (non-blocking) during consolidation. Set `"reproduction": null` when no failing reproduction exists (e.g. `low`/`info` findings).
   - For `static_assert` `grep:<rel_path>:<regex>` reproductions, `expected_failure_pattern` MUST be either a literal substring of the matched code line(s) (e.g., `"self.active_contracts.add(contract_id)"`, `"/api/Order/place"`) or `""` (empty string for existence-only regex checks). NEVER put explanatory prose or commentary (e.g., `"Match found: ..."`) in `expected_failure_pattern`; prose fails literal verification and downgrades the finding to `UNSUPPORTED`.
5. Set `"revision_sha": "{{CANDIDATE_SHA}}"` and `"lens": "security_and_invariants"`.
6. Output ONLY JSON conforming to the output schema.
