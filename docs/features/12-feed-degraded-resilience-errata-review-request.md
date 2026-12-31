# Scoped Design Review Request: Feature 12 Errata for P1-A1 and P1-A2

You are the independent reviewer from cycle `TP-20261230-01`. Round 3 returned `APPROVE_WITH_CHANGES` for P1-A1 and P1-A2, each with one correction. These are the two corrections, as two independent patches on v4.

**Please give two separate verdicts.** P1-A1 can be approved without P1-A2. This is not another review of the whole v4: it stays `ESCALATED`, and its other findings are neither changed nor resubmitted. The Owner asked for this scoped review. **A design approval does not authorize implementation.**

## 1. What to review

Folder: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`

| Item | File | SHA-256 |
|---|---|---|
| **Erratum P1-A1**, DR-NEW-008 | `12-feed-degraded-resilience-erratum-p1-a1.patch` | `8685551e7614e96a729b669c1e4ae90837d0c00f726269f20862bb6dad20f369` |
| **Erratum P1-A2**, DR-NEW-009 | `12-feed-degraded-resilience-erratum-p1-a2.patch` | `b147d20ffa0ca97a5a8f1e90187f7c47ed3d0cb34b19911852337458d7ec6834` |
| SPEC v4, base, unchanged | `12-feed-degraded-resilience-spec-candidate-v4.md` | `928664c462d13819c47d210411e047c7c3f8a884f6121cfd55d620df701a7447` |
| PLAN v4, base, unchanged | `12-feed-degraded-resilience-plan-candidate-v4.md` | `1e868a3287ec42eba0cb5d0e5f587692e0c235a32b3f48c3809e348e9595a84f` |

- **Code baseline:** `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`
- **Round 3 report:** `C:\Users\Admin\Downloads\TP-20261230-01-feed-degraded-resilience-final-review-round-3.md`
- Each patch starts with its base hashes, changed clauses, finding and evidence.

To check a patch, copy the two v4 files into the same relative path of an empty folder and run there:

```text
git -c core.autocrlf=false apply 12-feed-degraded-resilience-erratum-p1-a1.patch
```

| Applied | SPEC SHA-256 | PLAN SHA-256 |
|---|---|---|
| P1-A1 only | `fd2ea4d8d52989ea3f21094b055844e391326b44508b04aaa704f2d1570a570c` | `831e5b2656a2740f57cee031741de15f8e652d884a2548eb1f43f4456d2db669` |
| P1-A2 only | `a941eb947eff838818ef2968a84ef3d9f7878f7fe85189688f93cfe327985992` | `7e6d481cd2e6dd77e027b55509343eb1135779b998a08e42562981818c8c3918` |
| Both, in either order | `68d418e11959799553aaba7b5ad747fdbfe39e6d042dab235ab5a75726fc7c5b` | `b6162c1e0466e5f2ded8cd4f01b7658e50faf2333dfb1654b52ebac8c2ef9959` |

## 2. How each correction answers the finding

| Your requirement | Answer | Clause |
|---|---|---|
| **DR-NEW-008** | | |
| Existing order: quality, SQLite, stamp, journal | Stated level by level, with `LFS:1986-1988` and `:2018-2027` | SPEC 5.3 |
| Never hold the journal and ask for an earlier lock | Explicit rule; step 0 only takes a snapshot | SPEC 5.3 |
| Existing proof boundary, all identities checked again | Same helpers and receipt; retirement checks again | SPEC 5.3 |
| No async read in the critical section | Synchronous read under the quality lock, before SQLite, to match the file lock order of the writer | SPEC 5.3 |
| Concurrent case in V-3a | Forced pause and random interleavings; newer evidence survives | PLAN P1-A1, V-3a |
| **DR-NEW-009** | | |
| Existing fields stay operational; projection is added | Field table for REST and WebSocket | SPEC 5.5 |
| Only labels read the new fields | Reader table; INV-19 | SPEC 5.5, 11 |
| 60 s bound to the retry and generation | Start, binding and every end condition | SPEC 5.5 |
| REST, full and partial status, on and off the pane | Test table | PLAN P1-A2, V-1b |
| O-6 with the real alert service and a fake Telegram | A1 against A1+A2, same input | SPEC 2, PLAN P1-A2, V-1b |

**Two details beyond your text,** both needed to make the correction work:
1. A status without the new fields clears the old ones. `App.tsx` merges field by field, so an old `LIVE` would otherwise stay on screen.
2. A change of the published state alone advances `status_seq` and is sent. Otherwise the end of the 60 s would not reach the browser.

## 3. Evidence

| Strength | P1-A1 | P1-A2 |
|---|---|---|
| **Run** on baseline code with a prototype of the change | v4 order deadlocks; corrected order does not; 5 of 5 later changes refused; 1,381 random rounds | v4 fields start refreshes that the baseline suppresses; additive fields do not; 11 replays equal; 9 end conditions |
| **Read in code only** | Static scan of 31 journal-lock blocks | Field merge in `App.tsx` |
| **To run on the implementation candidate** | V-2, V-3a, five F03 tests, source-replacement and journal-first tests, full suite | V-1b, including the real alert service, label, REST at start and full suites; P1-A1 merged first |

**Limits.** The random rounds cover journal retirement and newer journal entries, not concurrent fence retirement or bar writes. The replays use simulated ticks and REST. The real alert service was not run.

**Artifacts** on the same host, temporary folder: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\v41-evidence\`. `SHA256SUMS.txt` has SHA-256 `17525609849c1970c70a11afd69fe21045b71a6abf151aa06aeaf554fc682235`.

| File | Content |
|---|---|
| `lock41.py`, `lock_v4.txt`, `lock_fix.txt`, `lock_stress.txt` | Lock order |
| `journal_scan.py`, `journal_scan.txt` | Static scan |
| `mkfe.py`, `wire_ui.txt` | Browser components; the listed failure is the v4 format, as intended |
| `mk_a2w.py`, `a2w_from_a2p.patch`, `parity_w.py`, `cmpw.py`, `wire_parity.txt`, `wire\` | Additive fields and replays |
| `carry.py`, `carry.txt` | 60-second display exception |

## 4. Not changed, for your decision

Your round 3 answer 3 says that contradicting evidence must be cleared by a closed bar written **after** the fault, not by one that was already stored. SPEC 5.5 only says "stored and `COMPLETE`". The Owner limited this submission to DR-NEW-008 and DR-NEW-009, so the text is unchanged. Please say whether this must be corrected before the P1-A2 Task Packet, or can be a condition of V-1b.

## 5. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 6. What to return

1. **P1-A1:** `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`, and whether DR-NEW-008 is closed.
2. **P1-A2:** the same for DR-NEW-009, plus your answer to section 4.
3. The hashes and `HEAD` you saw, and whether both patches apply.
4. New findings only if these patches cause them, with `file:line` and the smallest sufficient change.
5. For each packet, in three separate columns: Task Packet can be written; checks before merge; Owner authorization (**not given**).
