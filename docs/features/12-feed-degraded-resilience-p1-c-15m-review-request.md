# Scoped Design Review Request: Feature 12, P1-C, Native `15m`

You are the independent reviewer from cycle `TP-20261230-01`. After round 3 you allowed a P1-C Task Packet to be written. Since then, trial runs showed that P1-C as written in v4.1 can leave `15m` bars missing while alerts are on.

**The Owner decided on 2026-12-30 that P1-C must resolve `15m` completely.** The patch adds seven rules to SPEC 5.4, one invariant and nine acceptance cases, and makes them a landing condition for P1-C.

**Please review only this patch, then give the design verdict for the native `15m` part of P1-C.** P1-A1 and P1-A2 are approved and unchanged. The whole v4 stays `ESCALATED` at 3/3. **A design approval does not authorize implementation.**

## 1. What to review

Folder: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\docs\features\`

| | File | SHA-256 |
|---|---|---|
| Base | `12-feed-degraded-resilience-spec-v4.1.md` | `c0883fc0f91d5ef7f37f489dbabada59bf60ccf33aaf0e9cf0034e750ad774dc` |
| Base | `12-feed-degraded-resilience-plan-v4.1.md` | `e8edb009926e2abe174587bf8a603af94f37181e9d1139bf7be22c70ed22e283` |
| **To review** | `12-feed-degraded-resilience-erratum-p1-c-15m.patch` | `53b37c10cdd997293ae69b355c01bf5a6c8a719838892fb82c92bc64b998fc9b` |
| Result | SPEC with the patch | `ebce495fd5c69dd58c2c67fe18b1aa91a0e06fecd18d314bfc5021a0a0e87e93` |
| Result | PLAN with the patch | `8deee329157a6620fba119b98cb2e372a98a4969bf8568d23e7b3b7b99e51a67` |

v4.1 is the v4 text you reviewed, with the approved P1-A1 and P1-A2 patches merged in and a new header. The merge has not had a review of its own.

**Code baseline:** `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`.

Copy the two v4.1 files into the same relative path of an empty Git folder and apply the patch with `git -c core.autocrlf=false apply`.

## 2. The problem

1. A `15m` bar closed by ticks has no coverage row yet.
2. If its bucket contains a minute without trades, `_recover_higher_timeframes_from_1m` records `PROVIDER_GAP` for it and deletes the bar (`LFS:8876`, called at `:9697`). This happens in an ordinary recovery pass; no late trade is needed.
3. The contract is then released to `LIVE` with alerts on.
4. The v4.1 scan runs only at startup and after storage is reopened. A bar it restores can be deleted again by the next pass.

**Results on isolated copies of the baseline,** with fake REST. Each run has 12 cases: two recovery paths; a quiet minute or none; a late trade or none; and a bucket lost earlier, with REST having or omitting it.

| Code | Scanner off | Scanner on, contract not listed | Scanner on, contract listed |
|---|---|---|---|
| Baseline | 8 of 12 fail | 8 of 12 fail | 8 of 12 fail, see below |
| P1-A1 prototype | 6 of 12 fail | Not run | Not run |
| Trial without a durable marker | 4 of 12 fail | Not run | Not run |
| **Trial of the rules in this patch** | **12 pass** | **12 pass** | **12 pass** |

- **Listed contract:** the scanner fetches the `15m` bar again, so that bar survives. The four quiet-minute cases fail on `45m`: after six passes it is missing, or stale (43, not 45) with alerts on. It is correct after a restart. The `5m` bar stays lost. The four "lost earlier" cases fail too, but the feed was not marked as running there, so the scanner fetch did not take part. They say nothing about the scanner.
- **Why a marker is needed:** without it, a tick bar with volume 13 instead of 15 stayed in place, and alerts stayed on when REST omitted the bucket.
- **Live store, read-only, last 14 days:** 7 active contracts, 813 to 815 expected buckets each, none without a bar. We have **not** seen this loss in the current live data. The first count found 6 recent buckets in each of 4 contracts with a bar but no `COMPLETE` coverage; a later count found all of them `COMPLETE`.

## 3. What the patch adds

| Rule in SPEC 5.4 | Short form | Cases |
|---|---|---|
| 1 | Never deleted, or marked `PROVIDER_GAP`, because `1m` is missing | C15-1, C15-2, C15-7 |
| 2 | Every pass checks all closed `15m` buckets from the scan floor, whatever the scanner does | C15-1, C15-3 |
| 3 | A finite `storage_reopen` fence is written before settlement and removed only under a proof | C15-3, C15-8 |
| 4 | Settled from native REST `15m`; a tick bar is not trusted before that | C15-4, C15-5 |
| 5 | Derived bars follow their `15m` | C15-6 |
| 6 | No release while a fence is open; the release check and `R04` do not change | C15-4 |
| 7 | While `LIVE`, a missing bar is found no later than the next `15m` close | C15-9 |

INV-23 states the result. V-3d runs the cases and blocks both P1-C and P1-D.

**Accepted cost:** a `15m` bucket that REST never returns keeps its contract `DEGRADED` until the Owner accepts it as an exclusion.

## 4. Questions for you

1. **Routes.** PLAN P1-C lists the calls that can delete a `15m` bar or record `PROVIDER_GAP` for it: `LFS:6809`, `:8227`, `:8394`, `:8876`, `:9278`, `:10284`, `:10844`, `:11285`, `:11302`, `:11383`. The list comes from a text search and was not traced call by call. Is one missing?
2. **Fence removal.** Existing code removes finite fences for resolved spans at `LFS:9945` and `:10874`. We rely on P1-A1 to exclude the settlement set there. Is that enough for the new `15m` fences?
3. **Reuse of `storage_reopen`.** The rollback check then also counts these fences and can refuse a revert of P1-C. Is that right, or is a separate reason needed?
4. **Rule 7.** Can the check after each `15m` close start needless recovery passes, for example around the daily break, an early close or a rate limit?
5. **Bounded work.** Rule 2 checks from the scan floor in every pass, while SPEC 5.4 settles at most two sessions per pass. Do the two fit together without holding a contract in `DEGRADED` longer than needed?

## 5. Limits of the evidence

- Trial code on scratch copies, built on the P1-A1 prototype. It does not use the P1-A1 settlement proof. **None of this is a V-3d result.**
- Only `5m`, `15m` and `45m` were run. `1h`, `135m`, `4h` and `405m` were not.
- C15-4 was tried for an omitted bucket only, not for a timeout, a 429 or an invalid bar, nor for the later return of the bar.
- With the contract listed, alerts stayed off after six passes even in healthy control cases. Those runs therefore show correct bars, not that alerts come back.
- C15-7, C15-8 and C15-9 were not run. Rule 7 has no trial code.
- The full test suite was not run on the trial code. The P1-A1 RED set gave 18 of 20; the two failures are the store check (RED-5), which the trial does not contain.

**Artifacts**, temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1c15-evidence\`. `SHA256SUMS.txt` has SHA-256 `2a697467046ccadb9bff61c07edbd97426678dac142c4fae8342ee223256efa4`.

| File | Content |
|---|---|
| `test_p1c_15m_probe.py`, `test_p1c_15m_scanner.py`, `scan_helpers.py`, `test_feed_settlement_p1a1.py` | The 12 cases and their helpers |
| `base_scanner_off.txt`, `base_not_listed.txt`, `base_scanner_on.txt` | Baseline |
| `base_delete_trace.txt` | Which call deletes the bars |
| `p1a1_prototype_scanner_off.txt`, `trial_no_fence_scanner_off.txt` | The two partial fixes |
| `trial_scanner_off.txt`, `trial_not_listed.txt`, `trial_scanner_on.txt` | Trial of the rules; the last one was run in six parts |
| `trial_p1a1_reds.txt`, `test_reds_prev.py` | P1-A1 RED set on the trial code |
| `count_15m.py`, `count_15m.txt`, `count_15m_first.txt` | Live store counts |
| `trial.patch` | Trial code against the baseline, including the P1-A1 prototype |

## 6. Rules

Read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`.

## 7. What to return

1. **Native `15m` part of P1-C:** `APPROVE_FOR_PACKETIZATION`, `APPROVE_WITH_CHANGES` or `REJECT`.
2. Whether the seven rules leave any way for a closed `15m` bucket to be missing or untrusted without a visible marker, once a recovery pass or the check in rule 7 has run.
3. Whether the P1-C Task Packet may now be written as a whole, or only in part.
4. Answers to section 4.
5. The hashes and `HEAD` you saw, and whether the patch applies.
6. New findings only if this patch causes them or v4.1 leaves `15m` open, with `file:line` and the smallest sufficient change.
7. In three separate columns: Task Packet can be written; checks before merge (P1-A1 merged first, then V-3b and V-3d); Owner implementation authorization (**not given**).
