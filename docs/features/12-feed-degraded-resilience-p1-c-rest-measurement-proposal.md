# Proposal: measure what REST can still deliver (P1-C)

- **Status:** run 1 was approved by the Owner and stopped after 2 of 19 requests (2026-12-30 20:03 New York, app not running). **No bucket was measured.** The fault was in the script: REST sends ISO times, the script expected numbers. The login and the first history request succeeded. **Run 2, approved by the Owner, is complete** (2026-12-30 20:10 New York, 19 requests, app not running). Its result is in section 7. The script now stores each raw reply before it judges it.
- **Question:** after P1-C, which of today's unsettled buckets could keep a contract blocked because REST no longer delivers them?
- **Data:** last 14 days up to the newest confirmed `15m` bar of each contract, read on 2026-12-31 (`mode=ro`).

## 1. Already answered without REST

| Timeframe | Unsettled | Finding |
|---|---|---|
| `15m` | 0 | Nothing to ask |
| `45m`, `135m`, `405m` | 419, 160, 61 | **All can be rebuilt from stored `15m` bars.** No REST needed. In 57 of them (32, 16, 9) the stored bar differs from its `15m` sources |
| `5m` | 911 | 2 are empty: the `15m` bar has no more trades. 909 need REST |
| `1d` | 13 | 7 have no bar, 6 have a bar without `COMPLETE`. Need REST |
| `1m` | 2,760 | Two sessions of `EU6`. Need REST |

The packet review request gives 162, 63 and 16 for `135m`, `405m` and `1d`. It counted up to the end of each timeframe's own coverage. This proposal uses one end per contract.

## 2. What is sent

| Item | Value |
|---|---|
| Endpoints | `/api/Auth/loginKey` once, `/api/History/retrieveBars` 18 times. The script refuses any other |
| Windows | 9: `5m` and `1d` for `BP6`, `DA6`, `EU6`, `MYM`; `1m` for `EU6`. Each fits in one reply (at most 2,763 bars, limit 5,000) |
| Rounds | 2, five minutes apart, to see whether the answer is stable |
| Pace | One request at a time, 3 s pause, no retries, about 6 minutes |
| Hard cap | 20 HTTP requests including the login |
| Stop | At the first error, such as 401, 429 or a timeout. Finished windows are kept |
| Writes | Only `result.txt` and `result.json` in its own folder. The app's data and code are not touched |

## 3. How each bucket is judged

| Reply | Verdict | Effect after P1-C |
|---|---|---|
| Valid bar | **Delivered.** A difference from the stored bar is reported | Settled |
| Omitted, a later bar is there, and the stored `15m` bar has no more trades | **Empty** | `5m`: `confirmed_empty`. `1m`: existing gap rule |
| Omitted, but the stored `15m` bar has more trades | **Blocked** | `5m` stays fenced until the Owner decides |
| `1d` omitted, or an invalid bar | **Blocked** | Stays fenced |
| Reply cut, no later bar, or nothing to compare | Undecided | Reported, not guessed |
| Different in the two rounds | Unstable | Reported |

An omitted `1m` bucket does not block today's `1m` rules, even if the `15m` bar has more trades. It is still reported as "blocked", as the strict reading.

**Use of the result.** No "blocked" bucket: the risk in packet section 7, item 4, is closed for the current data. Otherwise the Owner gets the list by contract and timeframe, and decides before P1-C lands.

## 4. Risks

- **Second login.** The script logs in with the app's own settings while the app is running. We do not know whether this ends the app's session. The app logs in again after a 401, but live ticks could stop briefly. **Run it in the daily break, 17:00 to 18:00 New York time.**
- **Shared limits.** The 19 requests may count against the same limit as the app. The pace is slow for this reason.
- **One moment only.** The result shows what REST has now. Gate 7 still measures it before landing.

## 5. Checked so far

- Before run 1 and again after the correction. Dry run: 19 requests listed, nothing sent, `.env` not read.
- Against a fake REST, 4 of 4 cases pass: all verdicts except a missing `15m`, with ISO times; stop at 429; an answer that changes; the hard cap.
- Not checked: the real format of `1d` times. The script assigns each bar to the session that contains it. The six stored `1d` bars show whether this is right.

## 6. How to run it, after approval

Folder (git-ignored): `harness/runs/TP-20261230-01-P1-C/rest-measure/`. Without `--go` it only lists the requests.

```powershell
$env:PYTHONPATH="."; $env:PYTHONDONTWRITEBYTECODE="1"; Set-Location "D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\backend"; .venv\Scripts\python.exe ..\harness\runs\TP-20261230-01-P1-C\rest-measure\measure.py --go
```

| File | SHA-256 |
|---|---|
| `measure.py` | `6649101e53a80fd73d8725acbe958fdd772a7d6a7d9ee0ad17b991fd2614220b` |
| `plan.json` | `cd06d6689b892e12c63066ae48452b74c23eca87f2e513bc3446c83c99bf18cc` |
| `offline.py` | `e50d59b25142141ffde434862f1b44a520560275f310e87c4eb849f78098313d` |
| `test_measure.py` | `95a7cfcc754bc5ab4b0b057af54c59f7fc28ff7ccd5b0819ce15bef9dccab9be` |

With `--go` the program loads the login from the app's own `.env`. It does not print or store it. The approval covers one run of exactly these files. A new bucket list or a second run needs a new approval.

## 7. Result of run 2

**No blocked bucket. Both rounds gave the same verdicts.**

| Timeframe | Asked | Delivered | Empty, confirmed by `15m` | Undecided by the script | Blocked |
|---|---|---|---|---|---|
| `1m` | 2,760 | 2,735 | 25 | 0 | 0 |
| `5m` | 911 | 904 | 6 | 1 | 0 |
| `1d` | 13 | 13 | 0 | 0 | 0 |

- One `5m` bucket at the edge of a window had no `15m` bar in the request plan. The stored data settle it: the `15m` bar has 69 trades and the two other `5m` bars have 69 together, so it is empty.
- Three delivered `1d` bars (session of 2026-12-20 18:00, `BP6`, `DA6`, `EU6`) have the same prices as the stored bar and 0.7 % to 3.0 % more volume. REST replaces them at settlement.
- `45m`, `135m` and `405m` can be rebuilt from stored `15m` (section 1).
- **Conclusion:** REST omissions do not block a contract for the data measured. This answers packet section 7, item 4, for this data only. REST can still omit a bucket later, so gate 7 stays.
- `result/result.json` has SHA-256 `113a08adc6488d03b69cbefbe57886bdffb335d2be9c34653f617486ae6853ec`. The raw replies are beside it. The folder is git-ignored.
