# Focused Recheck Request: Task Packet P1-A1 (version 3)

To the independent reviewer of cycle `TP-20261230-01`.

This answers the P1-A1 part of your review of the version 2 packets (`APPROVE_WITH_CHANGES`, SHA-256 `5254614105a4ca3291a89bcfa88c7012a08e2d56566751f4ae68c316355c4bb5`). We checked both points against the code and agree with them.

- **Question:** do version 3 and the revised test patch close your two P1-A1 points, so that the packet can go to the Owner?
- **Not in this request:** P1-C and `FIX-END`. They follow separately. X-2 to X-6 are unchanged.
- The whole v4 stays `ESCALATED` at 3/3. **Nothing here authorizes dispatch, implementation or merge.**

## 1. Files

Repository: `D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, `main@ebd6a1d5a8fedf930a6e337b6b39e124c1800391`. `LFS` is `backend/app/services/live_feed_service.py`. The packets are git-ignored, the patches are untracked.

| File | SHA-256 |
|---|---|
| **Packet, version 3:** `harness\runs\TP-20261230-01-P1-A1\packet.md` | `c7219c6163d8a2357c435022d6eca6e31478a6f7a30720e0616829b2cf937de5` |
| Packet, version 2, for comparison: `harness\runs\TP-20261230-01-P1-A1\packet-v2.md` | `8db1761ed0b9c2fac95695136fcf6c48c6e217638b7fe328cd4ab7525257f18b` |
| **Test patch, revision 2:** `docs\features\12-feed-degraded-resilience-p1-a1-test-exceptions-r2.patch` | `b6acc1361e2861ff506a285c48d4f2d5fc344f6ea3e06fe12b69d29e6bca340c` |
| Test patch you reviewed, for comparison: `docs\features\12-feed-degraded-resilience-p1-a1-test-exceptions.patch` | `cd93dec5e016250029b5358957f6b7d6c7103b57570b9fa2ec222652af974f0f` |

`brief_gate.py` returns `VALID` for version 3. That checks the form only. The two patches differ only in case 2c of X-1.

## 2. X-1, case 2c

| Your requirement | Now asserted |
|---|---|
| The call carries a receipt for the exact third bucket | The required span is exactly this bucket, and each receipt covers it |
| It binds the captured entry, sequence number and fence | The call names exactly the captured entry ID and sequence number. Each receipt contains both and the captured fence ID |
| The bucket is already `COMPLETE` from the REST close | Checked inside the injected call. The bar and the coverage are made stale before the pass, so an older `COMPLETE` cannot satisfy it |
| Exact entry and fence identity survive | The full fence row, including its ID, and all fields of the entry equal the state before the pass. The bar equals REST |

Parts 1 and 3 and cases 2a and 2b are unchanged.

**Seven deliberate faults in the scratch model.** Each cell is the result of X-1.

| Fault | Version 2 of case 2c | Revised |
|---|---|---|
| Retirement tried before the proof | **Passed** | Fails in 2c |
| Fence written again with a new ID after the failure | **Passed** | Fails in 2c |
| Entry written again with a new sequence number after the failure | **Passed** | Fails in 2c |
| Fence removed after the failure | Fails in 2c | Fails in 2c |
| Receipt does not bind the fence | Fails in 2b | Fails in 2b |
| Partly proven entry retired | Fails in 2a | Fails in 2a |
| Generic retirement kept | Fails in 2a | Fails in 2a |

Your objection was right: three wrong implementations passed the old case. The packet also says now that the partial-retirement fault is no evidence for X-2.

With the revised patch, the five files give 71 passed on the model. On the Base SHA they give 68 passed, and X-1, X-2 and X-5 fail at the intended assertions.

## 3. T-8 and the scanner

- T-8 now has two cases. **Case A** is the old text, limited to the settlement routes of this packet. The scanner deletion at `LFS:10844` is excluded and stays in P1-C.
- **Case B** is new: the scanner reports ready, REST omitted a closed `15m` bucket, and the contract must not be released. The control, where REST has the bucket, must be released.

| Trial of case B, with and without a journal entry | Base SHA | Model |
|---|---|---|
| REST omits the bucket, a fence covers it | Ready, **released** (RED) | Ready, refused; fence kept |
| REST has the bucket (control) | Released | Released; leftovers gone |

**Correction of our own text.** Version 2 said that the contract "is not released over the hole". That holds only if an entry or a fence covered the bucket before. We tried the case without either: the scanner deletes the bar and the contract is released, on the Base SHA and on the model. Section 1.3 item 7 now says so and leaves that case to P1-C. **Please confirm that this limit is acceptable for P1-A1.**

The model is not product code. It has no equal path, no shared deadline and no eligibility check.

## 4. Evidence

Temporary folder on the same host: `C:\Users\Admin\AppData\Local\Temp\claude\s\226718516365\scratchpad\p1a1-r3-evidence\`

| File | Content |
|---|---|
| `a1_receipt_proto.py`, `mut_*.py` | Scratch model and the deliberate faults. `mut_fence_dropped.py` is used only for case B |
| `runs\new_*.txt`, `runs\old_*.txt` | The revised and the version 2 form of X-1, on the Base SHA, the model and each fault |
| `test_t8_scanner.py`, `runs\t8_base.txt`, `runs\t8_model.txt`, `runs\t8_fence_dropped.txt` | Trial of case B |
| `test_t8_no_leftover.py`, `runs\t8_no_leftover_*.txt` | The case without an earlier entry or fence. It observes only |
| `patched\` | The five files with the revised patch, on a clean copy |
| `exceptions-v2.patch` | The patch you reviewed |

`SHA256SUMS.txt` has SHA-256 `c95adce6688459f1c10955a66e862c40443e9e9c415a459943e7ca62388598dc`. The folder can be cleared by the system, so please keep a copy. No product file was changed.

## 5. What to return

1. `APPROVE_PACKET` for version 3 with the patch hash, or the exact changes still needed.
2. Whether the limit in section 3 is acceptable for P1-A1.
3. Any rule or gate that version 3 lost or changed against version 2.
4. The hashes and `HEAD` you saw.

**Reserved for the Owner:** X-1 to X-6, approval of the packet, and dispatch.

**Rules:** read-only. Do not edit, commit, restart the app or call `/api/bars` on the live backend. Open `data/metadata.db` only with `mode=ro`. Do not open `.env`. Owner implementation authorization: **not given**.
