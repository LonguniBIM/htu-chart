# Peer Model Performance Tracking: Hydrogen (Before) vs Helium (After)

- **Generated (UTC):** `2026-12-20T10:40:00.058474+00:00`
- **Total ledgers scanned:** `58`
- **Baseline source:** `D:/01_DCMvn/Workspace/Lightchart/topstep-chart-app/harness/evidence/peer-model-tracking/baseline-hydrogen.json`
- **Other / Unattributed ledgers:** `0` other, `9` unattributed

| Metric | Hydrogen (Before) | Helium (After) | Delta (Helium - Hydrogen) |
| :--- | ---: | ---: | ---: |
| Tasks attributed | 49 | 0 | -49 |
| Tasks VERIFIED (`G5`) | 25 | 0 | -25 |
| End-to-end VERIFIED rate | 51.0% (25/49) | N/A (0/0) | N/A |
| `G3` build-verifier pass rate | 95.8% (115/120) | N/A (0/0) | N/A |
| `G4` review pass rate | 16.8% (22/131) | N/A (0/0) | N/A |
| `G4` first-pass rate (no rework) | 14.9% (7/47) | N/A (0/0) | N/A |
| Candidates / VERIFIED task (mean) | 3.56 | N/A | N/A |
| `G4` rounds / VERIFIED task (mean) | 2.96 | N/A | N/A |
| Peer round wall-clock median | 664.33s | N/A | N/A |
| Verified task wall-clock median | 2567.24s | N/A | N/A |
| API-equiv USD / VERIFIED task (mean) | 6.76 USD | N/A | N/A |
| Reopen requests / Replans | 5 / 55 | 0 / 0 | - |
| Peer round failures / Wall-clock timeouts | 1 / 5 | 0 / 0 | - |

> **Status:** Waiting for post-cutover `gemini-helium-*` runs. Re-run this script after landing Helium tasks to populate the **After** column and deltas.
