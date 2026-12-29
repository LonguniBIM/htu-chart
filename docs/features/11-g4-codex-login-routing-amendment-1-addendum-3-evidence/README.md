# Evidence for Addendum 3 to Amendment 1 (DR-002, DR-004)

Test fixture and results. **Not harness code.** Synthetic credentials, local receivers and a local fake model only.

```powershell
python -B fixture\cases.py --out run
```

Needs Windows, Python 3.11 or later and a codex installation; no administrator rights. Options: `--only G`, `--jobs N`, `--codex NAME=FOLDER`. Exit code 0 means that every case has the expected result.

| File | Content |
| :--- | :--- |
| `fixture/` | Complete fixture |
| `fixture.diff` | Exact changes against the fixture of Addendum 2 |
| `run/results-new.md` | The new cases with the requested values |
| `run/results.md`, `run/results.json` | All 52 cases on both versions |
| `run/logs/<case>_<version>.log` | Record of the launch and output of the reviewer. G2a and G2e also hold the record of their rehearsal launch |
| `run/logs.sha256` | Hashes of the 104 logs |
| `run-console.log` | Output of the command above, with `--jobs 9` |

`<root>`, `<LAN address>` and `<made-up login>` replace local values.
