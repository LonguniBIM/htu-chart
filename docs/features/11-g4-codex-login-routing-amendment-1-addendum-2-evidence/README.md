# Evidence for Addendum 2 to Amendment 1 (DR-002, DR-004)

Test fixture and results. **Not harness code.** Made-up logins, local receivers and a local fake model only.

```powershell
python -B fixture\cases.py --out run
```

Needs Windows, Python 3.11 or later and a codex installation; no administrator rights. Options as in Addendum 1: `--only E,F`, `--jobs N`, `--codex NAME=FOLDER`. Exit code 0 means that every case has the expected result.

| File | Content |
| :--- | :--- |
| `fixture/` | Complete fixture; does not need the folder of Addendum 1 |
| `fixture.diff` | Exact changes against the fixture of Addendum 1 |
| `run/results.md`, `run/results.json` | All 42 cases on both versions |
| `run/logs/<case>_<version>.log` | Record of the launch and output of the reviewer, one file for each case and version |
| `run/logs.sha256` | Hashes of the 84 logs |
| `run-console.log` | Output of the command above, with `--jobs 9` |

`<root>`, `<LAN address>` and `<made-up login>` replace local values.
