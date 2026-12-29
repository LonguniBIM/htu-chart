# Evidence for Addendum 1 to Amendment 1 (DR-002, DR-004)

Test fixture and results. **Not harness code.** Made-up logins, local receivers and a local fake model only. Proxy settings of every codex process outside the box point to a dead local port, so nothing can leave the PC.

## Run it

Needs Windows, Python 3.11 or later, and at least one codex installation. No administrator rights, no other package. It takes about 80 seconds and uses about 1 GB in `%TEMP%`, which it removes at the end.

```powershell
python -B fixture\cases.py --out run
```

| Option | Meaning |
| :--- | :--- |
| `--only D4,C3` | Only the cases whose name starts so |
| `--codex 0.179.0=C:\path\bin` | Folder with `codex.exe` and `codex-code-mode-host.exe`; can be repeated. Default: the standalone and the npm installation of the user |
| `--jobs 4` | Cases at the same time (default 6) |

Exit code 0 means that every case has the expected result.

## Files

| File | Content |
| :--- | :--- |
| `fixture/winbox.py` | Container, job, suspended start, token facts, relay, denied receivers |
| `fixture/gate.py` | Gate, guard, holding of tool items, renewal, fake model, local login stand-ins |
| `fixture/launcher.py` | `launch()`: one complete launch with its record |
| `fixture/cases.py` | The cases and their expected results |
| `fixture/request-fixture.json` | Synthetic request. Replaces the captured request that was missing |
| `run/results.md` | Result table |
| `run/results.json` | Full record of every launch: checks, counts, gate, cleanup |

## The missing request of `d2.py`

`d2.py` of Amendment 1 reads `req_0_179-locked.json`. The object `request` of `request-fixture.json`, saved under that name, replaces it. The changed-declaration part of `d2.py` was run with it and gave the same result: 400, `declared tools changed`, model count stays at 1. Case C8b uses the same file here.
