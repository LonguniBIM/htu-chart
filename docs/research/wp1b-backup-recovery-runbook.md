# WP1B Runbook: Crash Recovery, Contract Finalization & Two-State Backups

> Governing SPEC: [bt7h-local-archive-ml-spec.candidate-v4.md](./bt7h-local-archive-ml-spec.candidate-v4.md) (`§2.2–§2.4`, `§4.1`)  
> Governing PLAN: [bt7h-local-archive-ml-implementation-plan.candidate-v4.md](./bt7h-local-archive-ml-implementation-plan.candidate-v4.md) (`WP1B`, `IG-01`, `IG-03`)

---

## 1. Environment Prerequisites

Always execute research archive commands inside the isolated `BT7H_RESEARCH_VENV` with `POLARS_MAX_THREADS=2`:

```powershell
$py = "D:\01_DCMvn\Workspace\Lightchart\bt7h-research-venv\Scripts\python.exe"
$env:POLARS_MAX_THREADS = "2"
$env:BT7H_WAREHOUSE_DIR = "D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse"
$env:BT7H_MIRROR_DIR = "E:\Backups\bt7h-research-warehouse"
# Optional Tier-3 Google Drive sync folder:
# $env:BT7H_GDRIVE_BACKUP_DIR = "G:\My Drive\bt7h-research-backups"
```

---

## 2. 5-Boundary Crash Recovery & Manifest-Only Rebuild (`IG-01`)

`recover` handles crashes across all five publication stages without mutating any committed `manifest.json` or Parquet file:
1. `pre_stage_complete`: removes orphaned `staging/<gen_id>/` directories.
2. `pre_manifest`: removes uncommitted `generations/<gen_id>/` lacking `manifest.json` and stray `*.tmp` files.
3. `post_manifest_pre_current`: repairs `CURRENT.json` to the latest committed manifest **unless** `CURRENT.json` holds a valid `EXPLICIT_ROLLBACK` selection (which is always preserved).
4. `post_current_pre_catalog`: rebuilds `catalog/warehouse.duckdb` cleanly from committed `generations/*/manifest.json` and `finalizations/**/*.json`.
5. `post_catalog_pre_ledger`: atomically reconstructs `manifests/snapshot_ledger.jsonl` and logs an audit entry to `manifests/recovery_log.jsonl`.

```powershell
& $py -m research.archive.cli --json recover --reason "Post-crash reconciliation"
& $py -m research.archive.cli --json rebuild-catalog --reason "Manifest-only DuckDB rebuild"
& $py -m research.archive.cli --json verify
```

---

## 3. Horizon-Driven Finalization & Superseding Revisions (`R3`, `F04`)

- **Finalization (`finalize`)**: Writes an immutable record under `finalizations/{provider}/{live|sim}/{contract_id}/finalization_XXXX.json` and projects into `contract_finalizations`.
  - `FINALIZED_COMPLETE` requires `>= 99.0%` global native `1m` and `15m` coverage, `manifest_capture_horizon >= terminal_target_utc`, `as_of_utc >= terminal_target_utc`, zero unresolved provenance conflicts, and `allow_unavailable_tail=False`.
  - Unavailable terminal tails (`--allow-unavailable-tail`) record `FINALIZED_INCOMPLETE_PROVIDER_GAP` cleanly without overwriting or invalidating prior valid snapshots.
  - `CON.F.US.MGC.G27` enforces `R3`: First Notice Date (`2027-01-29`) is never accepted as `POST_EXPIRY_COMPLETE`; expiration (`2027-02-24`, `1803506400`) or explicit `FND_LIMITED_RESEARCH_HORIZON` is required.
- **Superseding Revision (`supersede`)**: Publishes a brand-new generation linking `supersedes_generation_id` and `supersede_reason`; prior manifests and Parquet files remain byte-for-byte intact.

```powershell
& $py -m research.archive.cli --json finalize --contract CON.F.US.MES.Z26 --reason "Post-expiry finalization check"
& $py -m research.archive.cli --json supersede --supersedes gen_20261204T191514Z_0001 --reason "Additive tail capture"
```

---

## 4. Logical Mirror (`D: -> E:`) & Clean-Directory Restore (`V04`)

Because `D:` and `E:` reside on the same physical SSD on this host, `D: -> E:` is classified strictly as **`LOGICAL_LOCAL_MIRROR_SAME_PHYSICAL_FAILURE_DOMAIN`** (not Tier-3 off-device redundancy).

```powershell
# Mirror active committed generation to E: (retains >= 2 generations on E:)
& $py -m research.archive.cli --json mirror --retain-generations 2

# Restore into a strictly clean empty directory and verify SHA-256 + DuckDB integrity
& $py -m research.archive.cli --json restore --target-dir "D:\01_DCMvn\Workspace\Lightchart\bt7h-restore-verify"
```

---

## 5. Two-State Tier-3 Google Drive Backup (`R4`, `OWNER-4`, `IG-03`)

Off-device protection strictly separates local staging (`LOCAL_EXPORT_READY`) from verified remote confirmation (`REMOTE_CONFIRMED`):

1. **Stage (`export-gdrive`)**: Creates an immutable tar bundle (`generations/<gen_id>/...` + matching `finalizations/...`, **zero `.duckdb` or `.duckdb.wal` files**) inside `$BT7H_GDRIVE_BACKUP_DIR\bt7h_exports\<gen_id>\`. Never deletes previous exports. Records `LOCAL_EXPORT_READY` (`off_device_protected: false`) in `manifests/offdevice_backup_state.json`.
2. **Confirm (`confirm-remote` / `V04-REMOTE`)**: After the Google Drive client completes upload and you obtain the remote Drive object ID, version ID, and independently download the remote bundle to a path outside `D:`/`E:`/`G:`:
   - Verifies downloaded SHA-256 matches both `verified_remote_sha256` and the recorded export `bundle_sha256` (failure keeps the prior `last_remote_confirmed`).
   - Extracts and restores into an independent clean directory, rebuilds DuckDB purely from the extracted manifest, and runs `verify_warehouse` before transitioning state to `REMOTE_CONFIRMED` (`off_device_protected: true`).

```powershell
& $py -m research.archive.cli --json export-gdrive --gdrive-dir "G:\My Drive\bt7h-research-backups"

& $py -m research.archive.cli --json confirm-remote `
  --generation-id gen_20261204T191514Z_0001 `
  --remote-object-id "<drive-file-id>" `
  --remote-version-id "<drive-revision-id>" `
  --verified-remote-sha256 "<sha256>" `
  --downloaded-bundle "C:\Temp\downloaded_bundle.tar" `
  --clean-restore-dir "C:\Temp\gdrive_restore_verify"
```
