"""Atomic manifest-first warehouse publisher, rollback pointer, and read-only verifier (R1, F04)."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from research.archive.catalog import (
    ALLOWED_SCHEMA_TABLE_SETS,
    list_catalog_tables,
    open_catalog,
    project_manifest_to_catalog,
    rebuild_catalog_from_manifests,
)
from research.archive.config import (
    ArchiveConfig,
    check_resource_guards,
    ensure_backend_engine_on_path,
    verify_polars_thread_pool,
)
from research.archive.coverage import CoverageAuditResult, ParityReport
from research.archive.lock import WarehouseWriterLock
from research.archive.source_adapter import BarIntegrityFailure

ensure_backend_engine_on_path()

from app.engine.ohlcv import OHLCVBar  # noqa: E402 - EXEMPT(path helper precedes engine import, expires=2027-12-31, approved=LongDang)

PARQUET_ARCHIVE_SCHEMA = pa.schema(
    [
        pa.field("time", pa.int64()),
        pa.field("open", pa.float64()),
        pa.field("high", pa.float64()),
        pa.field("low", pa.float64()),
        pa.field("close", pa.float64()),
        pa.field("volume", pa.float64()),
        pa.field("is_closed", pa.bool_()),
    ]
)


class PublishError(RuntimeError):
    """Raised when publication fails closed (drift, immutability conflict, or missing data)."""


class SimulatedCrashError(RuntimeError):
    """Deterministic crash injected at a named publication boundary for V01-WP1A tests."""


@dataclass(frozen=True)
class PublishDatasetInput:
    """Validated dataset payload prepared for immutable generation publication."""

    provider: str
    live_mode: bool
    contract_id: str
    timeframe: str
    source_kind: str
    root_symbol: str | None
    coherence_status: str
    capture_horizon_utc: int
    bars: tuple[OHLCVBar, ...]
    coverage: CoverageAuditResult
    integrity_failures: tuple[BarIntegrityFailure, ...] = ()
    source_file_sha256: str | None = None
    provenance: dict[str, Any] | None = None


@dataclass(frozen=True)
class PublishResult:
    """Result of an atomic generation commit."""

    generation_id: str
    manifest_path: Path
    manifest_sha256: str
    active_generation_id: str
    current_pointer_action: str
    datasets_committed: int
    total_bars_committed: int
    integrity_failure_count: int


@dataclass(frozen=True)
class RecoveryReport:
    """Summary of WP1A crash-boundary recovery."""

    orphans_removed: tuple[str, ...]
    committed_generations: tuple[str, ...]
    active_generation_id: str | None
    current_pointer_action: str
    catalog_rebuilt: bool


@dataclass(frozen=True)
class VerifyReport:
    """Outcome of read-only warehouse verification."""

    ok: bool
    committed_generations: tuple[str, ...]
    active_generation_id: str | None
    selection_mode: str | None
    verified_files: int
    errors: tuple[str, ...]


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _fsync_write_text(path: Path, text: str) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())


def _atomic_write_json(target: Path, payload: dict[str, Any]) -> bytes:
    encoded = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    try:
        with tmp_path.open("wb") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    finally:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
    return encoded


def _bars_to_arrow_table(
    bars: Sequence[OHLCVBar],
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
    timeframe: str,
    source_kind: str,
    root_symbol: str | None,
) -> pa.Table:
    arrays = [
        pa.array([b.time for b in bars], type=pa.int64()),
        pa.array([b.open for b in bars], type=pa.float64()),
        pa.array([b.high for b in bars], type=pa.float64()),
        pa.array([b.low for b in bars], type=pa.float64()),
        pa.array([b.close for b in bars], type=pa.float64()),
        pa.array([b.volume for b in bars], type=pa.float64()),
        pa.array([b.is_closed for b in bars], type=pa.bool_()),
    ]
    meta = {
        b"topstep_provider": provider.encode("utf-8"),
        b"topstep_live_mode": (b"live" if live_mode else b"sim"),
        b"topstep_contract_id": contract_id.encode("utf-8"),
        b"topstep_timeframe": timeframe.encode("utf-8"),
        b"bt7h_source_kind": source_kind.encode("utf-8"),
        b"topstep_root_symbol": (root_symbol or "").encode("utf-8"),
    }
    return pa.Table.from_arrays(arrays, schema=PARQUET_ARCHIVE_SCHEMA).replace_schema_metadata(meta)


def capture_scratch_provenance(scratch_dir: Path) -> dict[str, Any]:
    """Read-only inventory + SHA-256 hashes of existing scratch research artifacts."""
    resolved = Path(scratch_dir).resolve()
    if not resolved.is_dir():
        raise FileNotFoundError(f"Scratch directory not found: {resolved}")
    files: list[dict[str, Any]] = []
    for item in sorted(resolved.rglob("*")):
        if not item.is_file():
            continue
        if "__pycache__" in item.parts:
            continue
        stat = item.stat()
        files.append(
            {
                "rel_path": item.relative_to(resolved).as_posix(),
                "size_bytes": int(stat.st_size),
                "mtime_utc": int(stat.st_mtime),
                "sha256": _sha256_file(item),
            }
        )
    return {
        "captured_at_utc": int(datetime.now(UTC).timestamp()),
        "scratch_root": str(resolved),
        "file_count": len(files),
        "files": files,
    }


def _collect_environment_metadata(config: ArchiveConfig) -> dict[str, Any]:
    polars_threads = verify_polars_thread_pool()
    proc = subprocess.run(
        ["git", "-C", str(config.repo_root), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    git_sha = proc.stdout.strip() if proc.returncode == 0 and proc.stdout.strip() else "UNKNOWN"
    lock_file = config.repo_root / "research" / "requirements.lock.txt"
    lock_hash = _sha256_file(lock_file) if lock_file.is_file() else "MISSING"
    return {
        "git_sha": git_sha,
        "python_version": platform.python_version(),
        "lock_hash": lock_hash,
        "polars_max_threads": polars_threads,
        "duckdb_memory_limit": config.duckdb_memory_limit,
        "duckdb_threads": config.duckdb_threads,
    }


def _next_generation_id(config: ArchiveConfig, now_dt: datetime) -> str:
    stamp = now_dt.strftime("%Y%m%dT%H%M%SZ")
    max_seq = 0
    if config.generations_dir.is_dir():
        for entry in config.generations_dir.iterdir():
            if not entry.is_dir():
                continue
            parts = entry.name.split("_")
            if len(parts) >= 3 and parts[0] == "gen" and parts[-1].isdigit():
                max_seq = max(max_seq, int(parts[-1]))
    return f"gen_{stamp}_{max_seq + 1:04d}"


def _cleanup_pre_manifest_orphans(config: ArchiveConfig) -> list[str]:
    removed: list[str] = []
    if config.staging_dir.is_dir():
        for entry in sorted(config.staging_dir.iterdir()):
            if entry.is_dir():
                shutil.rmtree(entry)
            else:
                entry.unlink(missing_ok=True)
            removed.append(f"staging/{entry.name}")
    if config.generations_dir.is_dir():
        for entry in sorted(config.generations_dir.iterdir()):
            if not entry.is_dir():
                continue
            manifest_path = entry / "manifest.json"
            if not manifest_path.is_file():
                shutil.rmtree(entry)
                removed.append(f"generations/{entry.name}")
            else:
                tmp_manifest = entry / "manifest.json.tmp"
                if tmp_manifest.exists():
                    tmp_manifest.unlink(missing_ok=True)
                    removed.append(f"generations/{entry.name}/manifest.json.tmp")
    return removed


def _read_committed_manifests(config: ArchiveConfig) -> list[tuple[dict[str, Any], str, str]]:
    if not config.generations_dir.is_dir():
        return []
    entries: list[tuple[dict[str, Any], str, str]] = []
    for gen_dir in sorted(config.generations_dir.iterdir()):
        if not gen_dir.is_dir():
            continue
        manifest_path = gen_dir / "manifest.json"
        if not manifest_path.is_file():
            continue
        raw = manifest_path.read_bytes()
        data = json.loads(raw.decode("utf-8"))
        entries.append((data, _sha256_bytes(raw), f"generations/{gen_dir.name}/manifest.json"))
    entries.sort(key=lambda item: str(item[0]["generation_id"]))
    return entries


def _read_current_pointer(config: ArchiveConfig) -> dict[str, Any] | None:
    if not config.current_pointer_path.is_file():
        return None
    try:
        data = json.loads(config.current_pointer_path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("generation_id"), str):
            return data
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return None


def _is_valid_committed_pointer(config: ArchiveConfig, pointer: dict[str, Any] | None) -> bool:
    if pointer is None:
        return False
    gen_id = pointer.get("generation_id")
    expected_sha = pointer.get("manifest_sha256")
    if not isinstance(gen_id, str) or not isinstance(expected_sha, str):
        return False
    manifest_path = config.generations_dir / gen_id / "manifest.json"
    if not manifest_path.is_file():
        return False
    return _sha256_file(manifest_path) == expected_sha


def _rebuild_ledger_jsonl(
    config: ArchiveConfig,
    manifest_entries: Sequence[tuple[dict[str, Any], str, str]],
) -> None:
    config.manifests_dir.mkdir(parents=True, exist_ok=True)
    tmp_ledger = config.ledger_path.with_name(f".{config.ledger_path.name}.{os.getpid()}.tmp")
    lines = []
    for manifest, manifest_sha, rel_path in manifest_entries:
        record = {
            "generation_id": manifest["generation_id"],
            "created_at_utc": manifest["created_at_utc"],
            "capture_horizon_utc": manifest["capture_horizon_utc"],
            "manifest_sha256": manifest_sha,
            "manifest_rel_path": rel_path,
            "dataset_count": len(manifest.get("datasets", [])),
            "supersedes_generation_id": manifest.get("supersedes_generation_id"),
        }
        lines.append(json.dumps(record, sort_keys=True))
    text = ("\n".join(lines) + "\n") if lines else ""
    try:
        _fsync_write_text(tmp_ledger, text)
        os.replace(tmp_ledger, config.ledger_path)
    finally:
        if tmp_ledger.exists():
            tmp_ledger.unlink(missing_ok=True)


def publish_generation(
    config: ArchiveConfig,
    *,
    datasets: Sequence[PublishDatasetInput],
    capture_horizon_utc: int,
    run_id: str,
    heal_status: str = "SKIPPED_NOT_REQUESTED",
    parity_report: ParityReport | None = None,
    scratch_dir: Path | None = None,
    supersedes_generation_id: str | None = None,
    supersede_reason: str | None = None,
    crash_after: str | None = None,
) -> PublishResult:
    """Atomically publish a new immutable generation with manifest.json as sole commit point."""
    if not datasets:
        raise PublishError("Cannot publish an empty generation with zero datasets")

    for ds in datasets:
        if ds.coherence_status != "COHERENT":
            raise PublishError(
                f"Fail-closed coherence error for {ds.contract_id} {ds.timeframe} "
                f"({ds.source_kind}): coherence_status={ds.coherence_status}"
            )

    seen_keys: set[tuple[str, bool, str, str, str]] = set()
    for ds in datasets:
        pk = (ds.provider, ds.live_mode, ds.contract_id, ds.timeframe, ds.source_kind)
        if pk in seen_keys:
            raise PublishError(f"Duplicate dataset composite key in generation: {pk}")
        seen_keys.add(pk)

    started_at_utc = int(datetime.now(UTC).timestamp())
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        check_resource_guards(config)
        _cleanup_pre_manifest_orphans(config)

        now_dt = datetime.now(UTC)
        gen_id = _next_generation_id(config, now_dt)
        stage_gen_dir = config.staging_dir / gen_id
        final_gen_dir = config.generations_dir / gen_id
        if stage_gen_dir.exists() or final_gen_dir.exists():
            raise PublishError(f"Generation directory collision for {gen_id}")

        stage_gen_dir.mkdir(parents=True, exist_ok=True)
        try:
            dataset_manifests: list[dict[str, Any]] = []
            total_bars = 0
            total_failures = 0

            for ds in sorted(
                datasets,
                key=lambda item: (
                    item.provider,
                    item.live_mode,
                    item.contract_id,
                    item.timeframe,
                    item.source_kind,
                ),
            ):
                mode_label = "live" if ds.live_mode else "sim"
                rel_path = (
                    Path("raw_contracts")
                    / ds.provider
                    / mode_label
                    / ds.contract_id
                    / f"{ds.timeframe}.{ds.source_kind}.parquet"
                )
                abs_parquet = stage_gen_dir / rel_path
                abs_parquet.parent.mkdir(parents=True, exist_ok=True)

                table = _bars_to_arrow_table(
                    ds.bars,
                    provider=ds.provider,
                    live_mode=ds.live_mode,
                    contract_id=ds.contract_id,
                    timeframe=ds.timeframe,
                    source_kind=ds.source_kind,
                    root_symbol=ds.root_symbol,
                )
                with abs_parquet.open("wb") as fh:
                    pq.write_table(table, fh, compression="zstd")
                    fh.flush()
                    os.fsync(fh.fileno())

                file_sha = _sha256_file(abs_parquet)
                file_size = int(abs_parquet.stat().st_size)
                row_count = len(ds.bars)
                min_t = ds.bars[0].time if ds.bars else None
                max_t = ds.bars[-1].time if ds.bars else None
                total_bars += row_count
                total_failures += len(ds.integrity_failures)

                dataset_manifests.append(
                    {
                        "provider": ds.provider,
                        "live_mode": ds.live_mode,
                        "contract_id": ds.contract_id,
                        "timeframe": ds.timeframe,
                        "source_kind": ds.source_kind,
                        "root_symbol": ds.root_symbol,
                        "rel_path": rel_path.as_posix(),
                        "file_sha256": file_sha,
                        "file_size_bytes": file_size,
                        "row_count": row_count,
                        "min_time_utc": min_t,
                        "max_time_utc": max_t,
                        "capture_horizon_utc": ds.capture_horizon_utc,
                        "coherence_status": ds.coherence_status,
                        "source_file_sha256": ds.source_file_sha256,
                        "provenance": ds.provenance or {},
                        "coverage": {
                            "requested_start_utc": ds.coverage.requested_start_utc,
                            "capture_horizon_utc": ds.coverage.capture_horizon_utc,
                            "expected_open_buckets": ds.coverage.expected_open_buckets,
                            "valid_observed_expected_buckets": ds.coverage.valid_observed_expected_buckets,
                            "coverage_pct": ds.coverage.coverage_pct,
                            "coverage_status": ds.coverage.coverage_status,
                            "holes": [
                                {
                                    "hole_start_utc": h.hole_start_utc,
                                    "hole_end_utc": h.hole_end_utc,
                                    "expected_bars": h.expected_bars,
                                    "classification": h.classification,
                                    "evidence_detail": h.evidence_detail,
                                }
                                for h in ds.coverage.holes
                            ],
                        },
                        "integrity_failures": [
                            {
                                "bar_time": f.bar_time,
                                "issue_code": f.issue_code,
                                "issue_detail": f.issue_detail,
                                "raw_payload": f.raw_payload,
                            }
                            for f in ds.integrity_failures
                        ],
                    }
                )

            scratch_prov_meta: dict[str, Any] | None = None
            if scratch_dir is not None:
                scratch_payload = capture_scratch_provenance(scratch_dir)
                prov_rel = Path("provenance") / "scratch_provenance.json"
                prov_abs = stage_gen_dir / prov_rel
                prov_bytes = _atomic_write_json(prov_abs, scratch_payload)
                scratch_prov_meta = {
                    "rel_path": prov_rel.as_posix(),
                    "sha256": _sha256_bytes(prov_bytes),
                    "file_count": scratch_payload["file_count"],
                }

            if crash_after == "pre_stage_complete":
                raise SimulatedCrashError("Simulated crash at pre_stage_complete boundary")

            config.generations_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(stage_gen_dir), str(final_gen_dir))
        except BaseException:
            if crash_after != "pre_stage_complete" and stage_gen_dir.exists():
                shutil.rmtree(stage_gen_dir, ignore_errors=True)
            raise

        finished_at_utc = int(datetime.now(UTC).timestamp())
        env_meta = _collect_environment_metadata(config)
        parity_payload = (
            {
                "status": parity_report.status,
                "pairs": [
                    {
                        "target_timeframe": p.target_timeframe,
                        "complete_1m_buckets": p.complete_1m_buckets,
                        "matched_buckets": p.matched_buckets,
                        "mismatch_count": p.mismatch_count,
                    }
                    for p in parity_report.pairs
                ],
                "mismatch_count": len(parity_report.mismatches),
            }
            if parity_report is not None
            else None
        )

        manifest_payload: dict[str, Any] = {
            "schema_version": "bt7h.archive.manifest.v1",
            "generation_id": gen_id,
            "created_at_utc": int(now_dt.timestamp()),
            "capture_horizon_utc": int(capture_horizon_utc),
            "supersedes_generation_id": supersedes_generation_id,
            "supersede_reason": supersede_reason,
            "environment": env_meta,
            "scratch_provenance": scratch_prov_meta,
            "parity_audit": parity_payload,
            "datasets": dataset_manifests,
            "run_summary": {
                "run_id": run_id,
                "generation_id": gen_id,
                "started_at_utc": started_at_utc,
                "finished_at_utc": finished_at_utc,
                "status": "COMMITTED",
                "heal_status": heal_status,
                "datasets_committed": len(dataset_manifests),
                "integrity_failure_count": total_failures,
            },
        }

        manifest_path = final_gen_dir / "manifest.json"
        manifest_tmp = final_gen_dir / "manifest.json.tmp"
        manifest_bytes = (
            json.dumps(manifest_payload, indent=2, sort_keys=True).encode("utf-8") + b"\n"
        )
        manifest_sha256 = _sha256_bytes(manifest_bytes)
        with manifest_tmp.open("wb") as fh:
            fh.write(manifest_bytes)
            fh.flush()
            os.fsync(fh.fileno())

        if crash_after == "pre_manifest":
            raise SimulatedCrashError("Simulated crash at pre_manifest boundary")

        if manifest_path.exists():
            manifest_tmp.unlink(missing_ok=True)
            raise PublishError(f"Immutable manifest already exists: {manifest_path}")

        # SOLE ATOMIC COMMIT POINT (R1)
        os.replace(manifest_tmp, manifest_path)

        if crash_after == "post_manifest_pre_current":
            raise SimulatedCrashError("Simulated crash at post_manifest_pre_current boundary")

        # Stage 3: Maintain CURRENT.json separately, preserving EXPLICIT_ROLLBACK
        existing_pointer = _read_current_pointer(config)
        if (
            _is_valid_committed_pointer(config, existing_pointer)
            and existing_pointer is not None
            and existing_pointer.get("selection_mode") == "EXPLICIT_ROLLBACK"
        ):
            active_gen_id = str(existing_pointer["generation_id"])
            pointer_action = "PRESERVED_EXPLICIT_ROLLBACK"
        else:
            pointer_payload = {
                "schema_version": "bt7h.archive.current.v1",
                "generation_id": gen_id,
                "manifest_rel_path": f"generations/{gen_id}/manifest.json",
                "manifest_sha256": manifest_sha256,
                "selection_mode": "AUTO_LATEST",
                "reason": "Latest committed generation",
                "updated_at_utc": int(datetime.now(UTC).timestamp()),
            }
            _atomic_write_json(config.current_pointer_path, pointer_payload)
            active_gen_id = gen_id
            pointer_action = "UPDATED_AUTO_LATEST"

        if crash_after == "post_current_pre_catalog":
            raise SimulatedCrashError("Simulated crash at post_current_pre_catalog boundary")

        # Stage 4: Post-commit projections (DuckDB + snapshot_ledger.jsonl)
        check_resource_guards(config)
        run_record = {
            **manifest_payload["run_summary"],
            "current_pointer_action": pointer_action,
        }
        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            from research.archive.catalog import ensure_archive_schema, seed_contract_lifecycle

            ensure_archive_schema(conn)
            seed_contract_lifecycle(conn)
            project_manifest_to_catalog(
                conn,
                manifest_payload,
                manifest_sha256=manifest_sha256,
                manifest_rel_path=f"generations/{gen_id}/manifest.json",
                active_generation_id=active_gen_id,
                run_record=run_record,
            )
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

        if crash_after == "post_catalog_pre_ledger":
            raise SimulatedCrashError("Simulated crash at post_catalog_pre_ledger boundary")

        config.manifests_dir.mkdir(parents=True, exist_ok=True)
        ledger_entry = {
            "generation_id": gen_id,
            "created_at_utc": manifest_payload["created_at_utc"],
            "capture_horizon_utc": int(capture_horizon_utc),
            "manifest_sha256": manifest_sha256,
            "manifest_rel_path": f"generations/{gen_id}/manifest.json",
            "dataset_count": len(dataset_manifests),
            "supersedes_generation_id": supersedes_generation_id,
        }
        with config.ledger_path.open("a", encoding="utf-8", newline="\n") as fh:
            fh.write(json.dumps(ledger_entry, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

        return PublishResult(
            generation_id=gen_id,
            manifest_path=manifest_path,
            manifest_sha256=manifest_sha256,
            active_generation_id=active_gen_id,
            current_pointer_action=pointer_action,
            datasets_committed=len(dataset_manifests),
            total_bars_committed=total_bars,
            integrity_failure_count=total_failures,
        )


def _read_finalization_records(config: ArchiveConfig) -> list[dict[str, Any]]:
    if not config.finalizations_dir.is_dir():
        return []
    records: list[dict[str, Any]] = []
    for path in sorted(config.finalizations_dir.rglob("finalization_*.json")):
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            records.append(data)
    records.sort(
        key=lambda r: (
            str(r["provider"]),
            bool(r["live_mode"]),
            str(r["contract_id"]),
            int(r["finalization_seq"]),
        )
    )
    return records


def _read_calendar_event_records(config: ArchiveConfig) -> list[dict[str, Any]]:
    if not config.calendar_dir.is_dir():
        return []
    seed_path = config.calendar_dir / "calendar_events.json"
    if not seed_path.is_file():
        return []
    data = json.loads(seed_path.read_text(encoding="utf-8"))
    events = data.get("events", []) if isinstance(data, dict) else []
    return [ev for ev in events if isinstance(ev, dict)]


def _read_rollover_records(config: ArchiveConfig) -> list[dict[str, Any]]:
    if not config.rollovers_dir.is_dir():
        return []
    records: list[dict[str, Any]] = []
    for path in sorted(config.rollovers_dir.rglob("roll_*.json")):
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            records.append(data)
    records.sort(
        key=lambda r: (
            str(r["provider"]),
            bool(r["live_mode"]),
            str(r["root_symbol"]),
            str(r["timeframe"]),
            str(r["source_kind"]),
            int(r["roll_seq"]),
            int(r["revision_seq"]),
        )
    )
    return records


def _read_policy_records(config: ArchiveConfig) -> list[dict[str, Any]]:
    if not config.policies_dir.is_dir():
        return []
    seed_path = config.policies_dir / "policy_definitions.json"
    if not seed_path.is_file():
        return []
    data = json.loads(seed_path.read_text(encoding="utf-8"))
    policies = data.get("policies", []) if isinstance(data, dict) else []
    return [p for p in policies if isinstance(p, dict)]


def _read_causal_feature_records(config: ArchiveConfig) -> list[dict[str, Any]]:
    if not config.features_dir.is_dir():
        return []
    records: list[dict[str, Any]] = []
    for path in sorted(config.features_dir.rglob("features_*.json")):
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            rows = data.get("rows", [])
            if isinstance(rows, list):
                records.extend(r for r in rows if isinstance(r, dict))
            elif "event_id" in data:
                records.append(data)
    records.sort(
        key=lambda r: (
            int(r["bar_135m_close_utc"]),
            str(r["root_symbol"]),
            str(r["event_id"]),
        )
    )
    return records


def _compute_shadow_commit_sha256(outcomes: Sequence[dict[str, Any]]) -> str:
    canonical = json.dumps(list(outcomes), sort_keys=True, separators=(",", ":"), allow_nan=False)
    return _sha256_bytes(canonical.encode("utf-8"))


def _read_shadow_commit_outcomes(sim_dir: Path) -> list[dict[str, Any]]:
    """Load ``sim/shadow_commits/<campaign_id>/commit_*.json`` in strict ``(campaign_id, revision_seq ASC)`` order."""
    shadow_root = sim_dir / "shadow_commits"
    if not shadow_root.is_dir():
        return []

    by_campaign: dict[str, list[dict[str, Any]]] = {}
    for path in shadow_root.rglob("commit_*.json"):
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise PublishError(f"Shadow commit file is not a JSON object: {path}")
        schema_ver = data.get("schema_version")
        if schema_ver != "bt7h.sim.shadow_commit.v1":
            raise PublishError(f"Unsupported shadow commit schema_version {schema_ver!r} in {path}")
        campaign_id = data.get("campaign_id")
        rev_seq = data.get("revision_seq")
        commit_id = data.get("commit_id")
        commit_sha = data.get("commit_sha256")
        outcomes = data.get("action_outcomes")
        if (
            not isinstance(campaign_id, str)
            or not campaign_id.strip()
            or isinstance(rev_seq, bool)
            or not isinstance(rev_seq, int)
            or rev_seq < 1
            or not isinstance(commit_id, str)
            or not commit_id.strip()
            or not isinstance(commit_sha, str)
            or not isinstance(outcomes, list)
        ):
            raise PublishError(f"Malformed shadow commit envelope in {path}")
        expected_sha = _compute_shadow_commit_sha256(outcomes)
        if commit_sha != expected_sha:
            raise PublishError(
                f"Shadow commit SHA-256 mismatch in {path}: expected {expected_sha}, got {commit_sha}"
            )
        by_campaign.setdefault(campaign_id, []).append(data)

    ordered_outcomes: list[dict[str, Any]] = []
    for campaign_id in sorted(by_campaign):
        commits = by_campaign[campaign_id]
        revs_seen: set[int] = set()
        for entry in commits:
            rev = int(entry["revision_seq"])
            if rev in revs_seen:
                raise PublishError(
                    f"Duplicate shadow commit revision_seq={rev} for campaign {campaign_id}"
                )
            revs_seen.add(rev)
        commits.sort(key=lambda c: int(c["revision_seq"]))

        prev_rev: int | None = None
        prev_commit_id: str | None = None
        for entry in commits:
            rev = int(entry["revision_seq"])
            entry_prev_id = entry.get("prev_commit_id")
            if prev_rev is not None:
                if rev != prev_rev + 1:
                    raise PublishError(
                        f"Non-contiguous shadow commit revision_seq for {campaign_id}: "
                        f"expected {prev_rev + 1}, got {rev}"
                    )
                if entry_prev_id != prev_commit_id:
                    raise PublishError(
                        f"Broken shadow commit prev_commit_id chain for {campaign_id} rev={rev}: "
                        f"expected {prev_commit_id!r}, got {entry_prev_id!r}"
                    )
            else:
                if rev != 1:
                    raise PublishError(
                        f"Truncated shadow commit chain for {campaign_id}: "
                        f"expected genesis revision_seq=1, got {rev}"
                    )
                if entry_prev_id is not None:
                    raise PublishError(
                        f"Genesis shadow commit rev=1 for {campaign_id} must have prev_commit_id=None"
                    )
            prev_rev = rev
            prev_commit_id = str(entry["commit_id"])
            ordered_outcomes.extend(
                item for item in entry["action_outcomes"] if isinstance(item, dict)
            )
    return ordered_outcomes


def _read_sim_records(config: ArchiveConfig) -> dict[str, list[dict[str, Any]]]:
    buckets: dict[str, list[dict[str, Any]]] = {
        "account_cost_profiles": [],
        "campaign_manifests": [],
        "action_outcomes": [],
        "portfolio_runs": [],
        "equity_ledger_rows": [],
        "journal_entries": [],
    }
    if not config.sim_dir.is_dir():
        return buckets
    shadow_root = config.sim_dir / "shadow_commits"
    for path in sorted(config.sim_dir.rglob("*.json")):
        if not path.is_file():
            continue
        if shadow_root in path.parents:
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            continue
        for key in buckets:
            items = data.get(key)
            if isinstance(items, list):
                buckets[key].extend(item for item in items if isinstance(item, dict))
    buckets["action_outcomes"].extend(_read_shadow_commit_outcomes(config.sim_dir))
    return buckets


def _read_eval_records(config: ArchiveConfig) -> dict[str, list[dict[str, Any]]]:
    buckets: dict[str, list[dict[str, Any]]] = {
        "evaluation_campaigns": [],
        "trial_ledger_entries": [],
        "strategy_registry_entries": [],
        "evaluation_runs": [],
    }
    if not config.eval_dir.is_dir():
        return buckets
    for path in sorted(config.eval_dir.rglob("*.json")):
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            continue
        for key in buckets:
            items = data.get(key)
            if isinstance(items, list):
                buckets[key].extend(item for item in items if isinstance(item, dict))
    return buckets


def set_explicit_rollback(
    config: ArchiveConfig,
    *,
    generation_id: str,
    reason: str,
) -> dict[str, Any]:
    """Repoint ``CURRENT.json`` to an earlier committed generation without mutating manifests."""
    if not reason.strip():
        raise ValueError("Rollback reason must be non-empty")
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        manifest_path = config.generations_dir / generation_id / "manifest.json"
        if not manifest_path.is_file():
            raise FileNotFoundError(f"Committed manifest not found: {manifest_path}")
        manifest_sha = _sha256_file(manifest_path)
        pointer_payload = {
            "schema_version": "bt7h.archive.current.v1",
            "generation_id": generation_id,
            "manifest_rel_path": f"generations/{generation_id}/manifest.json",
            "manifest_sha256": manifest_sha,
            "selection_mode": "EXPLICIT_ROLLBACK",
            "reason": reason.strip(),
            "updated_at_utc": int(datetime.now(UTC).timestamp()),
        }
        _atomic_write_json(config.current_pointer_path, pointer_payload)

        entries = _read_committed_manifests(config)
        finalizations = _read_finalization_records(config)
        calendar_events = _read_calendar_event_records(config)
        rollovers = _read_rollover_records(config)
        policies = _read_policy_records(config)
        causal_features = _read_causal_feature_records(config)
        sim_records = _read_sim_records(config)
        eval_records = _read_eval_records(config)
        run_records = []
        for m, _, _ in entries:
            rs = m.get("run_summary")
            if isinstance(rs, dict):
                run_records.append({**rs, "current_pointer_action": "REBUILT_FROM_MANIFEST"})
        rebuild_catalog_from_manifests(
            config,
            entries,
            active_generation_id=generation_id,
            run_records=run_records,
            finalization_records=finalizations,
            calendar_events=calendar_events,
            rollover_records=rollovers,
            policy_definitions=policies,
            causal_features=causal_features,
            account_cost_profiles=sim_records["account_cost_profiles"],
            campaign_manifests=sim_records["campaign_manifests"],
            action_outcomes=sim_records["action_outcomes"],
            portfolio_runs=sim_records["portfolio_runs"],
            equity_ledger_rows=sim_records["equity_ledger_rows"],
            journal_entries=sim_records["journal_entries"],
            evaluation_campaigns=eval_records["evaluation_campaigns"],
            trial_ledger_entries=eval_records["trial_ledger_entries"],
            strategy_registry_entries=eval_records["strategy_registry_entries"],
            evaluation_runs=eval_records["evaluation_runs"],
        )
        return pointer_payload


def recover_wp1a_state(config: ArchiveConfig) -> RecoveryReport:
    """Clean pre-manifest orphans and rebuild CURRENT.json/DuckDB/ledger from committed manifests."""
    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        orphans = _cleanup_pre_manifest_orphans(config)
        entries = _read_committed_manifests(config)
        finalizations = _read_finalization_records(config)
        committed_ids = tuple(str(m["generation_id"]) for m, _, _ in entries)

        existing_ptr = _read_current_pointer(config)
        ptr_valid = _is_valid_committed_pointer(config, existing_ptr)

        active_gen_id: str | None = None
        pointer_action = "NONE_COMMITTED"

        if entries:
            latest_manifest, latest_sha, latest_rel = entries[-1]
            latest_id = str(latest_manifest["generation_id"])
            if (
                ptr_valid
                and existing_ptr is not None
                and existing_ptr.get("selection_mode") == "EXPLICIT_ROLLBACK"
            ):
                active_gen_id = str(existing_ptr["generation_id"])
                pointer_action = "PRESERVED_EXPLICIT_ROLLBACK"
            elif (
                ptr_valid
                and existing_ptr is not None
                and existing_ptr.get("generation_id") == latest_id
            ):
                active_gen_id = latest_id
                pointer_action = "CURRENT_ALREADY_ALIGNED"
            else:
                pointer_payload = {
                    "schema_version": "bt7h.archive.current.v1",
                    "generation_id": latest_id,
                    "manifest_rel_path": latest_rel,
                    "manifest_sha256": latest_sha,
                    "selection_mode": "AUTO_LATEST",
                    "reason": "Recovered active pointer to latest committed manifest",
                    "updated_at_utc": int(datetime.now(UTC).timestamp()),
                }
                _atomic_write_json(config.current_pointer_path, pointer_payload)
                active_gen_id = latest_id
                pointer_action = "REPAIRED_TO_LATEST_COMMITTED"

        run_records = []
        for m, _, _ in entries:
            rs = m.get("run_summary")
            if isinstance(rs, dict):
                run_records.append({**rs, "current_pointer_action": "RECOVERED_FROM_MANIFEST"})

        rebuild_catalog_from_manifests(
            config,
            entries,
            active_generation_id=active_gen_id,
            run_records=run_records,
            finalization_records=finalizations,
        )
        _rebuild_ledger_jsonl(config, entries)

        return RecoveryReport(
            orphans_removed=tuple(orphans),
            committed_generations=committed_ids,
            active_generation_id=active_gen_id,
            current_pointer_action=pointer_action,
            catalog_rebuilt=True,
        )


def verify_warehouse(config: ArchiveConfig) -> VerifyReport:
    """Strictly read-only integrity verification of manifests, Parquet files, CURRENT.json, and DuckDB."""
    errors: list[str] = []
    entries = _read_committed_manifests(config)
    committed_ids = tuple(str(m["generation_id"]) for m, _, _ in entries)
    verified_files = 0

    pointer = _read_current_pointer(config)
    active_gen_id: str | None = None
    selection_mode: str | None = None
    if entries:
        if pointer is None:
            errors.append("Missing or corrupt CURRENT.json despite committed generations.")
        elif not _is_valid_committed_pointer(config, pointer):
            errors.append("CURRENT.json points to missing generation or manifest SHA-256 mismatch.")
        else:
            active_gen_id = str(pointer["generation_id"])
            selection_mode = str(pointer.get("selection_mode") or "UNKNOWN")

    for manifest, _, _ in entries:
        gen_id = str(manifest["generation_id"])
        gen_dir = config.generations_dir / gen_id
        horizon = int(manifest["capture_horizon_utc"])

        prov_info = manifest.get("scratch_provenance")
        if isinstance(prov_info, dict):
            prov_path = gen_dir / str(prov_info["rel_path"])
            if not prov_path.is_file():
                errors.append(f"{gen_id}: missing scratch provenance file {prov_path}")
            elif _sha256_file(prov_path) != prov_info["sha256"]:
                errors.append(f"{gen_id}: scratch provenance SHA-256 mismatch")

        for ds in manifest.get("datasets", []):
            pq_path = gen_dir / str(ds["rel_path"])
            if not pq_path.is_file():
                errors.append(f"{gen_id}: missing Parquet file {pq_path}")
                continue
            actual_size = int(pq_path.stat().st_size)
            if actual_size != int(ds["file_size_bytes"]):
                errors.append(
                    f"{gen_id} {ds['rel_path']}: size mismatch ({actual_size} != {ds['file_size_bytes']})"
                )
            actual_sha = _sha256_file(pq_path)
            if actual_sha != str(ds["file_sha256"]):
                errors.append(f"{gen_id} {ds['rel_path']}: SHA-256 mismatch")
                continue

            try:
                table = pq.read_table(pq_path)
            except (OSError, pa.ArrowInvalid) as exc:
                errors.append(f"{gen_id} {ds['rel_path']}: unreadable Parquet ({exc})")
                continue

            if table.num_rows != int(ds["row_count"]):
                errors.append(
                    f"{gen_id} {ds['rel_path']}: row_count mismatch ({table.num_rows} != {ds['row_count']})"
                )
            if table.num_rows > 0:
                times = table["time"].to_pylist()
                if any(times[i] >= times[i + 1] for i in range(len(times) - 1)):
                    errors.append(f"{gen_id} {ds['rel_path']}: timestamps not strictly sorted/unique")
                if times[0] != ds["min_time_utc"] or times[-1] != ds["max_time_utc"]:
                    errors.append(f"{gen_id} {ds['rel_path']}: min/max time mismatch")
                if times[-1] > horizon:
                    errors.append(f"{gen_id} {ds['rel_path']}: bar exceeds capture_horizon_utc")
                closed_vals = table["is_closed"].to_pylist()
                if not all(bool(v) for v in closed_vals):
                    errors.append(f"{gen_id} {ds['rel_path']}: contains non-closed bar")

            verified_files += 1

    if not config.duckdb_path.is_file():
        errors.append(f"Missing DuckDB catalog: {config.duckdb_path}")
    else:
        conn = open_catalog(
            config.duckdb_path,
            read_only=True,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            tables = list_catalog_tables(conn)
            if tuple(tables) not in ALLOWED_SCHEMA_TABLE_SETS:
                errors.append(
                    f"DuckDB schema table mismatch: expected one of {ALLOWED_SCHEMA_TABLE_SETS}, got {tables}"
                )
            else:
                gen_rows = conn.execute(
                    "SELECT generation_id, manifest_sha256, is_active FROM archive_generations"
                ).fetchall()
                db_gens = {str(r[0]): (str(r[1]), bool(r[2])) for r in gen_rows}
                for manifest, m_sha, _ in entries:
                    gid = str(manifest["generation_id"])
                    if gid not in db_gens:
                        errors.append(f"DuckDB archive_generations missing {gid}")
                    elif db_gens[gid][0] != m_sha:
                        errors.append(f"DuckDB archive_generations SHA-256 mismatch for {gid}")
                    expected_active = gid == active_gen_id
                    if gid in db_gens and db_gens[gid][1] != expected_active:
                        errors.append(
                            f"DuckDB is_active mismatch for {gid} "
                            f"(expected {expected_active}, got {db_gens[gid][1]})"
                        )
                fin_records = _read_finalization_records(config)
                committed_set = set(committed_ids)
                for fin in fin_records:
                    if str(fin.get("generation_id")) not in committed_set:
                        errors.append(
                            f"Finalization record references uncommitted generation {fin.get('generation_id')}"
                        )
                db_fin_count = conn.execute(
                    "SELECT COUNT(*) FROM contract_finalizations"
                ).fetchone()[0]
                if int(db_fin_count) != len(fin_records):
                    errors.append(
                        f"DuckDB contract_finalizations count mismatch ({db_fin_count} != {len(fin_records)})"
                    )
        finally:
            conn.close()

    return VerifyReport(
        ok=len(errors) == 0,
        committed_generations=committed_ids,
        active_generation_id=active_gen_id,
        selection_mode=selection_mode,
        verified_files=verified_files,
        errors=tuple(errors),
    )
