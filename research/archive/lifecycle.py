"""Horizon-driven contract finalization and additive superseding revisions (WP1B, R3, F04)."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from research.archive.catalog import (
    _DEFAULT_LIFECYCLE_SEEDS,
    ensure_archive_schema,
    open_catalog,
    project_finalization_to_catalog,
    seed_contract_lifecycle,
)
from research.archive.config import ArchiveConfig
from research.archive.lock import WarehouseWriterLock
from research.archive.publisher import (
    PublishDatasetInput,
    PublishResult,
    _atomic_write_json,
    _is_valid_committed_pointer,
    _read_current_pointer,
    _read_finalization_records,
    _sha256_file,
    publish_generation,
)

VALID_TERMINAL_POLICIES = frozenset(
    {
        "POST_EXPIRY_COMPLETE",
        "FND_LIMITED_RESEARCH_HORIZON",
    }
)
MGC_G27_CONTRACT_ID = "CON.F.US.MGC.G27"
MGC_G27_EXPIRY_UTC = 1803506400  # 2027-02-24T22:00:00Z (COMEX 3rd-last business day)
MGC_G27_FND_UTC = 1801267200  # 2027-01-29T00:00:00Z


class LifecycleError(RuntimeError):
    """Raised when contract finalization or superseding revision violates R3/F04 invariants."""


@dataclass(frozen=True)
class FinalizationResult:
    """Immutable terminal finalization record committed for one contract."""

    provider: str
    live_mode: bool
    contract_id: str
    finalization_seq: int
    generation_id: str
    finalization_status: str
    terminal_target_utc: int
    terminal_policy: str
    coverage_pct_1m: float | None
    coverage_pct_15m: float | None
    reason: str
    finalized_at_utc: int
    record_path: Path


def _lookup_lifecycle_defaults(
    config: ArchiveConfig,
    *,
    provider: str,
    live_mode: bool,
    contract_id: str,
) -> tuple[int | None, str | None]:
    if config.duckdb_path.is_file():
        conn = open_catalog(
            config.duckdb_path,
            read_only=True,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            row = conn.execute(
                """
                SELECT terminal_target_utc, terminal_policy
                FROM contract_lifecycle
                WHERE provider = ? AND live_mode = ? AND contract_id = ?
                """,
                [provider, live_mode, contract_id],
            ).fetchone()
            if row is not None:
                return int(row[0]), str(row[1])
        finally:
            conn.close()

    for seed in _DEFAULT_LIFECYCLE_SEEDS:
        if seed[0] == provider and bool(seed[1]) == live_mode and seed[2] == contract_id:
            return int(seed[8]), str(seed[9])
    return None, None


def finalize_contract(
    config: ArchiveConfig,
    *,
    contract_id: str,
    reason: str,
    provider: str = "topstepx",
    live_mode: bool = False,
    generation_id: str | None = None,
    terminal_policy: str | None = None,
    terminal_target_utc: int | None = None,
    allow_unavailable_tail: bool = False,
    unresolved_provenance_conflicts: int = 0,
    as_of_utc: int | None = None,
) -> FinalizationResult:
    """Record terminal contract finalization separately from immutable snapshot manifests (R3, F04)."""
    if not reason.strip():
        raise LifecycleError("Finalization reason must be non-empty")
    if unresolved_provenance_conflicts < 0:
        raise LifecycleError("unresolved_provenance_conflicts must be >= 0")

    norm_provider = provider.strip().lower()
    norm_contract = contract_id.strip().upper()
    eff_as_of = int(datetime.now(UTC).timestamp()) if as_of_utc is None else int(as_of_utc)

    with WarehouseWriterLock(config.lock_path, timeout_sec=config.lock_timeout_sec):
        if generation_id is None:
            ptr = _read_current_pointer(config)
            if not _is_valid_committed_pointer(config, ptr) or ptr is None:
                raise LifecycleError(
                    "Cannot resolve active generation from CURRENT.json; supply --generation-id."
                )
            eff_gen_id = str(ptr["generation_id"])
        else:
            eff_gen_id = generation_id.strip()

        manifest_path = config.generations_dir / eff_gen_id / "manifest.json"
        if not manifest_path.is_file():
            raise LifecycleError(f"Pinned generation manifest not found: {manifest_path}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest_horizon = int(manifest["capture_horizon_utc"])

        default_target, default_policy = _lookup_lifecycle_defaults(
            config,
            provider=norm_provider,
            live_mode=live_mode,
            contract_id=norm_contract,
        )
        eff_target = int(terminal_target_utc) if terminal_target_utc is not None else default_target
        eff_policy = terminal_policy.strip() if terminal_policy is not None else default_policy

        if eff_target is None or eff_policy is None:
            raise LifecycleError(
                f"No sourced terminal_target_utc/terminal_policy for {norm_contract}; "
                "provide both explicitly."
            )
        if eff_policy not in VALID_TERMINAL_POLICIES:
            raise LifecycleError(
                f"Unsupported terminal_policy {eff_policy!r}; expected one of {sorted(VALID_TERMINAL_POLICIES)}"
            )

        # R3 invariant: never hardcode MGC.G27 FND (2027-01-29) as POST_EXPIRY_COMPLETE
        if (
            norm_contract == MGC_G27_CONTRACT_ID
            and eff_policy == "POST_EXPIRY_COMPLETE"
            and eff_target < MGC_G27_EXPIRY_UTC
        ):
            raise LifecycleError(
                "R3 violation: CON.F.US.MGC.G27 FND (2027-01-29) cannot be marked "
                "POST_EXPIRY_COMPLETE before expiration (2027-02-24); use "
                "terminal_target_utc >= 1803506400 or policy FND_LIMITED_RESEARCH_HORIZON."
            )

        if eff_as_of < eff_target and not allow_unavailable_tail:
            raise LifecycleError(
                f"Contract {norm_contract} has not reached terminal_target_utc={eff_target} "
                f"(as_of_utc={eff_as_of}); pass allow_unavailable_tail=True only when "
                "terminal tail data is confirmed unavailable."
            )

        cov_1m: float | None = None
        cov_15m: float | None = None
        matched_any = False
        for ds in manifest.get("datasets", []):
            if (
                str(ds.get("provider", "")).lower() == norm_provider
                and bool(ds.get("live_mode")) == bool(live_mode)
                and str(ds.get("contract_id", "")).upper() == norm_contract
                and str(ds.get("source_kind", "")) == "native"
            ):
                matched_any = True
                tf = str(ds.get("timeframe", "")).lower()
                pct = ds.get("coverage", {}).get("coverage_pct")
                if tf == "1m" and pct is not None:
                    cov_1m = float(pct)
                elif tf == "15m" and pct is not None:
                    cov_15m = float(pct)

        if not matched_any:
            raise LifecycleError(
                f"No native dataset rows for ({norm_provider}, {live_mode}, {norm_contract}) "
                f"in generation {eff_gen_id}"
            )

        tail_reached = manifest_horizon >= eff_target and eff_as_of >= eff_target
        is_complete = (
            not allow_unavailable_tail
            and tail_reached
            and unresolved_provenance_conflicts == 0
            and cov_1m is not None
            and cov_1m >= 99.0
            and cov_15m is not None
            and cov_15m >= 99.0
        )
        final_status = (
            "FINALIZED_COMPLETE" if is_complete else "FINALIZED_INCOMPLETE_PROVIDER_GAP"
        )

        existing = [
            r
            for r in _read_finalization_records(config)
            if str(r["provider"]).lower() == norm_provider
            and bool(r["live_mode"]) == bool(live_mode)
            and str(r["contract_id"]).upper() == norm_contract
        ]
        next_seq = max((int(r["finalization_seq"]) for r in existing), default=0) + 1
        finalized_at_utc = int(datetime.now(UTC).timestamp())

        mode_label = "live" if live_mode else "sim"
        record_path = (
            config.finalizations_dir
            / norm_provider
            / mode_label
            / norm_contract
            / f"finalization_{next_seq:04d}.json"
        )
        record_payload: dict[str, Any] = {
            "schema_version": "bt7h.archive.finalization.v1",
            "provider": norm_provider,
            "live_mode": bool(live_mode),
            "contract_id": norm_contract,
            "finalization_seq": next_seq,
            "generation_id": eff_gen_id,
            "manifest_sha256": _sha256_file(manifest_path),
            "manifest_capture_horizon_utc": manifest_horizon,
            "finalization_status": final_status,
            "terminal_target_utc": eff_target,
            "terminal_policy": eff_policy,
            "coverage_pct_1m": cov_1m,
            "coverage_pct_15m": cov_15m,
            "allow_unavailable_tail": bool(allow_unavailable_tail),
            "unresolved_provenance_conflicts": int(unresolved_provenance_conflicts),
            "reason": reason.strip(),
            "finalized_at_utc": finalized_at_utc,
        }
        _atomic_write_json(record_path, record_payload)

        conn = open_catalog(
            config.duckdb_path,
            read_only=False,
            memory_limit=config.duckdb_memory_limit,
            threads=config.duckdb_threads,
        )
        try:
            conn.execute("BEGIN TRANSACTION")
            ensure_archive_schema(conn)
            seed_contract_lifecycle(conn)
            project_finalization_to_catalog(conn, record_payload)
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
        finally:
            conn.close()

        return FinalizationResult(
            provider=norm_provider,
            live_mode=bool(live_mode),
            contract_id=norm_contract,
            finalization_seq=next_seq,
            generation_id=eff_gen_id,
            finalization_status=final_status,
            terminal_target_utc=eff_target,
            terminal_policy=eff_policy,
            coverage_pct_1m=cov_1m,
            coverage_pct_15m=cov_15m,
            reason=reason.strip(),
            finalized_at_utc=finalized_at_utc,
            record_path=record_path,
        )


def supersede_generation(
    config: ArchiveConfig,
    *,
    supersedes_generation_id: str,
    reason: str,
    datasets: Sequence[PublishDatasetInput],
    capture_horizon_utc: int,
    run_id: str,
    heal_status: str = "SKIPPED_NOT_REQUESTED",
    scratch_dir: Path | None = None,
) -> PublishResult:
    """Publish an additive superseding generation while leaving prior manifests untouched (F04)."""
    if not reason.strip():
        raise LifecycleError("Supersede reason must be non-empty")
    prior_id = supersedes_generation_id.strip()
    prior_manifest_path = config.generations_dir / prior_id / "manifest.json"
    if not prior_manifest_path.is_file():
        raise LifecycleError(f"Target generation to supersede does not exist: {prior_id}")
    prior_manifest = json.loads(prior_manifest_path.read_text(encoding="utf-8"))
    for ds in prior_manifest.get("datasets", []):
        pq_path = config.generations_dir / prior_id / str(ds["rel_path"])
        if not pq_path.is_file() or _sha256_file(pq_path) != str(ds["file_sha256"]):
            raise LifecycleError(
                f"Prior generation {prior_id} failed SHA-256 verification before supersede"
            )

    return publish_generation(
        config,
        datasets=datasets,
        capture_horizon_utc=capture_horizon_utc,
        run_id=run_id,
        heal_status=heal_status,
        scratch_dir=scratch_dir,
        supersedes_generation_id=prior_id,
        supersede_reason=reason.strip(),
    )
