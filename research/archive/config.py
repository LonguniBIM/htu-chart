"""Canonical configuration, path/filesystem guards, and Polars/resource enforcement."""

from __future__ import annotations

import ctypes
import os
import shutil
import sys
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import psutil

REPO_ROOT = Path(__file__).resolve().parents[2]
BACKEND_DIR = REPO_ROOT / "backend"
DEFAULT_WAREHOUSE_DIR = Path(r"D:\01_DCMvn\Workspace\Lightchart\bt7h-research-warehouse")
DEFAULT_MIRROR_DIR = Path(r"E:\Backups\bt7h-research-warehouse")
DEFAULT_SOURCE_DATA_DIR = REPO_ROOT / "data"

REQUIRED_POLARS_MAX_THREADS = 2
DEFAULT_DUCKDB_MEMORY_LIMIT = "2GiB"
DEFAULT_DUCKDB_THREADS = 2
DEFAULT_RSS_STOP_BYTES = 4 * 1024**3
DEFAULT_MIN_FREE_DISK_BYTES = 10 * 1024**3
DEFAULT_MIN_FREE_RAM_BYTES = 2 * 1024**3
DEFAULT_LOCK_TIMEOUT_SEC = 5.0

_DRIVE_REMOTE = 4
_SYNC_FOLDER_MARKERS = (
    "google drive",
    "googledrive",
    "my drive",
    "onedrive",
    "dropbox",
    "icloud",
    "box sync",
    "nextcloud",
    "mega",
)


class ConfigError(ValueError):
    """Raised when archive configuration, path isolation, or thread policy is invalid."""


ResourceGuardReason = Literal["RSS_LIMIT", "DISK_LOW", "RAM_LOW"]


class ResourceGuardError(RuntimeError):
    """Raised when process RSS, free RAM, or free disk falls outside safe limits."""

    def __init__(
        self,
        message: str = "",
        *,
        reason: ResourceGuardReason | None = None,
    ) -> None:
        super().__init__(message)
        self.reason: ResourceGuardReason | None = reason


def ensure_backend_engine_on_path(repo_root: Path | None = None) -> Path:
    """Add ``<repo_root>/backend`` to ``sys.path`` for pure ``app.engine.*`` imports only."""
    root = (repo_root or REPO_ROOT).resolve()
    backend_path = root / "backend"
    if not backend_path.is_dir():
        raise ConfigError(f"Backend directory not found: {backend_path}")
    backend_str = str(backend_path)
    if backend_str not in sys.path:
        sys.path.insert(0, backend_str)
    return backend_path


def enforce_polars_thread_env(env: MutableMapping[str, str] | None = None) -> int:
    """Enforce ``POLARS_MAX_THREADS=2`` prior to any ``polars`` import and ban ``PL_MAX_THREADS``."""
    target_env = os.environ if env is None else env

    deprecated_val = target_env.get("PL_MAX_THREADS")
    if deprecated_val is not None and deprecated_val.strip() != "":
        raise ConfigError(
            "Forbidden deprecated env var PL_MAX_THREADS detected; "
            "use POLARS_MAX_THREADS=2 before process startup."
        )

    existing = target_env.get("POLARS_MAX_THREADS")
    if existing is not None and existing.strip() != "":
        if existing.strip() != str(REQUIRED_POLARS_MAX_THREADS):
            raise ConfigError(
                f"POLARS_MAX_THREADS must be {REQUIRED_POLARS_MAX_THREADS}, got {existing!r}"
            )

    if target_env is os.environ and "polars" in sys.modules:
        polars_mod = sys.modules["polars"]
        pool_size = int(polars_mod.thread_pool_size())
        if pool_size != REQUIRED_POLARS_MAX_THREADS:
            raise ConfigError(
                f"polars was already imported with thread_pool_size()={pool_size}; "
                f"expected {REQUIRED_POLARS_MAX_THREADS}."
            )

    target_env["POLARS_MAX_THREADS"] = str(REQUIRED_POLARS_MAX_THREADS)
    return REQUIRED_POLARS_MAX_THREADS


def verify_polars_thread_pool() -> int:
    """Enforce env policy, import Polars, and verify ``polars.thread_pool_size() == 2``."""
    enforce_polars_thread_env()
    import polars as pl

    size = int(pl.thread_pool_size())
    if size != REQUIRED_POLARS_MAX_THREADS:
        raise ConfigError(
            f"Polars initialized with thread_pool_size()={size}, "
            f"expected {REQUIRED_POLARS_MAX_THREADS}."
        )
    return size


def _strip_win_extended_prefix(path: Path) -> Path:
    if os.name == "nt":
        raw = str(path)
        if raw.startswith("\\\\?\\UNC\\"):
            return Path("\\\\" + raw[8:])
        if raw.startswith("\\\\?\\"):
            return Path(raw[4:])
    return path


def _normalize_path(raw: str | Path) -> Path:
    raw_str = str(raw).strip()
    if not raw_str:
        raise ConfigError("Path must not be empty")
    expanded = os.path.expandvars(os.path.expanduser(raw_str))
    resolved = Path(expanded).resolve(strict=False)
    return _strip_win_extended_prefix(resolved)


def _is_unc_or_network_path(raw: str | Path, resolved: Path) -> bool:
    raw_s = str(raw).strip()
    res_s = str(resolved)
    if raw_s.startswith(("\\\\", "//")) or res_s.startswith(("\\\\", "//")):
        return True
    if os.name == "nt":
        drive = resolved.drive
        if drive and len(drive) >= 2 and drive[1] == ":":
            root_path = f"{drive}\\"
            try:
                drive_type = ctypes.windll.kernel32.GetDriveTypeW(root_path)
                if drive_type == _DRIVE_REMOTE:
                    return True
            except (AttributeError, OSError):
                return False
    return False


def _is_sync_folder_path(resolved: Path) -> bool:
    parts_low = [part.strip().lower() for part in resolved.parts if part]
    joined = resolved.as_posix().lower()
    return any(
        marker in part or marker in joined
        for marker in _SYNC_FOLDER_MARKERS
        for part in parts_low
    )


def _validate_duckdb_safe_location(raw: str | Path, resolved: Path, label: str) -> None:
    if _is_unc_or_network_path(raw, resolved):
        raise ConfigError(
            f"{label} ({resolved}) is on a UNC/SMB network path; mutable DuckDB files are forbidden."
        )
    if _is_sync_folder_path(resolved):
        raise ConfigError(
            f"{label} ({resolved}) is inside a cloud-sync folder; mutable DuckDB files are forbidden."
        )


def _paths_overlap(a: Path, b: Path) -> bool:
    norm_a = Path(os.path.normcase(str(a)))
    norm_b = Path(os.path.normcase(str(b)))
    return norm_a == norm_b or norm_a.is_relative_to(norm_b) or norm_b.is_relative_to(norm_a)


def default_external_alert_dir(warehouse_dir: Path) -> Path:
    """Return sibling directory strictly outside ``warehouse_dir`` for external alert fence/journal."""
    return warehouse_dir.parent / f"{warehouse_dir.name}_external_alerts"


@dataclass(frozen=True)
class ArchiveConfig:
    """Validated immutable configuration for WP1A local research archive."""

    repo_root: Path
    source_data_dir: Path
    warehouse_dir: Path
    mirror_dir: Path
    gdrive_backup_dir: Path | None
    polars_max_threads: int = REQUIRED_POLARS_MAX_THREADS
    duckdb_memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT
    duckdb_threads: int = DEFAULT_DUCKDB_THREADS
    rss_stop_bytes: int = DEFAULT_RSS_STOP_BYTES
    min_free_disk_bytes: int = DEFAULT_MIN_FREE_DISK_BYTES
    min_free_ram_bytes: int = DEFAULT_MIN_FREE_RAM_BYTES
    lock_timeout_sec: float = DEFAULT_LOCK_TIMEOUT_SEC
    external_alert_dir: Path | None = None

    def __post_init__(self) -> None:
        if self.external_alert_dir is None:
            object.__setattr__(
                self,
                "external_alert_dir",
                default_external_alert_dir(self.warehouse_dir),
            )

    @property
    def locks_dir(self) -> Path:
        return self.warehouse_dir / "locks"

    @property
    def lock_path(self) -> Path:
        return self.locks_dir / "warehouse.lock"

    @property
    def lock_meta_path(self) -> Path:
        return self.locks_dir / "warehouse.lock.meta.json"

    @property
    def staging_dir(self) -> Path:
        return self.warehouse_dir / "staging"

    @property
    def generations_dir(self) -> Path:
        return self.warehouse_dir / "generations"

    @property
    def manifests_dir(self) -> Path:
        return self.warehouse_dir / "manifests"

    @property
    def ledger_path(self) -> Path:
        return self.manifests_dir / "snapshot_ledger.jsonl"

    @property
    def catalog_dir(self) -> Path:
        return self.warehouse_dir / "catalog"

    @property
    def duckdb_path(self) -> Path:
        return self.catalog_dir / "warehouse.duckdb"

    @property
    def current_pointer_path(self) -> Path:
        return self.warehouse_dir / "CURRENT.json"

    @property
    def finalizations_dir(self) -> Path:
        return self.warehouse_dir / "finalizations"

    @property
    def calendar_dir(self) -> Path:
        return self.warehouse_dir / "calendar"

    @property
    def rollovers_dir(self) -> Path:
        return self.warehouse_dir / "rollovers"

    @property
    def policies_dir(self) -> Path:
        return self.warehouse_dir / "policies"

    @property
    def features_dir(self) -> Path:
        return self.warehouse_dir / "features"

    @property
    def sim_dir(self) -> Path:
        return self.warehouse_dir / "sim"

    @property
    def eval_dir(self) -> Path:
        return self.warehouse_dir / "eval"

    @property
    def ops_dir(self) -> Path:
        return self.warehouse_dir / "ops"

    @property
    def recovery_log_path(self) -> Path:
        return self.manifests_dir / "recovery_log.jsonl"

    @property
    def offdevice_backup_state_path(self) -> Path:
        return self.manifests_dir / "offdevice_backup_state.json"

    @property
    def source_metadata_db(self) -> Path:
        return self.source_data_dir / "metadata.db"

    @property
    def source_parquet_dir(self) -> Path:
        return self.source_data_dir / "parquet"


@dataclass(frozen=True)
class ResourceSnapshot:
    """Point-in-time process memory, OS free RAM, and warehouse disk free space."""

    rss_bytes: int
    available_ram_bytes: int
    free_disk_bytes: int


def load_archive_config(
    env: Mapping[str, str] | None = None,
    *,
    repo_root: Path | None = None,
    warehouse_dir: str | Path | None = None,
    mirror_dir: str | Path | None = None,
    gdrive_backup_dir: str | Path | None = None,
    source_data_dir: str | Path | None = None,
    external_alert_dir: str | Path | None = None,
) -> ArchiveConfig:
    """Load and strictly validate canonical paths and resource limits."""
    enforce_polars_thread_env()
    active_env = os.environ if env is None else env

    deprecated_polars = active_env.get("PL_MAX_THREADS")
    if deprecated_polars is not None and deprecated_polars.strip() != "":
        raise ConfigError(
            "Forbidden deprecated env var PL_MAX_THREADS detected; use POLARS_MAX_THREADS=2."
        )

    eff_repo_root = _normalize_path(repo_root if repo_root is not None else REPO_ROOT)
    raw_source = (
        source_data_dir
        if source_data_dir is not None
        else active_env.get("BT7H_SOURCE_DATA_DIR") or (eff_repo_root / "data")
    )
    eff_source_data_dir = _normalize_path(raw_source)

    raw_warehouse = (
        warehouse_dir
        if warehouse_dir is not None
        else active_env.get("BT7H_WAREHOUSE_DIR") or DEFAULT_WAREHOUSE_DIR
    )
    eff_warehouse_dir = _normalize_path(raw_warehouse)

    legacy_alias = active_env.get("RESEARCH_WAREHOUSE_DIR")
    if legacy_alias is not None and legacy_alias.strip() != "":
        norm_alias = _normalize_path(legacy_alias)
        if os.name == "nt":
            same_alias = os.path.normcase(str(norm_alias)) == os.path.normcase(
                str(eff_warehouse_dir)
            )
        else:
            same_alias = norm_alias == eff_warehouse_dir
        if not same_alias:
            raise ConfigError(
                "Alias drift rejected: RESEARCH_WAREHOUSE_DIR "
                f"({norm_alias}) != BT7H_WAREHOUSE_DIR ({eff_warehouse_dir})."
            )

    raw_mirror = (
        mirror_dir
        if mirror_dir is not None
        else active_env.get("BT7H_MIRROR_DIR") or DEFAULT_MIRROR_DIR
    )
    eff_mirror_dir = _normalize_path(raw_mirror)

    raw_gdrive = (
        gdrive_backup_dir
        if gdrive_backup_dir is not None
        else active_env.get("BT7H_GDRIVE_BACKUP_DIR")
    )
    eff_gdrive_dir = _normalize_path(raw_gdrive) if raw_gdrive and str(raw_gdrive).strip() else None

    _validate_duckdb_safe_location(raw_warehouse, eff_warehouse_dir, "BT7H_WAREHOUSE_DIR")

    protected_pairs: list[tuple[str, Path, str, Path]] = [
        ("BT7H_WAREHOUSE_DIR", eff_warehouse_dir, "repo_root", eff_repo_root),
        ("BT7H_WAREHOUSE_DIR", eff_warehouse_dir, "source_data_dir", eff_source_data_dir),
        ("BT7H_WAREHOUSE_DIR", eff_warehouse_dir, "BT7H_MIRROR_DIR", eff_mirror_dir),
        ("BT7H_MIRROR_DIR", eff_mirror_dir, "repo_root", eff_repo_root),
        ("BT7H_MIRROR_DIR", eff_mirror_dir, "source_data_dir", eff_source_data_dir),
    ]
    if eff_gdrive_dir is not None:
        protected_pairs.extend(
            [
                ("BT7H_GDRIVE_BACKUP_DIR", eff_gdrive_dir, "repo_root", eff_repo_root),
                ("BT7H_GDRIVE_BACKUP_DIR", eff_gdrive_dir, "source_data_dir", eff_source_data_dir),
                ("BT7H_GDRIVE_BACKUP_DIR", eff_gdrive_dir, "BT7H_WAREHOUSE_DIR", eff_warehouse_dir),
                ("BT7H_GDRIVE_BACKUP_DIR", eff_gdrive_dir, "BT7H_MIRROR_DIR", eff_mirror_dir),
            ]
        )

    for label_a, path_a, label_b, path_b in protected_pairs:
        if _paths_overlap(path_a, path_b):
            raise ConfigError(
                f"Path isolation violation: {label_a} ({path_a}) overlaps {label_b} ({path_b})."
            )

    raw_timeout = active_env.get("BT7H_LOCK_TIMEOUT_SEC")
    lock_timeout_sec = (
        float(raw_timeout)
        if raw_timeout is not None and raw_timeout.strip() != ""
        else DEFAULT_LOCK_TIMEOUT_SEC
    )
    if lock_timeout_sec < 0:
        raise ConfigError(f"BT7H_LOCK_TIMEOUT_SEC must be >= 0, got {lock_timeout_sec}")

    raw_min_ram = active_env.get("BT7H_MIN_FREE_RAM_BYTES")
    if raw_min_ram is not None and raw_min_ram.strip() != "":
        try:
            min_free_ram_bytes = int(raw_min_ram.strip())
        except ValueError as exc:
            raise ConfigError(
                f"BT7H_MIN_FREE_RAM_BYTES must be a positive integer, got {raw_min_ram!r}"
            ) from exc
        if min_free_ram_bytes <= 0:
            raise ConfigError(
                f"BT7H_MIN_FREE_RAM_BYTES must be > 0, got {min_free_ram_bytes}"
            )
    else:
        min_free_ram_bytes = DEFAULT_MIN_FREE_RAM_BYTES

    raw_ext_alert = (
        external_alert_dir
        if external_alert_dir is not None
        else active_env.get("BT7H_EXTERNAL_ALERT_DIR")
    )
    if raw_ext_alert is not None and str(raw_ext_alert).strip() != "":
        eff_external_alert_dir = _normalize_path(raw_ext_alert)
    else:
        eff_external_alert_dir = default_external_alert_dir(eff_warehouse_dir)

    if _paths_overlap(eff_external_alert_dir, eff_warehouse_dir):
        raise ConfigError(
            "Path isolation violation: BT7H_EXTERNAL_ALERT_DIR "
            f"({eff_external_alert_dir}) overlaps BT7H_WAREHOUSE_DIR ({eff_warehouse_dir})."
        )

    return ArchiveConfig(
        repo_root=eff_repo_root,
        source_data_dir=eff_source_data_dir,
        warehouse_dir=eff_warehouse_dir,
        mirror_dir=eff_mirror_dir,
        gdrive_backup_dir=eff_gdrive_dir,
        min_free_ram_bytes=min_free_ram_bytes,
        lock_timeout_sec=lock_timeout_sec,
        external_alert_dir=eff_external_alert_dir,
    )


def _existing_anchor_path(target: Path) -> Path:
    cursor = target
    while not cursor.exists() and cursor.parent != cursor:
        cursor = cursor.parent
    return cursor


def check_resource_guards(
    config: ArchiveConfig,
    *,
    rss_bytes: int | None = None,
    available_ram_bytes: int | None = None,
    free_disk_bytes: int | None = None,
) -> ResourceSnapshot:
    """Verify process RSS (<4 GiB), OS free RAM (>=2 GiB), and disk free (>=10 GiB)."""
    eff_rss = (
        int(psutil.Process(os.getpid()).memory_info().rss)
        if rss_bytes is None
        else int(rss_bytes)
    )
    eff_ram = (
        int(psutil.virtual_memory().available)
        if available_ram_bytes is None
        else int(available_ram_bytes)
    )
    if free_disk_bytes is None:
        anchor = _existing_anchor_path(config.warehouse_dir)
        eff_disk = int(shutil.disk_usage(anchor).free)
    else:
        eff_disk = int(free_disk_bytes)

    if eff_rss >= config.rss_stop_bytes:
        raise ResourceGuardError(
            f"Process RSS {eff_rss} bytes reached/exceeded stop threshold "
            f"{config.rss_stop_bytes} bytes (4 GiB).",
            reason="RSS_LIMIT",
        )
    if eff_disk < config.min_free_disk_bytes:
        raise ResourceGuardError(
            f"Warehouse free disk {eff_disk} bytes below minimum guard "
            f"{config.min_free_disk_bytes} bytes (10 GiB).",
            reason="DISK_LOW",
        )
    if eff_ram < config.min_free_ram_bytes:
        ram_gib = config.min_free_ram_bytes / float(1024**3)
        raise ResourceGuardError(
            f"Available OS RAM {eff_ram} bytes below minimum reserve "
            f"{config.min_free_ram_bytes} bytes ({ram_gib:g} GiB).",
            reason="RAM_LOW",
        )
    return ResourceSnapshot(
        rss_bytes=eff_rss,
        available_ram_bytes=eff_ram,
        free_disk_bytes=eff_disk,
    )
