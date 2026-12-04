"""WP1A/WP1B immutable research archive, recovery, finalization, and backup core."""

from research.archive.config import (
    REQUIRED_POLARS_MAX_THREADS,
    ArchiveConfig,
    ConfigError,
    ResourceGuardError,
    ResourceSnapshot,
    check_resource_guards,
    enforce_polars_thread_env,
    ensure_backend_engine_on_path,
    load_archive_config,
    verify_polars_thread_pool,
)

enforce_polars_thread_env()

from research.archive.backup import (
    BackupError,
    GDriveExportResult,
    MirrorResult,
    RemoteConfirmResult,
    RestoreResult,
    confirm_remote_gdrive,
    export_to_gdrive,
    mirror_warehouse_to_local,
    restore_from_mirror,
)
from research.archive.lifecycle import (
    FinalizationResult,
    LifecycleError,
    finalize_contract,
    supersede_generation,
)
from research.archive.recover import (
    FullRecoveryReport,
    RecoveryError,
    rebuild_catalog_only,
    recover_warehouse,
)

__all__ = [
    "ArchiveConfig",
    "BackupError",
    "ConfigError",
    "FinalizationResult",
    "FullRecoveryReport",
    "GDriveExportResult",
    "LifecycleError",
    "MirrorResult",
    "REQUIRED_POLARS_MAX_THREADS",
    "RecoveryError",
    "RemoteConfirmResult",
    "ResourceGuardError",
    "ResourceSnapshot",
    "RestoreResult",
    "check_resource_guards",
    "confirm_remote_gdrive",
    "enforce_polars_thread_env",
    "ensure_backend_engine_on_path",
    "export_to_gdrive",
    "finalize_contract",
    "load_archive_config",
    "mirror_warehouse_to_local",
    "rebuild_catalog_only",
    "recover_warehouse",
    "restore_from_mirror",
    "supersede_generation",
    "verify_polars_thread_pool",
]
