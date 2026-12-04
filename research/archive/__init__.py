"""WP1A immutable research archive core."""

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

__all__ = [
    "ArchiveConfig",
    "ConfigError",
    "REQUIRED_POLARS_MAX_THREADS",
    "ResourceGuardError",
    "ResourceSnapshot",
    "check_resource_guards",
    "enforce_polars_thread_env",
    "ensure_backend_engine_on_path",
    "load_archive_config",
    "verify_polars_thread_pool",
]
