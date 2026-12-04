"""V01-RES: Subprocess Polars thread pool enforcement and resource stop guards."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from research.archive.config import (
    ConfigError,
    ResourceGuardError,
    check_resource_guards,
    load_archive_config,
)


def test_v01_res_fresh_subprocess_polars_thread_pool_size_two() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    clean_env = {k: v for k, v in os.environ.items() if k not in {"POLARS_MAX_THREADS", "PL_MAX_THREADS"}}
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import os; "
                "from research.archive.config import verify_polars_thread_pool; "
                "size = verify_polars_thread_pool(); "
                "import polars as pl; "
                "assert os.environ['POLARS_MAX_THREADS'] == '2'; "
                "assert pl.thread_pool_size() == 2; "
                "assert size == 2; "
                "print('VERIFIED_POOL_SIZE', size)"
            ),
        ],
        cwd=str(repo_root),
        env=clean_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "VERIFIED_POOL_SIZE 2" in proc.stdout


def test_v01_res_deprecated_pl_max_threads_rejected() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    bad_env = {**os.environ, "PL_MAX_THREADS": "2"}
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import research.archive.config",
        ],
        cwd=str(repo_root),
        env=bad_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode != 0
    assert "PL_MAX_THREADS" in proc.stderr


def test_v01_res_resource_guards_rss_and_disk(tmp_path: Path) -> None:
    repo_root = tmp_path / "repo"
    (repo_root / "backend").mkdir(parents=True)
    (repo_root / "data").mkdir(parents=True)
    cfg = load_archive_config(
        env={"POLARS_MAX_THREADS": "2"},
        repo_root=repo_root,
        source_data_dir=repo_root / "data",
        warehouse_dir=tmp_path / "warehouse",
        mirror_dir=tmp_path / "mirror",
    )

    ok_snap = check_resource_guards(
        cfg,
        rss_bytes=512 * 1024**2,
        available_ram_bytes=8 * 1024**3,
        free_disk_bytes=50 * 1024**3,
    )
    assert ok_snap.rss_bytes == 512 * 1024**2

    with pytest.raises(ResourceGuardError, match="4 GiB"):
        check_resource_guards(
            cfg,
            rss_bytes=4 * 1024**3,
            available_ram_bytes=8 * 1024**3,
            free_disk_bytes=50 * 1024**3,
        )

    with pytest.raises(ResourceGuardError, match="10 GiB"):
        check_resource_guards(
            cfg,
            rss_bytes=512 * 1024**2,
            available_ram_bytes=8 * 1024**3,
            free_disk_bytes=9 * 1024**3,
        )

    with pytest.raises(ResourceGuardError, match="2 GiB"):
        check_resource_guards(
            cfg,
            rss_bytes=512 * 1024**2,
            available_ram_bytes=1 * 1024**3,
            free_disk_bytes=50 * 1024**3,
        )
