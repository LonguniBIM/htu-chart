"""Tests for schema_utils.py symlink/junction-safe tree cleanup."""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

import pytest

from harness.scripts import schema_utils
from harness.scripts.schema_utils import (
    cleanup_readonly_tree,
    detach_reparse_or_symlink,
    is_reparse_or_symlink,
)


def _create_dir_link(link_path: Path, target_path: Path) -> None:
    """Create a real Windows directory junction or POSIX directory symlink."""
    link_path.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        proc = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link_path), str(target_path.resolve())],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"mklink /J failed: {proc.stderr or proc.stdout}"
    else:
        os.symlink(str(target_path.resolve()), str(link_path), target_is_directory=True)


def test_cleanup_readonly_tree_detaches_nested_link_and_preserves_external_target(
    tmp_path: Path,
) -> None:
    """Nested junction/symlink inside a readonly tree must be detached without touching external target."""
    external_dir = tmp_path / "external_target"
    external_dir.mkdir()
    sentinel = external_dir / "sentinel.txt"
    sentinel.write_text("KEEP_ME_SAFE\n", encoding="utf-8")

    tree = tmp_path / "frozen_tree"
    nested = tree / "frontend"
    nested.mkdir(parents=True)
    ro_file = tree / "readonly.txt"
    ro_file.write_text("frozen\n", encoding="utf-8")
    os.chmod(ro_file, stat.S_IREAD)

    link_path = nested / "node_modules"
    _create_dir_link(link_path, external_dir)
    assert is_reparse_or_symlink(link_path) is True

    cleanup_readonly_tree(tree)

    assert not tree.exists()
    assert not link_path.exists()
    assert not is_reparse_or_symlink(link_path)
    assert external_dir.is_dir()
    assert sentinel.is_file()
    assert sentinel.read_text(encoding="utf-8") == "KEEP_ME_SAFE\n"


def test_cleanup_readonly_tree_when_root_is_link_detaches_only_link(
    tmp_path: Path,
) -> None:
    """When root path itself is a symlink/junction, only the link is detached; target stays intact."""
    external_dir = tmp_path / "external_root_target"
    external_dir.mkdir()
    sentinel = external_dir / "data.txt"
    sentinel.write_text("INTACT\n", encoding="utf-8")

    root_link = tmp_path / "root_link"
    _create_dir_link(root_link, external_dir)
    assert is_reparse_or_symlink(root_link) is True

    cleanup_readonly_tree(root_link)

    assert not root_link.exists()
    assert not is_reparse_or_symlink(root_link)
    assert external_dir.is_dir()
    assert sentinel.read_text(encoding="utf-8") == "INTACT\n"


def test_is_reparse_or_symlink_and_detach_handle_regular_and_missing_paths(
    tmp_path: Path,
) -> None:
    """Regular files/dirs return False and are untouched by detach; missing paths return cleanly."""
    reg_dir = tmp_path / "normal_dir"
    reg_dir.mkdir()
    reg_file = reg_dir / "file.txt"
    reg_file.write_text("ok", encoding="utf-8")
    missing = tmp_path / "does_not_exist"

    assert is_reparse_or_symlink(reg_dir) is False
    assert is_reparse_or_symlink(reg_file) is False
    assert is_reparse_or_symlink(missing) is False

    detach_reparse_or_symlink(reg_dir)
    detach_reparse_or_symlink(reg_file)
    detach_reparse_or_symlink(missing)
    assert reg_dir.is_dir()
    assert reg_file.is_file()


def test_detach_reparse_or_symlink_unlinks_symlink_branch_and_propagates_oserror(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Symlink branch unlinks without rmdir and surfaces non-missing OSError on failure."""
    fake_link = tmp_path / "sym_link"
    events: list[str] = []

    monkeypatch.setattr(schema_utils, "is_reparse_or_symlink", lambda p: p == fake_link)
    monkeypatch.setattr(Path, "is_symlink", lambda self: self == fake_link)
    monkeypatch.setattr(
        Path,
        "unlink",
        lambda self, missing_ok=False: events.append(f"unlink:{self.name}:{missing_ok}"),
    )

    detach_reparse_or_symlink(fake_link)
    assert events == ["unlink:sym_link:True"]

    def _fail_unlink(self: Path, missing_ok: bool = False) -> None:
        raise OSError("simulated unlink failure")

    monkeypatch.setattr(Path, "unlink", _fail_unlink)
    with pytest.raises(OSError, match="simulated unlink failure"):
        detach_reparse_or_symlink(fake_link)
