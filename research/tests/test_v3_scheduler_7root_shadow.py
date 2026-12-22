"""Gate 3 tests: dynamic 7-root discovery and opt-in shadow-capture scheduler/launcher flags."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from research.archive.cli import DEFAULT_CONTRACTS
from research.ops import daily_sync as ds_mod


class _StubReceipt:
    """Minimal receipt stub exposing only fields inspected by daily_sync.main()."""

    def __init__(self, status: str = "COMPLETED") -> None:
        self.status = status

    def to_payload(self) -> dict[str, Any]:
        return {"status": self.status}


def _touch_parquet(source_data_dir: Path, contract_id: str) -> None:
    contract_dir = source_data_dir / "parquet" / "topstepx" / "sim" / contract_id
    contract_dir.mkdir(parents=True, exist_ok=True)
    (contract_dir / "1m.parquet").write_bytes(b"stub")


def test_daily_sync_cli_defaults_to_7root_discovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Contract: daily_sync.main() without --contracts discovers all 7-root contracts (incl. FX)
    and falls back to DEFAULT_CONTRACTS only when discovery returns empty; shadow capture is off.
    Defect caught: Hardcoding 4-contract DEFAULT_CONTRACTS in CLI parser or dropping FX roots.
    """
    source_data_dir = tmp_path / "data"
    expected_7 = (
        "CON.F.US.MES.Z26",
        "CON.F.US.MNQ.Z26",
        "CON.F.US.MYM.Z26",
        "CON.F.US.MGC.G27",
        "CON.F.US.6E.H27",
        "CON.F.US.6B.H27",
        "CON.F.US.6A.H27",
    )
    for cid in expected_7:
        _touch_parquet(source_data_dir, cid)
    # Unsupported root and parquet-less directory must be ignored by discovery
    _touch_parquet(source_data_dir, "CON.F.US.CL.Z26")
    (source_data_dir / "parquet" / "topstepx" / "sim" / "CON.F.US.6E.M27").mkdir(parents=True)

    calls: list[dict[str, Any]] = []

    def _fake_run_daily_sync(config: Any, **kwargs: Any) -> _StubReceipt:
        calls.append({"config": config, **kwargs})
        return _StubReceipt("COMPLETED")

    monkeypatch.setattr(ds_mod, "run_daily_sync", _fake_run_daily_sync)

    rc = ds_mod.main(
        [
            "--warehouse-dir",
            str(tmp_path / "warehouse"),
            "--mirror-dir",
            str(tmp_path / "mirror"),
            "--source-data-dir",
            str(source_data_dir),
        ]
    )
    assert rc == ds_mod.EXIT_OK
    capsys.readouterr()
    assert len(calls) == 1
    assert calls[0]["contracts"] == sorted(expected_7)
    assert calls[0]["enable_shadow_capture"] is False

    # Whitespace-only --contracts also triggers discovery rather than passing []
    rc_blank = ds_mod.main(
        [
            "--warehouse-dir",
            str(tmp_path / "warehouse"),
            "--mirror-dir",
            str(tmp_path / "mirror"),
            "--source-data-dir",
            str(source_data_dir),
            "--contracts",
            " , ",
        ]
    )
    assert rc_blank == ds_mod.EXIT_OK
    capsys.readouterr()
    assert calls[1]["contracts"] == sorted(expected_7)

    # Empty source directory falls back to DEFAULT_CONTRACTS
    empty_source_dir = tmp_path / "empty_data"
    empty_source_dir.mkdir(parents=True)
    rc_empty = ds_mod.main(
        [
            "--warehouse-dir",
            str(tmp_path / "warehouse"),
            "--mirror-dir",
            str(tmp_path / "mirror"),
            "--source-data-dir",
            str(empty_source_dir),
        ]
    )
    assert rc_empty == ds_mod.EXIT_OK
    capsys.readouterr()
    assert calls[2]["contracts"] == list(DEFAULT_CONTRACTS)


def test_daily_sync_cli_explicit_contracts_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Contract: Explicit --contracts CLI argument takes precedence over dynamic 7-root discovery.
    Defect caught: Unconditionally running discovery and overriding operator-specified contracts.
    """
    source_data_dir = tmp_path / "data"
    for cid in ("CON.F.US.MES.Z26", "CON.F.US.6E.H27", "CON.F.US.6B.H27", "CON.F.US.6A.H27"):
        _touch_parquet(source_data_dir, cid)

    calls: list[dict[str, Any]] = []

    def _fake_run_daily_sync(config: Any, **kwargs: Any) -> _StubReceipt:
        calls.append({"config": config, **kwargs})
        return _StubReceipt("COMPLETED")

    monkeypatch.setattr(ds_mod, "run_daily_sync", _fake_run_daily_sync)

    rc = ds_mod.main(
        [
            "--warehouse-dir",
            str(tmp_path / "warehouse"),
            "--mirror-dir",
            str(tmp_path / "mirror"),
            "--source-data-dir",
            str(source_data_dir),
            "--contracts",
            "CON.F.US.MES.Z26",
        ]
    )
    assert rc == ds_mod.EXIT_OK
    capsys.readouterr()
    assert len(calls) == 1
    assert calls[0]["contracts"] == ["CON.F.US.MES.Z26"]
    assert calls[0]["enable_shadow_capture"] is False


def test_install_scheduler_dryrun_default_and_enabled() -> None:
    """Contract: install_scheduler.ps1 -Mode DryRun defaults enable_shadow_capture to false and
    omits -EnableShadowCapture from action_arguments; passing the switch flips both on.
    Defect caught: Enabling shadow capture by default or dropping the switch from action_arguments.
    """
    repo_root = Path(__file__).resolve().parents[2]
    script = repo_root / "research" / "ops" / "install_scheduler.ps1"
    assert script.is_file()

    default_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(script),
            "-Mode",
            "DryRun",
        ],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert default_proc.returncode == 0, default_proc.stderr
    default_spec = json.loads(default_proc.stdout)
    assert default_spec["enable_shadow_capture"] is False
    assert "-EnableShadowCapture" not in default_spec["action_arguments"]

    enabled_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(script),
            "-Mode",
            "DryRun",
            "-EnableShadowCapture",
        ],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    assert enabled_proc.returncode == 0, enabled_proc.stderr
    enabled_spec = json.loads(enabled_proc.stdout)
    assert enabled_spec["enable_shadow_capture"] is True
    assert "-EnableShadowCapture" in enabled_spec["action_arguments"]
    assert enabled_spec["action_arguments"] == (
        f"{default_spec['action_arguments']} -EnableShadowCapture"
    )


def test_run_daily_2100vn_forwards_enable_shadow_capture_flag(tmp_path: Path) -> None:
    """Contract: run_daily_2100vn.ps1 forwards --enable-shadow-capture to Python only when
    -EnableShadowCapture is passed, preserving POLARS_MAX_THREADS=2 and clearing PL_MAX_THREADS.
    Defect caught: Leaking --enable-shadow-capture when omitted or failing to forward it when set.
    """
    repo_root = Path(__file__).resolve().parents[2]
    script = repo_root / "research" / "ops" / "run_daily_2100vn.ps1"
    assert script.is_file()

    stub_python = tmp_path / "stub_python.cmd"
    stub_python.write_text(
        "@echo off\r\n"
        f'"{sys.executable}" -c '
        '"import json, os, sys; '
        "print(json.dumps({'argv': sys.argv[1:], "
        "'polars_max_threads': os.environ.get('POLARS_MAX_THREADS'), "
        "'pl_max_threads': os.environ.get('PL_MAX_THREADS')}))\" %*\r\n",
        encoding="utf-8",
    )

    env = dict(os.environ)
    env["PL_MAX_THREADS"] = "99"

    default_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(script),
            "-RepoRoot",
            str(tmp_path),
            "-PythonExe",
            str(stub_python),
        ],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert default_proc.returncode == 0, default_proc.stderr
    default_payload = json.loads(default_proc.stdout)
    assert default_payload["argv"] == ["-m", "research.ops.daily_sync"]
    assert default_payload["polars_max_threads"] == "2"
    assert default_payload["pl_max_threads"] is None

    enabled_proc = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(script),
            "-RepoRoot",
            str(tmp_path),
            "-PythonExe",
            str(stub_python),
            "-EnableShadowCapture",
        ],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert enabled_proc.returncode == 0, enabled_proc.stderr
    enabled_payload = json.loads(enabled_proc.stdout)
    assert enabled_payload["argv"] == [
        "-m",
        "research.ops.daily_sync",
        "--enable-shadow-capture",
    ]
    assert enabled_payload["polars_max_threads"] == "2"
    assert enabled_payload["pl_max_threads"] is None
