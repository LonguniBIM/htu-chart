"""OS-enforced single-writer lock for the local research warehouse (F03, R1)."""

from __future__ import annotations

import json
import os
import socket
import time
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class WarehouseLockBusyError(RuntimeError):
    """Raised when another writer holds the OS-enforced warehouse lock."""


class WarehouseWriterLock:
    """Cross-process exclusive OS lock on ``locks/warehouse.lock``.

    PID metadata is written to a companion ``warehouse.lock.meta.json`` file for
    diagnostics only; locks are never broken based on elapsed timers or stale PID checks.
    """

    def __init__(
        self,
        lock_path: Path,
        *,
        timeout_sec: float = 5.0,
        poll_interval_sec: float = 0.05,
    ) -> None:
        if timeout_sec < 0:
            raise ValueError("timeout_sec must be >= 0")
        if poll_interval_sec <= 0:
            raise ValueError("poll_interval_sec must be > 0")
        self._lock_path = Path(lock_path)
        self._meta_path = self._lock_path.with_name(f"{self._lock_path.name}.meta.json")
        self._timeout_sec = float(timeout_sec)
        self._poll_interval_sec = float(poll_interval_sec)
        self._fd: int | None = None

    @property
    def lock_path(self) -> Path:
        return self._lock_path

    @property
    def meta_path(self) -> Path:
        return self._meta_path

    def _try_lock_fd(self, fd: int) -> bool:
        os.lseek(fd, 0, os.SEEK_SET)
        if os.name == "nt":
            try:
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                return True
            except OSError:
                return False
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False

    def _unlock_fd(self, fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        if os.name == "nt":
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)

    def _read_holder_info(self) -> dict[str, Any] | None:
        try:
            if self._meta_path.is_file():
                data = json.loads(self._meta_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return None

    def _write_holder_info(self) -> None:
        payload = {
            "pid": os.getpid(),
            "hostname": socket.gethostname(),
            "acquired_at_utc": datetime.now(UTC).isoformat(),
            "lock_path": str(self._lock_path),
        }
        tmp_path = self._meta_path.with_name(f".{self._meta_path.name}.{os.getpid()}.tmp")
        try:
            tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            os.replace(tmp_path, self._meta_path)
        except OSError:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)

    def acquire(self) -> None:
        """Acquire the exclusive OS writer lock or raise ``WarehouseLockBusyError``."""
        if self._fd is not None:
            raise RuntimeError("WarehouseWriterLock is already acquired by this instance")

        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT
        fd = os.open(self._lock_path, flags, 0o600)
        try:
            file_size = os.fstat(fd).st_size
            if file_size == 0:
                os.write(fd, b"\n")
                os.fsync(fd)

            deadline = time.monotonic() + self._timeout_sec
            while True:
                if self._try_lock_fd(fd):
                    self._fd = fd
                    self._write_holder_info()
                    return
                if time.monotonic() >= deadline:
                    holder = self._read_holder_info()
                    holder_msg = f" (holder={holder})" if holder else ""
                    raise WarehouseLockBusyError(
                        f"BUSY: warehouse lock {self._lock_path} is held by another writer"
                        f"{holder_msg}"
                    )
                time.sleep(self._poll_interval_sec)
        except BaseException:
            if self._fd is None:
                os.close(fd)
            raise

    def release(self) -> None:
        """Release the OS writer lock if held."""
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            if self._meta_path.exists():
                try:
                    self._meta_path.unlink(missing_ok=True)
                except OSError:
                    pass
            self._unlock_fd(fd)
        finally:
            os.close(fd)

    def __enter__(self) -> WarehouseWriterLock:
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.release()
