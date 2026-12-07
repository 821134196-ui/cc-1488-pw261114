"""Space accounting, restart-reserve decisions and fault injection.

The catalog never assumes the virtual disk is unlimited:

* :class:`SpaceBudget` models a possibly small capacity for reproducible
  space-shortage scenarios (and still consults the real filesystem).
* The reserve is the bytes that must remain free so the catalog can always
  be opened and its manifest/ledger updated -- compaction outputs are only
  approved when they fit *above* that reserve.
* :class:`FaultInjector` reproduces an ENOSPC failure mid-write and process
  kills at compaction checkpoints, making interruption scenarios rerunnable.
"""
from __future__ import annotations

import os
import shutil
from dataclasses import dataclass, field
from typing import Callable, Optional

from .model import (
    DEFAULT_RESERVE_BYTES,
    DiskSpaceError,
    InjectedCrash,
    MIN_RESTART_RESERVE,
)


def dir_size_bytes(path: str) -> int:
    """Exact apparent-size sum of every file under ``path`` (dirs may not exist)."""
    total = 0
    if not os.path.isdir(path):
        return 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def data_dir_size(root: str) -> int:
    """Bytes held by hot logs + cold files (the reclaimable data plane)."""
    return dir_size_bytes(os.path.join(root, "hot")) + \
        dir_size_bytes(os.path.join(root, "cold"))


def fsync_dir(path: str) -> None:
    """fsync a directory so rename/create metadata is durable."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # Some filesystems (and sandboxes) do not support directory fsync.
        pass
    finally:
        os.close(fd)


def atomic_write_bytes(path: str, data: bytes, *, tmp_suffix: str = ".tmp") -> None:
    """Write ``path`` via a temp file + atomic replace and fsync the directory."""
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    tmp = path + tmp_suffix
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_dir(directory)


@dataclass
class SpaceBudget:
    """Capacity decision for a catalog root.

    ``capacity_bytes=None`` means use the real filesystem free space.
    ``reserve_bytes`` is the protected restart/working headroom.
    """

    root: str
    capacity_bytes: Optional[int] = None
    reserve_bytes: int = DEFAULT_RESERVE_BYTES
    real_reserve_bytes: int = MIN_RESTART_RESERVE

    def used_bytes(self) -> int:
        return dir_size_bytes(self.root)

    def real_free_bytes(self) -> int:
        try:
            return shutil.disk_usage(self.root).free
        except OSError:
            return 10 ** 18

    def effective_free(self) -> int:
        """Bytes currently available for a new compaction output."""
        if self.capacity_bytes is not None:
            return max(0, self.capacity_bytes - self.used_bytes() - self.reserve_bytes)
        return max(0, self.real_free_bytes() - self.real_reserve_bytes)

    def can_fit(self, needed_bytes: int) -> tuple[bool, int, str]:
        free = self.effective_free()
        if needed_bytes <= free:
            return True, free, "ok"
        if self.capacity_bytes is not None:
            reason = (
                f"virtual capacity {self.capacity_bytes}B - used {self.used_bytes()}B "
                f"- reserve {self.reserve_bytes}B leaves {free}B < need {needed_bytes}B"
            )
        else:
            reason = (
                f"real free {self.real_free_bytes()}B - reserve "
                f"{self.real_reserve_bytes}B leaves {free}B < need {needed_bytes}B"
            )
        return False, free, reason

    def restart_reserve(self, manifest_bytes: int = 0, ledger_bytes: int = 0) -> int:
        """Concrete reserve needed to keep restart + bookkeeping possible."""
        return max(
            self.reserve_bytes,
            MIN_RESTART_RESERVE,
            manifest_bytes + 64 * 1024,
            ledger_bytes + 16 * 1024,
        )


@dataclass
class FaultInjector:
    """Deterministic fault points used by the interruption/space scenarios.

    crash_at: checkpoint name; ``checkpoint(name)`` raises InjectedCrash (or the
    CLI turns it into os._exit) when the name matches.
    enospc_after_bytes: cumulative bytes written through ``charge`` before an
    ENOSPC-style DiskSpaceError is raised.
    """

    crash_at: Optional[str] = None
    enospc_after_bytes: Optional[int] = None
    _written: int = field(default=0, init=False)
    crashes: list[str] = field(default_factory=list, init=False)
    charges: int = field(default=0, init=False)

    def checkpoint(self, name: str) -> None:
        if self.crash_at is not None and name == self.crash_at:
            self.crashes.append(name)
            raise InjectedCrash(name)

    def charge(self, n_bytes: int) -> None:
        self.charges += 1
        self._written += n_bytes
        if (
            self.enospc_after_bytes is not None
            and self._written > self.enospc_after_bytes
        ):
            raise DiskSpaceError(
                f"injected ENOSPC after {self._written} bytes written "
                f"(threshold {self.enospc_after_bytes})"
            )

    def writer_callback(self) -> Callable[[int], None]:
        return self.charge


def noop_faults() -> FaultInjector:
    return FaultInjector()
