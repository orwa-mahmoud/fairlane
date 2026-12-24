"""The size of the server as this process may use it: its container, or else the whole computer."""

import sys
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final

from fairlane.infrastructure.server import cgroups, computer

MEBIBYTE: Final = 1024 * 1024
_MILLICORES: Final = 1000


@dataclass(frozen=True, slots=True)
class ServerMemory:
    """The memory of the container when it has a limit, or else of the computer."""

    total_mib: int
    _bytes_in_use: Callable[[], int]

    def in_use_mib(self) -> int:
        """Read how much is in use now, without what the system frees by itself."""
        return self._bytes_in_use() // MEBIBYTE


def server_memory() -> ServerMemory:
    """Read the size of the memory. Raises OSError or ValueError when the system does not say."""
    total = computer.memory_total()
    limited = cgroups.limited_memory() if sys.platform == "linux" else None
    if limited is not None and limited.total < total:
        return ServerMemory(limited.total // MEBIBYTE, limited.in_use)
    return ServerMemory(total // MEBIBYTE, computer.memory_in_use)


def server_cpu_millicores() -> int:
    """Read the size of the CPU. Raises OSError or ValueError when the system does not say."""
    total = computer.cpus() * _MILLICORES
    limited = cgroups.limited_cpu() if sys.platform == "linux" else None
    return total if limited is None else min(total, limited)
