"""The limits that Linux keeps for a group of processes, such as a container.

A group lies inside others, and the smallest limit of them all counts. Linux has two versions of
these files, and a system may use either.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, NamedTuple

SYSTEM: Final = Path("/")

_NO_LIMIT: Final = "max"
_MILLICORES: Final = 1000


class _MemoryFiles(NamedTuple):
    """What the files of one version are called."""

    limit: str
    in_use: str
    freed_when_needed: tuple[str, ...]
    """The lines of ``memory.stat`` with what the system frees by itself, such as file cache."""


_FIRST: Final = _MemoryFiles(
    limit="memory.limit_in_bytes",
    in_use="memory.usage_in_bytes",
    freed_when_needed=("total_inactive_file", "total_active_file"),
)
_SECOND: Final = _MemoryFiles(
    limit="memory.max",
    in_use="memory.current",
    freed_when_needed=("inactive_file", "active_file", "slab_reclaimable"),
)


@dataclass(frozen=True, slots=True)
class LimitedMemory:
    """The memory of the group with the smallest limit."""

    total: int
    """Its limit in bytes. The first version writes a huge number when there is none."""
    folder: Path
    files: _MemoryFiles

    def in_use(self) -> int:
        """Return the bytes in use, without what the system frees by itself."""
        used = int((self.folder / self.files.in_use).read_text())
        lines = (self.folder / "memory.stat").read_text().splitlines()
        amounts = dict(line.split() for line in lines)
        for name in self.files.freed_when_needed:
            if name not in amounts:
                raise ValueError(f"{self.folder / 'memory.stat'} has no line {name}")
            used -= int(amounts[name])
        return max(0, used)


def limited_memory(system: Path = SYSTEM) -> LimitedMemory | None:
    """Return the memory that this process is limited to, or None without a limit."""
    is_first, folders = _groups("memory", system)
    files = _FIRST if is_first else _SECOND
    found = []
    for folder in folders:
        limit = _read(folder / files.limit)
        if limit not in (None, _NO_LIMIT):
            found.append(LimitedMemory(int(limit), folder, files))
    return min(found, key=lambda memory: memory.total, default=None)


def limited_cpu(system: Path = SYSTEM) -> int | None:
    """Return the CPU that this process is limited to in millicores, or None without a limit."""
    is_first, folders = _groups("cpu", system)
    quotas = _first_quotas(folders) if is_first else _second_quotas(folders)
    return min((quota * _MILLICORES // period for quota, period in quotas), default=None)


def _first_quotas(folders: Iterator[Path]) -> Iterator[tuple[int, int]]:
    for folder in folders:
        quota = _read(folder / "cpu.cfs_quota_us")
        if quota is not None and int(quota) > 0:  # It is -1 without a limit.
            yield int(quota), int((folder / "cpu.cfs_period_us").read_text())


def _second_quotas(folders: Iterator[Path]) -> Iterator[tuple[int, int]]:
    for folder in folders:
        text = _read(folder / "cpu.max")
        if text is not None:
            quota, period = text.split()
            if quota != _NO_LIMIT:
                yield int(quota), int(period)


def _read(file: Path) -> str | None:
    """Return what a file says, or None when this group cannot have the limit."""
    try:
        return file.read_text().strip()
    except FileNotFoundError:
        return None


def _groups(controller: str, system: Path) -> tuple[bool, Iterator[Path]]:
    """Return whether the first version is used, and the folders from the own group outwards."""
    first = second = None
    for line in (system / "proc/self/cgroup").read_text().splitlines():
        _, controllers, path = line.split(":", 2)
        if controller in controllers.split(","):
            first = path
        elif not controllers:
            second = path
    if first is not None:
        return True, _outwards(first, "cgroup", controller, system)
    if second is not None:
        return False, _outwards(second, "cgroup2", None, system)
    return False, iter(())  # The system does not limit groups.


def _outwards(path: str, kind: str, controller: str | None, system: Path) -> Iterator[Path]:
    """Return the folder of a group and of each group around it, as far as they can be seen."""
    for line in (system / "proc/self/mountinfo").read_text().splitlines():
        left, _, right = line.partition(" - ")
        mounted_kind, _, options = right.split(" ", 2)
        if mounted_kind != kind or (controller and controller not in options.split(",")):
            continue
        root, mount = left.split()[3:5]
        if not PurePosixPath(path).is_relative_to(root):
            continue
        inside = PurePosixPath(path).relative_to(root)
        top = system / mount.lstrip("/")
        if ".." not in inside.parts and (top / inside).is_dir():
            return iter([top / inside, *(top / parent for parent in inside.parents)])
    raise FileNotFoundError(f"the control group {path} is not among the mounted files")
