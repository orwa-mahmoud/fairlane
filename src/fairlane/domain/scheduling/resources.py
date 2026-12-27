"""Amounts of CPU, memory and concurrency."""

from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from functools import reduce
from typing import Final

from fairlane.errors import InvalidResourcesError


class Dimension(StrEnum):
    """One limited resource. Values match the field names of ``Resources``."""

    CPU = "cpu_millicores"
    MEMORY = "memory_mib"
    TASKS = "tasks"
    PROCESSES = "processes"


_DIMENSIONS: Final = tuple(dimension.value for dimension in Dimension)


@dataclass(frozen=True, slots=True, kw_only=True)
class Resources:
    """What a job needs or a worker offers.

    CPU is in thousandths of a core, memory in MiB, and the rest are counts. A job always takes
    one task slot, and a job that runs in a child process also takes one process slot.
    """

    cpu_millicores: int = 0
    """Thousandths of a CPU core. 1000 is one core."""
    memory_mib: int = 0
    """Memory in MiB."""
    tasks: int = 0
    """Task slots. Every job takes one."""
    processes: int = 0
    """Process slots. A compute job takes one."""

    def __post_init__(self) -> None:
        for dimension in _DIMENSIONS:
            value = getattr(self, dimension)
            if type(value) is not int or value < 0:
                raise InvalidResourcesError(
                    f"{dimension} must be a whole number of zero or more, got {value!r}."
                )

    def amount(self, dimension: Dimension) -> int:
        """Return the amount of one resource."""
        value: int = getattr(self, dimension.value)
        return value

    def __add__(self, other: "Resources") -> "Resources":
        return Resources(
            cpu_millicores=self.cpu_millicores + other.cpu_millicores,
            memory_mib=self.memory_mib + other.memory_mib,
            tasks=self.tasks + other.tasks,
            processes=self.processes + other.processes,
        )

    def __sub__(self, other: "Resources") -> "Resources":
        """Subtract, stopping at zero in each dimension."""
        return Resources(
            cpu_millicores=max(0, self.cpu_millicores - other.cpu_millicores),
            memory_mib=max(0, self.memory_mib - other.memory_mib),
            tasks=max(0, self.tasks - other.tasks),
            processes=max(0, self.processes - other.processes),
        )

    def least(self, other: "Resources") -> "Resources":
        """Return the smaller amount in each dimension."""
        return Resources(
            cpu_millicores=min(self.cpu_millicores, other.cpu_millicores),
            memory_mib=min(self.memory_mib, other.memory_mib),
            tasks=min(self.tasks, other.tasks),
            processes=min(self.processes, other.processes),
        )

    def most(self, other: "Resources") -> "Resources":
        """Return the larger amount in each dimension."""
        return Resources(
            cpu_millicores=max(self.cpu_millicores, other.cpu_millicores),
            memory_mib=max(self.memory_mib, other.memory_mib),
            tasks=max(self.tasks, other.tasks),
            processes=max(self.processes, other.processes),
        )

    def shortage(self, available: "Resources") -> tuple[Dimension, ...]:
        """Name every dimension in which ``available`` cannot cover this amount."""
        if (
            self.cpu_millicores <= available.cpu_millicores
            and self.memory_mib <= available.memory_mib
            and self.tasks <= available.tasks
            and self.processes <= available.processes
        ):
            return ()  # Nearly every time, so it is worth being quick.
        return tuple(d for d in Dimension if self.amount(d) > available.amount(d))

    def fits(self, available: "Resources") -> bool:
        """Tell whether ``available`` covers this amount."""
        return not self.shortage(available)


def least(amounts: Iterable[Resources]) -> Resources:
    """Return the smallest amount of each dimension, or nothing when there are no amounts."""
    found = list(amounts)
    return reduce(Resources.least, found) if found else Resources()


def most(amounts: Iterable[Resources]) -> Resources:
    """Return the largest amount of each dimension, or nothing when there are no amounts."""
    found = list(amounts)
    return reduce(Resources.most, found) if found else Resources()
