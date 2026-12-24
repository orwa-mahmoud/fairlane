"""What a worker may run at once, in jobs or in CPU and memory, and what each lane gets of it."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final

from fairlane.domain.scheduling.resources import Dimension, Resources


class Mode(StrEnum):
    """How a worker decides whether one more job fits, and in which order jobs start."""

    FIFO = "fifo"
    """By number: so many jobs at once, first in, first out. CPU and memory are not looked at."""
    WEIGHTED = "weighted"
    """By resources: as many jobs as fit the CPU and memory. Lanes have an order and tenants take
    turns."""


_COUNTED: Final[Mapping[Mode, tuple[Dimension, ...]]] = {
    Mode.FIFO: (Dimension.TASKS,),
    Mode.WEIGHTED: (Dimension.CPU, Dimension.MEMORY),
}


@dataclass(frozen=True, slots=True, kw_only=True)
class LaneRoom:
    """What one lane gets of a worker."""

    kept: Resources = field(default_factory=Resources)
    """Always free for this lane. It is never lent, because a running job is never stopped."""
    most: Resources | None = None
    """The lane never holds more than this. None sets no limit."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Capacity:
    """What a worker may run at once.

    Amounts hold only what the mode counts: jobs in FIFO, CPU and memory in weighted mode.
    """

    mode: Mode
    """Whether jobs are counted, or their CPU and memory."""
    total: Resources
    """What all running jobs may hold together."""
    lanes: Mapping[str, LaneRoom]
    """Every lane the worker knows. In weighted mode the first one goes first."""
    compute_most: Resources | None = None
    """What calculation jobs may hold of the total. None sets no limit of their own."""

    @property
    def counted(self) -> tuple[Dimension, ...]:
        """What the mode looks at. Amounts of anything else are always zero."""
        return _COUNTED[self.mode]

    def cost(self, demand: Resources) -> Resources:
        """Return what one job takes of the total."""
        if self.mode is Mode.FIFO:
            return Resources(tasks=1)
        return Resources(cpu_millicores=demand.cpu_millicores, memory_mib=demand.memory_mib)

    def obtainable(self, lane: str) -> Resources:
        """Return the most that jobs of ``lane`` could ever hold on this worker."""
        rest = self.total
        for name, room in self.lanes.items():
            if name != lane:
                rest -= room.kept
        most = self.lanes[lane].most
        return rest if most is None else rest.least(most)

    def never(self, lane: str, demand: Resources) -> tuple[Dimension, ...]:
        """Name what a job needs more of than this worker could ever give it."""
        most = self.obtainable(lane)
        if demand.processes and self.compute_most is not None:
            most = most.least(self.compute_most)
        return self.cost(demand).shortage(most)

    def most_jobs(self, smallest: Resources, *, compute: bool = False) -> int:
        """Return how many jobs could run at once if each were as small as ``smallest``."""
        capped = compute and self.compute_most is not None
        most = self.total.least(self.compute_most) if capped and self.compute_most else self.total
        return self.places(most, smallest)

    def places(self, free: Resources, smallest: Resources) -> int:
        """Return how many jobs as small as ``smallest`` fit into ``free``."""
        if self.mode is Mode.FIFO:
            return free.tasks
        return min(
            free.cpu_millicores // max(1, smallest.cpu_millicores),
            free.memory_mib // max(1, smallest.memory_mib),
        )

    @property
    def served(self) -> tuple[str, ...]:
        """The lanes that can get room, in their order."""
        return tuple(lane for lane in self.lanes if self.has_room(self.obtainable(lane)))

    def has_room(self, amount: Resources) -> bool:
        """Tell whether an amount leaves room for a job, however small."""
        if self.mode is Mode.FIFO:
            return amount.tasks > 0
        return amount.cpu_millicores > 0 and amount.memory_mib > 0
