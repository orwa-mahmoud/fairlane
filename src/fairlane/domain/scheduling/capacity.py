"""What a worker may run at once, in jobs or in CPU and memory, and what each lane gets of it."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum

from fairlane.domain.scheduling.resources import Resources


class Mode(StrEnum):
    """How a worker decides whether one more job fits, and in which order jobs start."""

    FIFO = "fifo"
    """By number: so many jobs at once, first in, first out. CPU and memory are not looked at."""
    WEIGHTED = "weighted"
    """By resources: as many jobs as fit the CPU and memory. Lanes have an order and tenants take
    turns."""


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
    total: Resources
    """What all running jobs may hold together."""
    lanes: Mapping[str, LaneRoom]
    """Every lane the worker knows. In weighted mode the first one goes first."""
    compute_most: Resources | None = None
    """What calculation jobs may hold of the total. None sets no limit of their own."""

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

    @property
    def served(self) -> tuple[str, ...]:
        """The lanes that can get room, in their order."""
        return tuple(lane for lane in self.lanes if self._has_room(self.obtainable(lane)))

    def _has_room(self, amount: Resources) -> bool:
        if self.mode is Mode.FIFO:
            return amount.tasks > 0
        return amount.cpu_millicores > 0 and amount.memory_mib > 0
