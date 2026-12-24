"""Checks a set of workers before they are started."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.errors import ConfigurationError


@dataclass(frozen=True, slots=True, kw_only=True)
class Deployment:
    """The workers that share one host, and how many run with each capacity.

    Creating it fails when their CPU or memory adds up to more than the host has. Workers that
    count jobs do not look at either, so they add nothing.
    """

    host: Resources
    """What the host has."""
    workers: Sequence[tuple[Capacity, int]]
    """The ``capacity`` of each worker's ``Settings``, with the number of workers that use it."""

    def __post_init__(self) -> None:
        total = Resources()
        for capacity, count in self.workers:
            if count < 1:
                raise ConfigurationError("Each capacity needs at least one worker.")
            for _ in range(count):
                total += capacity.total
        for dimension in (Dimension.CPU, Dimension.MEMORY):
            if total.amount(dimension) > self.host.amount(dimension):
                raise ConfigurationError(
                    f"The workers are allowed {total.amount(dimension)} {dimension} together "
                    f"and the host has {self.host.amount(dimension)}."
                )

    def require_room_for(self, jobs: Iterable[tuple[str, str, Resources]]) -> None:
        """Fail when no worker could ever run one of the jobs, given by kind, lane and demand."""
        stranded = [
            f"{kind} ({lane})"
            for kind, lane, demand in jobs
            if all(
                lane not in capacity.served or capacity.never(lane, demand)
                for capacity, _ in self.workers
            )
        ]
        if stranded:
            raise ConfigurationError(f"No worker could ever run: {', '.join(stranded)}.")
