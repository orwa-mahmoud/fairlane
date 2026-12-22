"""Checks a set of workers before they are started."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.scheduling.roles import WorkerRole
from fairlane.errors import ConfigurationError


@dataclass(frozen=True, slots=True, kw_only=True)
class Deployment:
    """The workers that share one host, and how many run in each role.

    Creating it fails when their limits add up to more CPU or memory than the host has. Limits
    are what Fairlane plans with. The operating system or container must enforce them.
    """

    host: Resources
    """What the host has."""
    workers: Sequence[tuple[WorkerRole, int]]
    """Each role with the number of workers that run in it."""

    def __post_init__(self) -> None:
        total = Resources()
        for role, count in self.workers:
            if count < 1:
                raise ConfigurationError(f"Role {role.name!r} needs at least one worker.")
            for _ in range(count):
                total += role.budget.limit
        for dimension in (Dimension.CPU, Dimension.MEMORY):
            if total.amount(dimension) > self.host.amount(dimension):
                raise ConfigurationError(
                    f"The workers are allowed {total.amount(dimension)} {dimension} together "
                    f"and the host has {self.host.amount(dimension)}."
                )

    def require_room_for(self, jobs: Iterable[tuple[str, Lane, Resources]]) -> None:
        """Fail when no role could ever run one of the jobs, given by kind, lane and demand."""
        stranded = [
            f"{kind} ({lane})"
            for kind, lane, demand in jobs
            if not any(role.can_ever_run(lane, demand) for role, _ in self.workers)
        ]
        if stranded:
            raise ConfigurationError(f"No worker role could ever run: {', '.join(stranded)}.")
