"""Checks a set of workers before they are started."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from fairlane.domain.scheduling.capacity import Capacity, Mode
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
        """Fail when no worker could ever run one of the jobs, given by kind, lane and demand.

        The error names those jobs with the reason. ``jobs.demands`` of a registry has them all.
        """
        reasons = [
            f"{kind} ({lane}): {reason}"
            for kind, lane, demand in jobs
            if (reason := self._why_never(lane, demand)) is not None
        ]
        if reasons:
            raise ConfigurationError(f"No worker could ever run {'; '.join(reasons)}.")

    def _why_never(self, lane: str, demand: Resources) -> str | None:
        """Return why no worker could run a job, or None when one could."""
        serving = [capacity for capacity, _ in self.workers if lane in capacity.served]
        if not serving:
            return "none serves its lane"
        stated = demand.cpu_millicores > 0 and demand.memory_mib > 0
        able = [capacity for capacity in serving if stated or capacity.mode is Mode.FIFO]
        if not able:
            return "it does not say its cpu_millicores and memory_mib"
        if all(capacity.never(lane, demand) for capacity in able):
            return "it needs more than any of them may give it"
        return None
