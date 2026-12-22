"""Which lanes a worker serves and what each lane is guaranteed."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Self

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.budget import PERCENT, WorkerBudget
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import ConfigurationError

SHARED_GUARANTEE_PERCENT = 25


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerRole:
    """The lanes one worker serves, each with a guaranteed minimum.

    Running jobs are never interrupted, so a lane's unused minimum stays free instead of being
    lent out. Whatever no lane is guaranteed is shared by all of them.
    """

    name: str
    """Shown by ``fairlane workers``."""
    budget: WorkerBudget
    """What the worker may use."""
    guarantees: Mapping[Lane, Resources]
    """The lanes it serves and what is kept for each."""

    def __post_init__(self) -> None:
        if not self.guarantees:
            raise ConfigurationError(f"Worker role {self.name!r} serves no lane.")
        total = Resources()
        for lane, guarantee in self.guarantees.items():
            if guarantee != Resources() and guarantee.tasks == 0:
                raise ConfigurationError(
                    f"Worker role {self.name!r} guarantees {lane} resources without a task slot "
                    "to use them."
                )
            total += guarantee
        if excess := total.shortage(self.budget.usable):
            raise ConfigurationError(
                f"Worker role {self.name!r} guarantees more {', '.join(excess)} than the worker "
                "has for jobs."
            )

    @classmethod
    def shared(cls, budget: WorkerBudget, *, name: str = "shared") -> Self:
        """Serve every lane, guaranteeing each a quarter of the worker and one task slot.

        Process slots are not divided, because a worker often has only one or two.
        """
        usable = budget.usable
        share = Resources(
            cpu_millicores=usable.cpu_millicores * SHARED_GUARANTEE_PERCENT // PERCENT,
            memory_mib=usable.memory_mib * SHARED_GUARANTEE_PERCENT // PERCENT,
            tasks=max(1, usable.tasks * SHARED_GUARANTEE_PERCENT // PERCENT),
        )
        return cls(name=name, budget=budget, guarantees=dict.fromkeys(Lane, share))

    @classmethod
    def dedicated(cls, lane: Lane, budget: WorkerBudget, *, name: str | None = None) -> Self:
        """Give the whole worker to one lane."""
        return cls(name=name or lane.value, budget=budget, guarantees={lane: Resources()})

    def obtainable(self, lane: Lane) -> Resources:
        """The most one job in ``lane`` could ever hold on this worker."""
        rest = self.budget.usable
        for other, guarantee in self.guarantees.items():
            if other is not lane:
                rest -= guarantee
        return rest

    def can_ever_run(self, lane: Lane, demand: Resources) -> bool:
        """Tell whether a job could start here if the worker had nothing else to do."""
        return lane in self.guarantees and demand.fits(self.obtainable(lane))
