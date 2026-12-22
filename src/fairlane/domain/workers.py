"""What each worker reports about itself."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.resources import Resources


class WorkerHealth(StrEnum):
    """Whether a worker can be expected to take work."""

    RUNNING = "running"
    """It reports on time and takes jobs."""
    STOPPING = "stopping"
    """It finishes its jobs and takes no new ones."""
    LOST = "lost"
    """It missed its reports. Its jobs are taken over when their leases expire."""


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerReport:
    """A worker's state, as it describes it at regular intervals."""

    name: str
    """The worker's name."""
    role: str
    """The name of its role."""
    running: int
    """How many jobs it runs."""
    stopping: bool
    """Whether it takes no new jobs."""
    usable: Resources
    """What its jobs may use together."""
    guarantees: Mapping[Lane, Resources]
    """The lanes it serves and what each is guaranteed."""
    used: Mapping[Lane, Resources]
    """What its jobs hold in each lane."""
    tenant_limits: Mapping[Lane, int]
    """The running jobs one tenant may have in each lane."""
    kinds: Sequence[tuple[str, int]]
    """The job kinds and payload versions it has handlers for."""

    @property
    def total_used(self) -> Resources:
        """What its jobs hold together."""
        total = Resources()
        for amount in self.used.values():
            total += amount
        return total


@dataclass(frozen=True, slots=True, kw_only=True)
class StoredWorker:
    """The latest report of a worker and when it came."""

    report: WorkerReport
    """What the worker said about itself."""
    health: WorkerHealth
    """Whether it can be expected to take work."""
    started_at: datetime
    """When it first reported."""
    seen_at: datetime
    """When it last reported."""


class WorkerStore(Protocol):
    """Keeps one row per worker."""

    async def report_worker(self, report: WorkerReport, *, next_in_seconds: float) -> None:
        """Store a report and say how soon the next one can be expected."""
        ...

    async def remove_worker(self, name: str) -> None:
        """Forget a worker that stopped in an orderly way."""
        ...

    async def workers(self) -> Sequence[StoredWorker]: ...
