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
    STOPPING = "stopping"
    """It finishes its jobs and takes no new ones."""
    LOST = "lost"
    """It missed its reports. Its jobs are taken over when their leases expire."""


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerReport:
    """A worker's state, as it describes it at regular intervals."""

    name: str
    role: str
    running: int
    stopping: bool
    usable: Resources
    guarantees: Mapping[Lane, Resources]
    """The lanes it serves and what each is guaranteed."""
    used: Mapping[Lane, Resources]
    tenant_limits: Mapping[Lane, int]
    kinds: Sequence[tuple[str, int]]
    """The job kinds and payload versions it has handlers for."""

    @property
    def total_used(self) -> Resources:
        total = Resources()
        for amount in self.used.values():
            total += amount
        return total


@dataclass(frozen=True, slots=True, kw_only=True)
class StoredWorker:
    """The latest report of a worker and when it came."""

    report: WorkerReport
    health: WorkerHealth
    started_at: datetime
    seen_at: datetime


class WorkerStore(Protocol):
    """Keeps one row per worker."""

    async def report_worker(self, report: WorkerReport, *, next_in_seconds: float) -> None:
        """Store a report and say how soon the next one can be expected."""
        ...

    async def remove_worker(self, name: str) -> None:
        """Forget a worker that stopped in an orderly way."""
        ...

    async def workers(self) -> Sequence[StoredWorker]: ...
