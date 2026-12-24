"""What each worker reports about itself."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.memory import MemoryInUse
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.tenants import NO_LIMITS, TenantRule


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
    running: int
    """How many jobs it runs."""
    stopping: bool
    """Whether it takes no new jobs."""
    capacity: Capacity
    """What it may run at once, and what each lane gets of it."""
    used: Mapping[str, Resources]
    """What its jobs hold in each lane, in what its mode counts."""
    used_by_compute: Resources
    """What its calculation jobs hold."""
    tenant_rule: TenantRule | None
    """What every tenant gets. None when a function of the application decides."""
    tenant_rules: Mapping[str | None, TenantRule | None]
    """With a function: the limits it last gave to tenants with waiting jobs. None is for a tenant
    whose rule could not be read."""
    demands: Mapping[tuple[str, int], Resources]
    """What one job takes, for each kind and payload version it has a handler for."""
    memory: MemoryInUse | None = None
    """The memory really in use. None when ``pause_above_memory`` is not set."""

    def rule_of(self, tenant: str | None) -> TenantRule | None:
        """Return what the worker last gave a tenant, or None when its rule could not be read."""
        return self.tenant_rules.get(tenant, self.tenant_rule or NO_LIMITS)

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
