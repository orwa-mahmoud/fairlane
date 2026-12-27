"""What each worker reports about itself."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.memory import MemoryInUse
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.tenants import NO_LIMITS, TenantRule


@dataclass(frozen=True, slots=True, kw_only=True)
class ConnectionUse:
    """How busy a worker's database connections are."""

    size: int
    """The most connections it may open."""
    in_use: int
    """How many are borrowed now."""
    waiting: int
    """Callers that wait for a connection now."""
    most_in_use: int
    """The most that were borrowed at once since the worker started."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ComputeUse:
    """What calculation jobs of one kind used in their child processes."""

    attempts: int
    """How many attempts were measured."""
    cpu_seconds: float
    """CPU time of those attempts together."""
    cpu_shortest_seconds: float
    """The least CPU time one attempt used."""
    cpu_peak_seconds: float
    """The most CPU time one attempt used."""
    memory_peak_mib: int
    """The highest memory a child process had needed when an attempt of this kind ended.

    A child is reused for later jobs, so this may include earlier jobs of other kinds.
    """

    @classmethod
    def of_attempt(cls, *, cpu_seconds: float, memory_peak_mib: int) -> "ComputeUse":
        """Return the use of the first measured attempt of a kind."""
        return cls(
            attempts=1,
            cpu_seconds=cpu_seconds,
            cpu_shortest_seconds=cpu_seconds,
            cpu_peak_seconds=cpu_seconds,
            memory_peak_mib=memory_peak_mib,
        )

    def with_attempt(self, *, cpu_seconds: float, memory_peak_mib: int) -> "ComputeUse":
        """Add one measured attempt."""
        return ComputeUse(
            attempts=self.attempts + 1,
            cpu_seconds=self.cpu_seconds + cpu_seconds,
            cpu_shortest_seconds=min(self.cpu_shortest_seconds, cpu_seconds),
            cpu_peak_seconds=max(self.cpu_peak_seconds, cpu_seconds),
            memory_peak_mib=max(self.memory_peak_mib, memory_peak_mib),
        )

    def joined(self, other: "ComputeUse") -> "ComputeUse":
        """Join the use of the same kind from another worker."""
        return ComputeUse(
            attempts=self.attempts + other.attempts,
            cpu_seconds=self.cpu_seconds + other.cpu_seconds,
            cpu_shortest_seconds=min(self.cpu_shortest_seconds, other.cpu_shortest_seconds),
            cpu_peak_seconds=max(self.cpu_peak_seconds, other.cpu_peak_seconds),
            memory_peak_mib=max(self.memory_peak_mib, other.memory_peak_mib),
        )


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
    connections: ConnectionUse | None = None
    """The worker's database connections. None in a report of an older worker."""
    process_cpu_seconds: float | None = None
    """CPU time of the worker process. None in a report of an older worker."""
    process_memory_mib: int | None = None
    """Peak memory of the worker process. None in a report of an older worker."""
    peak_used: Resources | None = None
    """The most its jobs held at once since it started. None in a report of an older worker."""
    compute: Mapping[str, ComputeUse] = field(default_factory=dict)
    """CPU time and memory peak of calculation jobs, by kind. Empty when none were measured."""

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
