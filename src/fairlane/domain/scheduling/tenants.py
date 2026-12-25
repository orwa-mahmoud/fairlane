"""What one tenant gets: its share when tenants compete, and the most it may run at once."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from fairlane.domain.jobs.entities import validate_lane
from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.errors import ConfigurationError

type Scope = tuple[str | None, str]
"""A tenant and a lane."""


@dataclass(frozen=True, slots=True, kw_only=True)
class TenantRule:
    """What one tenant gets. A limit that is not set does not apply.

    Limits count the tenant's running jobs on all workers.
    """

    weight: int = 1
    """The tenant's share when tenants compete, with CPU and memory only. Twice the weight runs
    twice the jobs."""
    jobs: int | None = None
    """The most jobs it may run at once, over all lanes together."""
    lanes: Mapping[str, int] = field(default_factory=dict)
    """The most jobs it may run at once in single lanes, for example ``{"reports": 1}``."""
    cpu_millicores: int | None = None
    """The most CPU its running jobs may state together, with CPU and memory only."""
    memory_mib: int | None = None
    """The most memory its running jobs may state together, with CPU and memory only."""

    def __post_init__(self) -> None:
        stated = {
            "weight": self.weight,
            "jobs": self.jobs,
            "cpu_millicores": self.cpu_millicores,
            "memory_mib": self.memory_mib,
        } | {f"lanes[{validate_lane(lane)!r}]": most for lane, most in self.lanes.items()}
        for name, value in stated.items():
            if (value is None and name in _OPTIONAL) or (type(value) is int and value >= 1):
                continue
            raise ConfigurationError(
                f"{name} of a TenantRule must be a whole number of at least 1, got {value!r}."
            )
        # A copy, because a worker's report is written from it and takes no other kind of mapping.
        object.__setattr__(self, "lanes", dict(self.lanes))

    @property
    def has_limits(self) -> bool:
        """Whether it sets any limit."""
        return bool(self.lanes) or any(getattr(self, name) is not None for name in _OPTIONAL)

    def require(self, mode: Mode) -> None:
        """Refuse limits that a worker with this mode does not count."""
        if mode is Mode.FIFO and (self.cpu_millicores, self.memory_mib) != (None, None):
            raise ConfigurationError(
                "A TenantRule limits CPU or memory, and this worker counts jobs only. Use jobs= "
                "in the rule, or give the worker FAIRLANE_CPU_MILLICORES and FAIRLANE_MEMORY_MIB."
            )

    def shortage(self, cost: Resources, held: Resources) -> tuple[Dimension, ...]:
        """Name what a job needs more of than the tenant may still use while it holds ``held``."""
        most = {
            Dimension.CPU: self.cpu_millicores,
            Dimension.MEMORY: self.memory_mib,
            Dimension.TASKS: self.jobs,
        }
        return tuple(
            dimension
            for dimension, limit in most.items()
            if limit is not None and held.amount(dimension) + cost.amount(dimension) > limit
        )


_OPTIONAL = ("jobs", "cpu_millicores", "memory_mib")
NO_LIMITS = TenantRule()
"""What a tenant gets when nothing is set."""

type TenantRules = TenantRule | Callable[[str | None], TenantRule]
"""One rule for every tenant, or a function that returns the rule of a tenant."""


def counted(demand: Resources) -> Resources:
    """Return what one running job counts towards the limits of its tenant."""
    return Resources(cpu_millicores=demand.cpu_millicores, memory_mib=demand.memory_mib, tasks=1)
