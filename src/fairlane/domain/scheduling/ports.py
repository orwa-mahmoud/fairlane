"""What a scheduler is given and what it answers."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from inspect import iscoroutinefunction
from typing import Final, Protocol

from fairlane._numbers import is_positive
from fairlane.domain.jobs.entities import Profile
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.scheduling.tenants import Scope, TenantRule, TenantRules
from fairlane.errors import ConfigurationError


class WaitReason(StrEnum):
    """Why a ready job was not started."""

    BUSY = "busy"
    """It fits this worker once running jobs finish."""
    PROTECTED = "protected"
    """The free room is kept for another lane."""
    LANE_LIMIT = "lane_limit"
    """Its lane already uses the most it may on this worker."""
    COMPUTE_LIMIT = "compute_limit"
    """Calculation jobs already use the most they may on this worker."""
    MEMORY_IN_USE = "memory_in_use"
    """It would fit, but more memory is really in use than ``pause_above_memory`` allows."""
    HELD = "held"
    """The free capacity is being collected for a job that has waited longer."""
    TENANT_LIMIT = "tenant_limit"
    """Its tenant already runs as much as it may."""
    OVER_TENANT_LIMIT = "over_tenant_limit"
    """It alone needs more than its tenant may use."""
    TENANT_RULE_FAILED = "tenant_rule_failed"
    """The application's function did not return a rule for its tenant."""
    ORDERING = "ordering"
    """An earlier job with the same ordering key has not finished."""
    UNSERVED_LANE = "unserved_lane"
    """This worker does not serve its lane."""
    UNSCHEDULABLE = "unschedulable"
    """It needs more than this worker can ever give its lane."""
    QUEUED = "queued"
    """Nothing prevents it. Work whose turn comes first is started before it."""
    DELAYED = "delayed"
    """Its due time or retry delay has not passed."""
    NO_WORKER = "no_worker"
    """No worker is running."""
    NO_HANDLER = "no_handler"
    """No running worker has a handler for its kind and payload version."""
    WORKER_LOST = "worker_lost"
    """The worker that ran it stopped responding, and no other has taken it over yet."""


@dataclass(frozen=True, slots=True, kw_only=True)
class WaitingJob:
    """What your own function learns about a waiting job. The payload is not part of it."""

    id: str
    """The id of the job."""
    sequence: int
    """Grows with every saved job, so the highest one is the newest."""
    tenant: str | None
    """The tenant the job belongs to, or None."""
    kind: str
    """The name the job is registered under."""
    lane: str
    """The lane the job runs in."""
    priority: int
    """The priority it was saved with, without what waiting adds."""
    ordering_key: str | None
    """Jobs of a tenant with the same key run one after the other. You see only the first."""
    profile: Profile
    """Whether it is a calculation job, which runs in a process of its own."""
    cpu_millicores: int
    """The CPU its handler states. Zero when it states none."""
    memory_mib: int
    """The memory its handler states. Zero when it states none."""
    due_at: datetime
    """Since when it may start, in UTC."""
    waited_seconds: float
    """How long it has been waiting since then."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Candidate:
    """A ready job as the scheduler sees it. The payload is not part of the decision."""

    job_id: str
    sequence: int
    tenant: str | None
    kind: str
    payload_version: int = 1
    lane: str
    demand: Resources
    ready_at: datetime
    priority: int = 0
    ordering_key: str | None = None
    last_attempt: bool = False
    """Whether losing its worker once more would make the job fail."""

    def facts(self, now: datetime) -> WaitingJob:
        """Return what the application's own functions learn about the job."""
        return WaitingJob(
            id=self.job_id,
            sequence=self.sequence,
            tenant=self.tenant,
            kind=self.kind,
            lane=self.lane,
            priority=self.priority,
            ordering_key=self.ordering_key,
            profile=Profile.COMPUTE if self.demand.processes else Profile.IO,
            cpu_millicores=self.demand.cpu_millicores,
            memory_mib=self.demand.memory_mib,
            due_at=self.ready_at,
            waited_seconds=max(0.0, (now - self.ready_at).total_seconds()),
        )


DEFAULT_HOLD_SECONDS: Final = 30.0

type HoldTime = Callable[[WaitingJob], float]
"""Gets a waiting job and returns after how many seconds of waiting room is collected for it."""

type HoldRule = Callable[[Candidate, datetime], float]
"""Returns the hold time of a candidate at a moment."""


@dataclass(frozen=True, slots=True, kw_only=True)
class SchedulingPolicy:
    """What a tenant gets, and how waiting time and priority are weighed."""

    aging_seconds: float = 5.0
    """Waiting this long is worth one priority step."""
    hold_after_seconds: float | HoldTime = DEFAULT_HOLD_SECONDS
    """With CPU and memory only: a job that does not fit and has waited this long gets the room that
    running jobs leave, and a lane that started nothing for this long gets a turn.

    A function gets a ``WaitingJob`` and returns the seconds for that job. A lane then gets its turn
    after 30 seconds. The function is called often and holds up the worker while it runs, so it must
    be quick and must not ask a database."""
    tenant_rule: TenantRules = field(default_factory=TenantRule)
    """The share and the limits of each tenant: one ``TenantRule`` for all of them, or a function
    that gets a tenant and returns its rule, for example by plan. Jobs without a tenant share one
    rule, and the function gets None for them.

    The function is called often and holds up the worker while it runs, so it must be quick and
    must not ask a database. Not set means that all tenants weigh the same and none has a limit."""

    def __post_init__(self) -> None:
        if iscoroutinefunction(self.hold_after_seconds):
            raise ConfigurationError(
                "The function for hold_after_seconds must be a plain function, not an async one."
            )
        if not (is_positive(self.aging_seconds) and is_positive(self.lane_turn_seconds)):
            raise ConfigurationError("Aging and hold times must be greater than zero.")
        if iscoroutinefunction(self.tenant_rule):
            raise ConfigurationError("tenant_rule must be a plain function, not an async one.")
        if not (isinstance(self.tenant_rule, TenantRule) or callable(self.tenant_rule)):
            raise ConfigurationError("tenant_rule must be a TenantRule or a function.")

    @property
    def lane_turn_seconds(self) -> float:
        """How long a lane may start nothing before it gets a turn."""
        hold = self.hold_after_seconds
        return DEFAULT_HOLD_SECONDS if callable(hold) else hold

    def hold_seconds(self, candidate: Candidate, now: datetime) -> float:
        """Return how long a job waits before room is collected for it.

        Raises whatever the application's function raises, and an error when it returns no time.
        """
        hold = self.hold_after_seconds
        if not callable(hold):
            return hold
        seconds = hold(candidate.facts(now))
        if not is_positive(seconds):
            raise ValueError(f"The hold time must be greater than zero and finite, not {seconds}.")
        return seconds


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerLoad:
    """What is running when a decision is made."""

    now: datetime
    free: Resources
    used: Mapping[str, Resources] = field(default_factory=dict)
    """What this worker's jobs hold in each lane."""
    used_by_compute: Resources = field(default_factory=Resources)
    """What this worker's calculation jobs hold."""
    rules: Mapping[str | None, TenantRule | None] = field(default_factory=dict)
    """What each tenant gets. None means that its rule could not be read, so nothing of it starts.
    A tenant that is not listed has no limit and weighs 1."""
    running: Mapping[Scope, Resources] = field(default_factory=dict)
    """What the running jobs of each tenant and lane count, on all workers together."""
    last_started: Mapping[Scope, datetime] = field(default_factory=dict)
    """When any worker last started a job for each tenant and lane."""
    lane_started: Mapping[str, datetime] = field(default_factory=dict)
    """When this worker last started a job of each lane."""
    memory_paused: bool = False
    """Whether too much memory is really in use to start anything."""
    active_keys: frozenset[tuple[str | None, str]] = frozenset()
    """Tenant and ordering key of work known to be unfinished."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Wait:
    """Why one candidate waits and which resources are short."""

    reason: WaitReason
    short_of: tuple[Dimension, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class Decision:
    """The jobs to start, and the reason each other candidate must wait."""

    starts: Sequence[Candidate] = ()
    """In the order of their turns."""
    waits: Mapping[str, Wait] = field(default_factory=dict)
    """By job id, once every job in ``starts`` runs."""


class Scheduler(Protocol):
    """Chooses jobs from a bounded set of ready candidates."""

    def pick(self, candidates: Sequence[Candidate], load: WorkerLoad) -> Decision:
        """Choose every candidate that may start now, one after another.

        Each choice counts the ones before it as running. Must not change any state.
        """
        ...
