"""What a scheduler is given and what it answers."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol

from fairlane._numbers import is_positive
from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.errors import ConfigurationError


class WaitReason(StrEnum):
    """Why a ready job was not started."""

    BUSY = "busy"
    """It fits this worker once running jobs finish."""
    PROTECTED = "protected"
    """The free capacity is guaranteed to another lane."""
    HELD = "held"
    """The free capacity is being collected for a job that has waited longer."""
    TENANT_LIMIT = "tenant_limit"
    """Its tenant already runs as many jobs in this lane as it may."""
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
class Candidate:
    """A ready job as the scheduler sees it. The payload is not part of the decision."""

    job_id: str
    sequence: int
    tenant: str | None
    lane: Lane
    demand: Resources
    ready_at: datetime
    priority: int = 0
    ordering_key: str | None = None
    last_attempt: bool = False
    """Whether losing its worker once more would make the job fail."""


@dataclass(frozen=True, slots=True, kw_only=True)
class SchedulingPolicy:
    """How waiting time, tenants and priority are weighed."""

    aging_seconds: float = 5.0
    """Waiting this long is worth one priority step."""
    hold_after_seconds: float = 30.0
    """A job next in turn that has waited this long may collect capacity as it drains."""
    tenant_limits: Mapping[Lane, int] = field(default_factory=dict)
    """The most jobs one tenant may run at once in a lane, across all workers."""
    tenant_weights: Mapping[str, int] | Mapping[None, int] | Mapping[str | None, int] = field(
        default_factory=dict
    )
    """Relative shares. A tenant that is not listed weighs 1. None is for jobs without a tenant."""

    def __post_init__(self) -> None:
        if not (is_positive(self.aging_seconds) and is_positive(self.hold_after_seconds)):
            raise ConfigurationError("Aging and hold times must be greater than zero.")
        if any(
            limit < 1 for limit in (*self.tenant_limits.values(), *self.tenant_weights.values())
        ):
            raise ConfigurationError("Tenant limits and weights must be at least 1.")

    def weight(self, tenant: str | None) -> int:
        """Return a tenant's weight, which is 1 unless it was set."""
        weights: Mapping[Any, int] = self.tenant_weights
        return weights.get(tenant, 1)


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerLoad:
    """What is running when a decision is made."""

    now: datetime
    free: Resources
    used: Mapping[Lane, Resources] = field(default_factory=dict)
    """What this worker's jobs hold in each lane."""
    running: Mapping[tuple[str | None, Lane], int] = field(default_factory=dict)
    """Running jobs per tenant and lane, across all workers."""
    last_started: Mapping[tuple[str | None, Lane], datetime] = field(default_factory=dict)
    """When this worker last started a job for each tenant and lane."""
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
