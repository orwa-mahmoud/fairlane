"""What a worker tells its observers. Events carry no payload, result or error text."""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Final

from fairlane.domain.jobs.entities import JobEvent
from fairlane.domain.jobs.ports import PoolUsage
from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.ports import WaitReason
from fairlane.domain.scheduling.resources import Resources

EVENT_QUEUE_LENGTH: Final = 1000
"""The most events one observer may hold. A slower observer loses later events."""


@dataclass(frozen=True, slots=True, kw_only=True)
class JobReference:
    """Identifies a job for logs and traces. Only ``kind`` and ``lane`` are fit for metrics."""

    job_id: str
    tenant: str | None
    owner: str | None
    correlation_id: str | None
    kind: str
    lane: str
    attempt: int


@dataclass(frozen=True, slots=True, kw_only=True)
class AttemptStarted:
    job: JobReference
    waited_seconds: float
    """From the moment the job was due until this attempt began."""


@dataclass(frozen=True, slots=True, kw_only=True)
class AttemptEnded:
    job: JobReference
    outcome: JobEvent
    duration_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class JobLost:
    """A job will not run again because its worker is gone. The worker that found it tells so."""

    job: JobReference
    outcome: JobEvent
    """``FAILED`` after its last attempt, or ``UNCERTAIN`` when it was in a step that must not
    repeat."""


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerSampled:
    """A worker's load, at every report."""

    worker: str
    running: int
    used: Mapping[str, Resources]
    """What its jobs hold in each lane, in what its mode counts."""
    used_by_compute: Resources
    """What its calculation jobs hold."""
    capacity: Capacity
    """Its mode, what it may run at once, and what each lane gets of it."""
    pool: PoolUsage
    waiting: Mapping[tuple[str, WaitReason], int]
    """Jobs passed over in the last scheduling round, out of those that round looked at."""
    oldest_wait_seconds: Mapping[str, float]
    """How long the oldest job each lane's last round looked at has been ready."""
    wakeups_degraded: bool
    events_dropped: int
    """Events lost so far because an observer was too slow."""


type WorkerEvent = AttemptStarted | AttemptEnded | JobLost | WorkerSampled
type Observer = Callable[[WorkerEvent], Awaitable[None] | None]
