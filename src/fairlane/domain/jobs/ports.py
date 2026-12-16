"""What the rest of Fairlane needs from a database."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from fairlane.domain.jobs.entities import Job, JobState, JobSubmission, Lane
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.resources import Resources

type Clock = Callable[[], datetime]


@dataclass(frozen=True, slots=True, kw_only=True)
class Submitted:
    """The job a submission led to."""

    job_id: str
    replayed: bool
    """True when an earlier submission with the same idempotency key created the job."""


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkFilter:
    """The jobs one worker could run."""

    lanes: Mapping[Lane, Resources]
    """The lanes it serves, each with the most that one job there may need."""
    kinds: Sequence[tuple[str, int]]
    """The job kinds and payload versions it has handlers for."""


@dataclass(frozen=True, slots=True, kw_only=True)
class ReadyWork:
    """A bounded view of the queue for one scheduling round."""

    now: datetime
    candidates: Sequence[Candidate]
    running: Mapping[tuple[str, Lane], int]
    last_started: Mapping[tuple[str, Lane], datetime]
    next_due_at: datetime | None
    """When the next delayed job becomes ready, if any is stored."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Settlement:
    """How an attempt ended and what the job becomes."""

    state: JobState
    result: str | None = field(default=None, repr=False)
    error: str | None = None
    retry_at: datetime | None = None
    """When the next attempt may start. Set only for a job that becomes retrying."""


class JobStore(Protocol):
    """Durable job storage. Each call is one short transaction unless a connection is given."""

    async def migrate(self) -> None:
        """Create or upgrade the tables. Safe to run from several processes at once."""
        ...

    async def enqueue(
        self, submission: JobSubmission, *, connection: object | None = None
    ) -> Submitted:
        """Store a job, or find the one its idempotency key already created.

        With ``connection`` the writes join the caller's open transaction. The caller commits or
        rolls back, and the store does neither.
        """
        ...

    async def get(self, job_id: str, *, tenant: str) -> Job | None: ...

    async def ready(self, work: WorkFilter) -> ReadyWork:
        """Read candidates from many tenants without scanning the whole backlog.

        Jobs whose due time has passed become waiting first. Of the jobs that share an ordering
        key only the one whose turn it is appears.
        """
        ...

    async def claim(
        self, job_id: str, *, owner: str, lease_seconds: float, tenant_limit: int | None = None
    ) -> Job | None:
        """Start an attempt, or return None when the job may no longer start.

        State, ordering and the tenant limit are checked again in the claiming transaction, so a
        candidate chosen from an old view is safe to claim.
        """
        ...

    async def renew(self, jobs: Sequence[Job], *, lease_seconds: float) -> Mapping[str, Job]:
        """Extend leases that are still valid. Jobs missing from the answer are lost."""
        ...

    async def settle(self, job: Job, settlement: Settlement) -> None:
        """Record how an attempt ended, or raise ``LeaseLostError`` and change nothing."""
        ...

    async def reclaim(self, *, limit: int) -> Sequence[str]:
        """Take back jobs whose lease expired and return their ids."""
        ...

    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT:
        """Run an application's operation in one short transaction of its own."""
        ...

    async def close(self) -> None:
        """Close connections the store opened. A pool it was given stays open."""
        ...
