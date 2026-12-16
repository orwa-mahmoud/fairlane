"""What the rest of Fairlane needs from a database."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from fairlane.domain.jobs.entities import Job, JobSubmission

type Clock = Callable[[], datetime]


@dataclass(frozen=True, slots=True, kw_only=True)
class Submitted:
    """The job a submission led to."""

    job_id: str
    replayed: bool
    """True when an earlier submission with the same idempotency key created the job."""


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

    async def close(self) -> None: ...
