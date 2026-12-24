"""Jobs that changed since somebody last looked."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from fairlane.domain.jobs.entities import JobState


@dataclass(frozen=True, slots=True, kw_only=True)
class JobChange:
    """A job that is new or has changed, without its data."""

    job_id: str
    """The job's id, for ``Client.get``."""
    kind: str
    """The name its handler is registered under."""
    state: JobState
    """The state when the change was found. A job that changed twice is found once."""
    tenant: str | None
    """The tenant it belongs to, if any."""
    owner: str | None
    """The user it was started for, if any."""


class ChangeFinder(Protocol):
    """Remembers what it has seen of the queue and finds what is new."""

    async def find(self) -> Sequence[JobChange]:
        """Return every job that changed since the last call.

        New jobs, starts, progress, lost workers, ends, cancellations and repairs count, whichever
        process made them. The first call finds nothing, because it only sees how the queue is.
        After a call that failed, the next one finds what that one would have found, and what came
        since.
        """
        ...
