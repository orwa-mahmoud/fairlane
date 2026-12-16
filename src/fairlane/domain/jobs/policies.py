"""The legal moves between job states. Every adapter asks this module."""

from typing import Final

from fairlane.domain.jobs.entities import JobState
from fairlane.errors import InvalidTransitionError

_ALLOWED: Final = {
    JobState.SCHEDULED: frozenset({JobState.WAITING, JobState.CANCELLED}),
    JobState.WAITING: frozenset({JobState.RUNNING, JobState.CANCELLED}),
    JobState.RUNNING: frozenset(
        {
            JobState.WAITING,
            JobState.RETRYING,
            JobState.SUCCEEDED,
            JobState.FAILED,
            JobState.CANCELLED,
            JobState.UNCERTAIN,
        }
    ),
    JobState.RETRYING: frozenset({JobState.WAITING, JobState.CANCELLED}),
    JobState.SUCCEEDED: frozenset[JobState](),
    JobState.FAILED: frozenset({JobState.WAITING}),
    JobState.CANCELLED: frozenset[JobState](),
    JobState.UNCERTAIN: frozenset({JobState.WAITING, JobState.SUCCEEDED, JobState.FAILED}),
}

FINISHED: Final = frozenset({JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED})
"""States in which nothing more happens unless an operator acts."""


def require_transition(current: JobState, target: JobState) -> None:
    """Raise unless a job may move from ``current`` to ``target``."""
    if target not in _ALLOWED[current]:
        raise InvalidTransitionError(current, target)
