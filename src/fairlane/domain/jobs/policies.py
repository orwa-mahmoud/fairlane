"""The legal moves between job states. Every adapter asks this module."""

from typing import Final

from fairlane.domain.jobs.entities import Job, JobState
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


SETTLED: Final = FINISHED | {JobState.UNCERTAIN}
"""States a job stays in until an operator acts, whether or not its outcome is known."""


def state_after_lost_lease(job: Job) -> JobState:
    """Decide what follows when a worker vanished during an attempt."""
    if job.attempts >= job.submission.max_attempts:
        return JobState.FAILED
    return JobState.WAITING


def require_transition(current: JobState, target: JobState) -> None:
    """Raise unless a job may move from ``current`` to ``target``."""
    if target not in _ALLOWED[current]:
        raise InvalidTransitionError(current, target)
