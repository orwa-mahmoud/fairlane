"""The legal moves between job states and what follows a failure. Every adapter asks this module."""

from dataclasses import dataclass
from typing import Final

from fairlane._numbers import is_zero_or_more
from fairlane.domain.jobs.entities import Job, JobEvent, JobState, Resolution
from fairlane.errors import ConfigurationError, InvalidTransitionError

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

DELAYED: Final = frozenset({JobState.SCHEDULED, JobState.RETRYING})
"""States of a job whose time has not come."""
FINISHED: Final = frozenset({JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED})
"""States in which nothing more happens unless an operator acts."""
SETTLED: Final = FINISHED | {JobState.UNCERTAIN}
"""States a job stays in until an operator acts, whether or not its outcome is known."""

EVENT_OF_STATE: Final = {
    JobState.SUCCEEDED: JobEvent.SUCCEEDED,
    JobState.RETRYING: JobEvent.RETRYING,
    JobState.FAILED: JobEvent.FAILED,
    JobState.CANCELLED: JobEvent.CANCELLED,
    JobState.UNCERTAIN: JobEvent.UNCERTAIN,
    JobState.WAITING: JobEvent.RELEASED,
}
"""What the history records when an attempt leaves its job in a state."""

RESOLVED_STATE: Final = {
    Resolution.SUCCEEDED: JobState.SUCCEEDED,
    Resolution.FAILED: JobState.FAILED,
    Resolution.REPEAT: JobState.WAITING,
    Resolution.CONTINUE: JobState.WAITING,
}

LONGEST_RETRY_WAIT_SECONDS: Final = 100 * 365 * 86400.0
"""A hundred years. A wait that ends after the year 9999 could be stored but not read again."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryPolicy:
    """How long to wait before another attempt. The wait grows up to a cap."""

    first_delay_seconds: float = 1.0
    """The wait after the first failed attempt."""
    multiplier: float = 2.0
    """How much longer each wait is than the one before."""
    longest_delay_seconds: float = 300.0
    """No wait is longer than this."""

    def __post_init__(self) -> None:
        # NaN fails every comparison, so each one asks for what is right.
        if not (is_zero_or_more(self.first_delay_seconds) and self.multiplier >= 1):
            raise ConfigurationError("A retry delay cannot be negative or shrink.")
        long_enough = self.longest_delay_seconds >= self.first_delay_seconds
        if not long_enough:
            raise ConfigurationError("The longest retry delay is shorter than the first.")

    def delay(self, attempt: int, *, spread: float) -> float:
        """Return the wait after a failed attempt, counted from 1.

        ``spread`` from 0 to 1 shortens the wait by up to half, so that jobs which failed
        together do not all come back together.
        """
        if not self.first_delay_seconds:
            return 0.0
        longest = min(self.longest_delay_seconds, LONGEST_RETRY_WAIT_SECONDS)
        try:
            grown = self.first_delay_seconds * self.multiplier ** (attempt - 1)
        except OverflowError:
            grown = longest
        return min(grown, longest) * (1 - spread / 2)


def state_after_attempt(ended_as: JobState, *, cancel_requested: bool) -> JobState:
    """Decide what an attempt leaves its job in. A cancelled job does not run again."""
    runs_again = ended_as in (JobState.RETRYING, JobState.WAITING)
    return JobState.CANCELLED if cancel_requested and runs_again else ended_as


def state_after_lost_lease(job: Job, *, effect_unconfirmed: bool) -> JobState:
    """Decide what follows when a worker vanished during an attempt.

    An effect that must not repeat and was never confirmed needs an operator, whatever else
    applies.
    """
    if effect_unconfirmed:
        return JobState.UNCERTAIN
    if job.cancel_requested:
        return JobState.CANCELLED
    if job.attempts >= job.attempt_limit:
        return JobState.FAILED
    return JobState.WAITING


def require_transition(current: JobState, target: JobState) -> None:
    """Raise unless a job may move from ``current`` to ``target``."""
    if target not in _ALLOWED[current]:
        raise InvalidTransitionError(current, target)
