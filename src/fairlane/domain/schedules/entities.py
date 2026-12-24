"""A recurring job and the rule for runs that were missed."""

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from itertools import islice, takewhile
from typing import Final

from fairlane.domain.jobs.entities import MAX_PRIORITY, JobSubmission, chosen, validate_name
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.errors import ConfigurationError

ON_TIME: Final = timedelta(minutes=1)
"""A run dispatched within this time of its moment does not count as missed."""
MOST_CAUGHT_UP: Final = 100
"""The most missed runs that one dispatch submits."""


class Missed(StrEnum):
    """What to do with runs whose time passed while no worker was there."""

    LATEST = "latest"
    """Run once for all of them, unless a run on time follows in the same moment."""
    SKIP = "skip"
    """Run none of them."""
    ALL = "all"
    """Run each of them, up to the 100 most recent."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Schedule:
    """A named rule that submits a job at each of its times."""

    name: str
    """Unique for the tenant. Saving the same name again replaces the schedule."""
    recurrence: Recurrence
    """When it runs."""
    submission: JobSubmission
    """What each run submits. Its due time and idempotency key are set per run."""
    missed: Missed = Missed.LATEST
    """What to do with runs that no worker was there for."""
    paused: bool = False
    """Whether it submits nothing for now."""

    def __post_init__(self) -> None:
        validate_name("schedule name", self.name)
        object.__setattr__(self, "missed", chosen("missed", self.missed, Missed))
        if self.submission.due_at is not None or self.submission.idempotency_key is not None:
            raise ConfigurationError("A schedule sets the due time and key of its jobs itself.")

    def due(self, next_run_at: datetime, now: datetime) -> list[JobSubmission]:
        """Return the jobs to submit now, oldest first.

        Jobs for missed runs get the lowest priority, so catching up does not hold back the
        tenant's current work.
        """
        passed = takewhile(lambda run: run >= next_run_at, self.recurrence.before(now))
        runs = list(islice(passed, MOST_CAUGHT_UP))
        on_time = [run for run in runs if now - run <= ON_TIME]
        missed = [run for run in runs if now - run > ON_TIME]
        if self.missed is Missed.SKIP or (self.missed is Missed.LATEST and on_time):
            missed = []
        elif self.missed is Missed.LATEST:
            missed = missed[:1]
        late = [self._job(run, priority=-MAX_PRIORITY) for run in reversed(missed)]
        return late + [self._job(run) for run in reversed(on_time)]

    def next_run(self, now: datetime) -> datetime:
        """Return the first run after ``now``."""
        return next(self.recurrence.after(now))

    def _job(self, run: datetime, *, priority: int | None = None) -> JobSubmission:
        return replace(
            self.submission,
            due_at=run,
            priority=self.submission.priority if priority is None else priority,
            idempotency_key=f"schedule:{self.name}:{run:%Y-%m-%dT%H:%M:%SZ}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class StoredSchedule:
    """A schedule and when it runs next."""

    schedule: Schedule
    """The schedule as it was saved."""
    next_run_at: datetime
    """When it submits its next job."""
    app_recurrence: Recurrence | None = None
    """When the application wants it to run, while an operator's times are in force instead."""
    copy_of: str | None = None
    """The application's schedule whose job this one runs, if an operator added it."""
