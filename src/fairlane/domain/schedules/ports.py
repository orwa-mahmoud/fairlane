"""What recurring work needs from a database."""

from collections.abc import Sequence
from typing import Protocol

from fairlane.domain.jobs.entities import All
from fairlane.domain.schedules.entities import Schedule, StoredSchedule
from fairlane.domain.schedules.recurrence import Recurrence


class ScheduleStore(Protocol):
    """Durable schedules, kept beside the jobs they submit."""

    async def put_schedule(self, schedule: Schedule) -> StoredSchedule:
        """Create or replace the tenant's schedule of this name.

        Storing the same rule again keeps the next run, so an application can do it on every
        start. A new rule or zone counts from now. A paused schedule stays paused, and one whose
        times an operator changed keeps them. Its copies get the new job.
        """
        ...

    async def change_schedule(
        self, name: str, *, tenant: str | None, recurrence: Recurrence | None
    ) -> StoredSchedule:
        """Give a schedule other times that the application does not replace, or None for its own.

        Two schedules of one job cannot have the same times.
        """
        ...

    async def add_schedule(
        self, name: str, *, tenant: str | None, copy_of: str, recurrence: Recurrence
    ) -> StoredSchedule:
        """Run the job of an existing schedule at more times, under a new name."""
        ...

    async def schedules(
        self, *, tenant: str | All | None, owner: str | None
    ) -> Sequence[StoredSchedule]: ...

    async def pause_schedule(
        self, name: str, *, tenant: str | None, paused: bool
    ) -> StoredSchedule:
        """Stop or restart a schedule. Times that pass during a pause are not missed runs."""
        ...

    async def delete_schedule(self, name: str, *, tenant: str | None) -> None:
        """End a schedule. Jobs it already submitted are not affected."""
        ...

    async def run_schedules(self, *, limit: int) -> float | None:
        """Submit the jobs of schedules that are due. Return the seconds until the next one is.

        That is zero when ``limit`` schedules were run, because others may be due as well.
        Submitting a schedule's jobs and moving it to its next run is one transaction, so
        competing workers and a crash cannot repeat or lose a run.
        """
        ...
