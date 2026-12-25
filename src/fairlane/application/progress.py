"""Saves what running jobs report about themselves, together and not too often."""

import asyncio
import logging
from dataclasses import dataclass
from typing import Final

from fairlane.domain.jobs.entities import Job, Progress
from fairlane.domain.jobs.ports import JobStore
from fairlane.errors import StoreError

logger = logging.getLogger("fairlane.worker")

SECONDS_BETWEEN_SAVES: Final = 1.0


class ProgressKeeper:
    """Holds the newest progress of each running job and saves all of it in one write a second.

    Reporting only replaces a value in memory, so a handler may do it as often as it likes and
    from any thread. The last value is stored with the outcome of the job.
    """

    def __init__(self, store: JobStore) -> None:
        self._store = store
        self._held: dict[str, _Held] = {}
        self._failing = False

    def hold(self, job: Job) -> None:
        self._held[job.id] = _Held(job)

    def drop(self, job_id: str) -> None:
        self._held.pop(job_id, None)

    def report(self, job: Job, progress: Progress) -> None:
        """Remember a job's progress. What a handler reports after its attempt is ignored."""
        if self.holds(job):
            self._held[job.id].newest = progress

    def holds(self, job: Job) -> bool:
        """Whether this attempt still runs. A later one of the same job is another ``Job``."""
        held = self._held.get(job.id)
        return held is not None and held.job is job

    def newest(self, job_id: str) -> Progress | None:
        held = self._held.get(job_id)
        return None if held is None else held.newest

    async def run(self) -> None:
        """Save until cancelled."""
        while True:
            await asyncio.sleep(SECONDS_BETWEEN_SAVES)
            await self.save()

    async def save(self) -> None:
        """Store what changed since the last time. What fails is saved again with the next."""
        changed = [
            (held, held.newest)
            for held in self._held.values()
            if held.newest is not None and held.newest != held.saved
        ]
        if not changed:
            return
        try:
            await self._store.save_progress([(held.job, newest) for held, newest in changed])
        except StoreError:
            if not self._failing:
                logger.warning("Progress cannot be saved. Trying again.", exc_info=True)
            self._failing = True
            return
        self._failing = False
        for held, newest in changed:
            held.saved = newest


@dataclass(slots=True)
class _Held:
    job: Job
    newest: Progress | None = None
    saved: Progress | None = None
