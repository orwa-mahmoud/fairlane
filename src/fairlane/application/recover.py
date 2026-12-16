"""Keeps the leases of running jobs alive and takes back those of vanished workers."""

import asyncio
import logging
import time
from collections.abc import Callable

from fairlane.domain.jobs.entities import Job
from fairlane.domain.jobs.ports import JobStore
from fairlane.errors import StoreError

logger = logging.getLogger("fairlane.worker")

RENEWALS_PER_LEASE = 3
RECLAIMED_PER_ROUND = 100


class LeaseKeeper:
    """Renews every lease of one worker in a single short transaction.

    A job whose lease could not be renewed in time is given up, because another worker may
    already be running it.
    """

    def __init__(
        self, store: JobStore, *, lease_seconds: float, on_lost: Callable[[str], None]
    ) -> None:
        self._store = store
        self._lease_seconds = lease_seconds
        self._on_lost = on_lost
        self._held: dict[str, tuple[Job, float]] = {}

    def hold(self, job: Job, *, claimed_at: float) -> None:
        """Watch a job. ``claimed_at`` is the monotonic time just before it was claimed."""
        self._held[job.id] = (job, claimed_at + self._lease_seconds)

    def drop(self, job_id: str) -> None:
        self._held.pop(job_id, None)

    def seconds_left(self, job_id: str) -> float:
        """How long this process may assume it still owns a job."""
        return self._held[job_id][1] - time.monotonic() if job_id in self._held else 0.0

    async def run(self) -> None:
        """Renew until cancelled."""
        while True:
            await asyncio.sleep(self._lease_seconds / RENEWALS_PER_LEASE)
            await self.renew()

    async def renew(self) -> None:
        jobs = [job for job, _ in self._held.values()]
        if not jobs:
            return
        asked_at = time.monotonic()
        try:
            async with asyncio.timeout(self._lease_seconds / RENEWALS_PER_LEASE):
                kept = await self._store.renew(jobs, lease_seconds=self._lease_seconds)
        except (StoreError, TimeoutError):
            logger.warning("Could not renew %d leases. Trying again.", len(jobs), exc_info=True)
            lost = [job.id for job in jobs if self.seconds_left(job.id) <= 0]
        else:
            for job in kept.values():
                if job.id in self._held:
                    self._held[job.id] = (job, asked_at + self._lease_seconds)
            lost = [job.id for job in jobs if job.id not in kept]
        for job_id in lost:
            if job_id in self._held:
                self.drop(job_id)
                self._on_lost(job_id)
