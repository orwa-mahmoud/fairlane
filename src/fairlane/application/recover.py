"""Keeps the leases of running jobs alive and takes back those of vanished workers."""

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

from fairlane.domain.jobs.entities import Job
from fairlane.domain.jobs.ports import JobStore
from fairlane.errors import StoreError

logger = logging.getLogger("fairlane.worker")

RENEWALS_PER_LEASE = 3
RETRIES_PER_LEASE = 30
"""How often a lease could be renewed at the pace that follows a renewal that failed."""
RECLAIMED_PER_ROUND = 100


class LeaseKeeper:
    """Renews every lease of one worker in a single short transaction.

    A job is given up at the moment its lease ends, even while a renewal is still under way,
    because another worker may run it from then on.
    """

    def __init__(
        self, store: JobStore, *, lease_seconds: float, on_lost: Callable[[str], None]
    ) -> None:
        self._store = store
        self._lease_seconds = lease_seconds
        self._on_lost = on_lost
        self._held: dict[str, _Held] = {}
        self._failing = False

    def hold(self, job: Job, *, claimed_at: float) -> None:
        """Watch a job. ``claimed_at`` is the monotonic time just before it was claimed."""
        self._extend(job, claimed_at)

    def drop(self, job_id: str) -> None:
        if held := self._held.pop(job_id, None):
            held.alarm.cancel()

    def seconds_left(self, job_id: str) -> float:
        """How long this process may assume it still owns a job."""
        return self._held[job_id].ends_at - time.monotonic() if job_id in self._held else 0.0

    async def run(self) -> None:
        """Renew until cancelled."""
        while True:
            pace = RETRIES_PER_LEASE if self._failing else RENEWALS_PER_LEASE
            await asyncio.sleep(self._lease_seconds / pace)
            await self.renew()

    async def renew(self) -> None:
        jobs = [held.job for held in self._held.values()]
        if not jobs:
            self._failing = False
            return
        asked_at = time.monotonic()
        try:
            async with asyncio.timeout(self._lease_seconds / RENEWALS_PER_LEASE):
                kept = await self._store.renew(jobs, lease_seconds=self._lease_seconds)
        except (StoreError, TimeoutError):
            if not self._failing:
                logger.warning("Could not renew %d leases. Trying again.", len(jobs), exc_info=True)
            self._failing = True
        else:
            self._failing = False
            for job in jobs:
                held = self._held.get(job.id)
                if held is None or held.job is not job:
                    continue  # It ended, or began again, while this renewal was under way.
                if job.id in kept:
                    self._extend(kept[job.id], asked_at)
                else:
                    self._give_up(job.id)

    def _extend(self, job: Job, since: float) -> None:
        self.drop(job.id)
        left = since + self._lease_seconds - time.monotonic()
        alarm = asyncio.get_running_loop().call_later(left, self._give_up, job.id)
        self._held[job.id] = _Held(job, since + self._lease_seconds, alarm)

    def _give_up(self, job_id: str) -> None:
        self.drop(job_id)
        self._on_lost(job_id)


@dataclass(frozen=True, slots=True)
class _Held:
    job: Job
    ends_at: float
    """The monotonic time until which this process may assume that it owns the job."""
    alarm: asyncio.TimerHandle
