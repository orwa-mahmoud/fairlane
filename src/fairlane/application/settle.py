"""Stores how attempts ended, those that end at almost the same time in one write."""

import asyncio
from dataclasses import dataclass

from fairlane.domain.jobs.entities import Job, JobState
from fairlane.domain.jobs.ports import LARGEST_GROUP, JobStore, Settlement
from fairlane.errors import StoreError


class OutcomeWriter:
    """Writes one group of outcomes after another.

    An attempt that ends alone is written at once. What ends during a write waits for it and goes
    into the next one.
    """

    def __init__(self, store: JobStore) -> None:
        self._store = store
        self._waiting: list[_Outcome] = []
        self._unstored: dict[tuple[str, int], _Outcome] = {}
        self._writing: asyncio.Task[None] | None = None

    async def write(self, job: Job, settlement: Settlement) -> JobState | None:
        """Store how an attempt ended and return the job's state, or None when the job was lost.

        The first outcome of an attempt counts. Cancelling a caller does not take it back, and
        a second call for the same attempt waits for it. A group that fails raises
        ``StoreError`` for each of its members, whichever of them made it fail.
        """
        attempt = job.id, job.generation
        outcome = self._unstored.get(attempt)
        if outcome is None:
            outcome = _Outcome(job, settlement, asyncio.get_running_loop().create_future())
            self._unstored[attempt] = outcome
            self._waiting.append(outcome)
        # A write that was cancelled before it began has ended without clearing its place.
        if self._writing is None or self._writing.done():
            # The task begins after everything that ends in this turn of the event loop.
            self._writing = asyncio.create_task(self._write_groups())
        return await asyncio.shield(outcome.stored)

    async def close(self) -> None:
        """Give up what nobody waits for any more."""
        if self._writing is not None:
            self._writing.cancel()
            await asyncio.gather(self._writing, return_exceptions=True)

    async def _write_groups(self) -> None:
        try:
            while self._waiting:
                group = self._waiting[:LARGEST_GROUP]
                del self._waiting[:LARGEST_GROUP]
                await self._write_group(group)
        finally:
            self._writing = None

    async def _write_group(self, group: "list[_Outcome]") -> None:
        endings = [(one.job, one.settlement) for one in group]
        try:
            (answer,) = await asyncio.gather(self._store.settle(endings), return_exceptions=True)
            for one in group:
                if isinstance(answer, BaseException):
                    one.stored.set_exception(_failed(answer))
                    one.stored.exception()  # Mark it as seen. A caller may have left.
                else:
                    one.stored.set_result(answer.get(one.job.id))
        finally:
            for one in group:
                del self._unstored[one.job.id, one.job.generation]
                one.stored.cancel()  # Changes nothing unless the write itself was stopped.


def _failed(cause: BaseException) -> StoreError:
    error = StoreError("A group of outcomes was not stored.")
    error.__cause__ = cause
    return error


@dataclass(frozen=True, slots=True, eq=False)
class _Outcome:
    job: Job
    settlement: Settlement
    stored: asyncio.Future[JobState | None]
