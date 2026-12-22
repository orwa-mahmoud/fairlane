"""Finds changed jobs in portable SQL, without writing anything for it.

New jobs and history entries are the rows with the largest numbers. A start and progress leave no
entry, so the running jobs are compared with those of the last look. So are the jobs that are due
soon, because one that starts to wait leaves no entry either.
"""

import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Final

from fairlane.domain.jobs.changes import ChangeFinder, JobChange
from fairlane.domain.jobs.entities import JobState
from fairlane.infrastructure.persistence.sql_base import Row, Session, SqlBase, micros, tenant_name

ROWS_PER_READ: Final = 1_000
NUMBERS_WATCHED: Final = 500
"""How many missing numbers are looked for again."""
MISSING_SECONDS: Final = 300.0
"""How long a missing number is looked for. One that was rolled back never appears."""
DUE_SOON_SECONDS: Final = 10.0
"""Far longer than the time between two looks, so that no job becomes due unseen."""
DUE_SOON: Final = 500

_FIELDS: Final = "j.id, j.kind, j.state, j.tenant, j.owner"


class ChangeQueries(SqlBase):
    """Hands out finders, each with a memory of its own."""

    def change_finder(self) -> ChangeFinder:
        return _Finder(self._read_queue, self._now)


class _Finder:
    def __init__(
        self,
        read: Callable[[], AbstractAsyncContextManager[Session]],
        now: Callable[[Session], Awaitable[int]],
    ) -> None:
        self._read = read
        self._now = now
        self._started = False
        self._jobs = _Numbered("fairlane_jobs", "FROM fairlane_jobs j", "j.sequence")
        self._history = _Numbered(
            "fairlane_history",
            "FROM fairlane_history h JOIN fairlane_jobs j ON j.id = h.job_id",
            "h.sequence",
        )
        self._running: dict[str, tuple[int, str | None]] = {}
        self._due_soon: set[str] = set()

    async def find(self) -> Sequence[JobChange]:
        async with self._read() as session:
            if not self._started:
                await self._jobs.start(session)
                await self._history.start(session)
            # Each read sees the jobs later than the one before, so the last one is right.
            rows = [
                *await self._jobs.newer(session),
                *await self._history.newer(session),
                *await self._started_or_progressed(session),
                *await self._became_ready(session),
            ]
        if not self._started:
            self._started = True
            return ()
        return tuple({row["id"]: _change(row) for row in rows}.values())

    async def _started_or_progressed(self, session: Session) -> list[Row]:
        rows = await session.rows(
            "".join(
                (
                    "SELECT ",
                    _FIELDS,
                    ", j.generation, j.progress FROM fairlane_jobs j WHERE j.state = 'running'",
                )
            )
        )
        before = self._running
        self._running = {row["id"]: (row["generation"], row["progress"]) for row in rows}
        return [row for row in rows if before.get(row["id"]) != self._running[row["id"]]]

    async def _became_ready(self, session: Session) -> list[Row]:
        soon = await session.rows(
            "SELECT id FROM fairlane_jobs WHERE state IN ('scheduled', 'retrying')"
            " AND due_at <= ? ORDER BY due_at, sequence LIMIT ?",
            await self._now(session) + micros(DUE_SOON_SECONDS),
            DUE_SOON,
        )
        before = self._due_soon
        self._due_soon = {row["id"] for row in soon}
        gone = before - self._due_soon
        if not gone:
            return []
        return await session.rows(
            "".join(
                (
                    "SELECT ",
                    _FIELDS,
                    " FROM fairlane_jobs j WHERE j.id IN (?)"
                    " AND j.state NOT IN ('scheduled', 'retrying')",
                )
            ),
            tuple(gone),
        )


class _Numbered:
    """Reads the rows of a table that were added since the last time, by their growing number.

    A transaction takes its number before it commits, so a smaller number can appear after a
    larger one. Numbers that are missing are therefore looked for again.
    """

    def __init__(self, table: str, source: str, number: str) -> None:
        self._newest = "".join(("SELECT MAX(sequence) AS newest FROM ", table))
        select = "".join(("SELECT ", number, " AS number, ", _FIELDS, " ", source, " WHERE "))
        self._after = "".join((select, number, " > ? ORDER BY ", number, " LIMIT ?"))
        self._again = "".join((select, number, " IN (?)"))
        self._last = 0
        self._missing: dict[int, float] = {}

    async def start(self, session: Session) -> None:
        """Begin a little before the end, to know which numbers are missing already."""
        newest = (await session.rows(self._newest))[0]["newest"] or 0
        self._last = max(0, newest - NUMBERS_WATCHED)

    async def newer(self, session: Session) -> list[Row]:
        found: list[Row] = []
        if self._missing:
            found += await session.rows(self._again, tuple(self._missing))
            self._forget(row["number"] for row in found)
        while True:
            rows = await session.rows(self._after, self._last, ROWS_PER_READ)
            found += rows
            if rows:
                self._advance([row["number"] for row in rows])
            if len(rows) < ROWS_PER_READ:
                return found

    def _forget(self, appeared: Iterable[int]) -> None:
        now = time.monotonic()
        for number in appeared:
            del self._missing[number]
        self._missing = {number: until for number, until in self._missing.items() if until > now}

    def _advance(self, numbers: Sequence[int]) -> None:
        newest = numbers[-1]
        # A server that restarts may skip thousands of numbers that nobody will ever use.
        expected = range(max(self._last + 1, newest - NUMBERS_WATCHED), newest)
        until = time.monotonic() + MISSING_SECONDS
        self._missing |= dict.fromkeys(sorted(set(expected).difference(numbers)), until)
        self._missing = dict(list(self._missing.items())[-NUMBERS_WATCHED:])
        self._last = newest


def _change(row: Row) -> JobChange:
    return JobChange(
        job_id=row["id"],
        kind=row["kind"],
        state=JobState(row["state"]),
        tenant=tenant_name(row["tenant"]),
        owner=row["owner"],
    )
