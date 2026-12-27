"""Finds changed jobs in portable SQL, without writing anything for it.

New jobs and history entries are the rows with the largest numbers. A start, progress and the loss
of a worker leave no entry, so the running jobs are compared with those of the last look. So are the
jobs that are due soon, because one that starts to wait leaves no entry either.
"""

import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from itertools import batched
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
"""Far longer than the time between two looks, so a watched job is seen when it becomes due."""
DUE_SOON: Final = 500
"""Delayed jobs one look watches, and jobs one look catches up after a full watch."""
_DELAYED: Final = ("scheduled", "retrying")
_CATCH_UP: Final = ("scheduled", "retrying", "waiting")

_FIELDS: Final = "j.id, j.kind, j.state, j.tenant, j.owner"
_SELECT_FIELDS: Final = "".join(("SELECT ", _FIELDS))
_CATCH_UP_FIELDS: Final = "".join(("SELECT ", _FIELDS, ", j.due_at, j.sequence"))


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
        self._running: dict[str, tuple[int, str | None, bool]] = {}
        self._due_soon: set[str] = set()
        self._watched_until: int | None = None
        """Jobs that are due later than this were in no look at what is due soon."""
        self._after: tuple[int, int] | None = None
        """The last delayed or waiting job a full watch or a catch-up has reached."""
        self._from_due: int | None = None
        """When set, the last watch saw every delayed job, and later due times were not watched."""

    async def find(self) -> Sequence[JobChange]:
        jobs, history = self._jobs.place, self._history.place
        running, due_soon = self._running, self._due_soon
        watched_until, after, from_due = self._watched_until, self._after, self._from_due
        try:
            return await self._find()
        except BaseException:
            # What was read is not told, so the next call has to read it again.
            self._jobs.place, self._history.place = jobs, history
            self._running, self._due_soon = running, due_soon
            self._watched_until, self._after, self._from_due = watched_until, after, from_due
            raise

    async def _find(self) -> Sequence[JobChange]:
        async with self._read() as session:
            if not self._started:
                await self._jobs.start(session)
                await self._history.start(session)
            now = await self._now(session)
            # Each read sees the jobs later than the one before, so the last one is right.
            rows = [
                *await self._jobs.newer(session),
                *await self._history.newer(session),
                *await self._running_otherwise(session, now),
                *await self._became_ready(session, now),
            ]
        if not self._started:
            self._started = True
            return ()
        return tuple({row["id"]: _change(row) for row in rows}.values())

    async def _running_otherwise(self, session: Session, now: int) -> list[Row]:
        """Find jobs that started, made progress or lost their worker."""
        rows = await session.rows(
            "".join(
                (
                    _SELECT_FIELDS,
                    ", j.generation, j.progress, j.lease_expires_at"
                    " FROM fairlane_jobs j WHERE j.state = 'running'",
                )
            )
        )
        before = self._running
        self._running = {
            row["id"]: (row["generation"], row["progress"], row["lease_expires_at"] <= now)
            for row in rows
        }
        return [row for row in rows if before.get(row["id"]) != self._running[row["id"]]]

    async def _became_ready(self, session: Session, now: int) -> list[Row]:
        caught = await self._catch_up(session, now)
        catching = self._after is not None or self._from_due is not None
        horizon = now + micros(DUE_SOON_SECONDS)
        soon = await session.rows(
            "SELECT id, due_at, sequence FROM fairlane_jobs"
            " WHERE state IN ('scheduled', 'retrying')"
            " AND due_at <= ? ORDER BY due_at, sequence LIMIT ?",
            horizon,
            DUE_SOON,
        )
        soon_ids = {row["id"] for row in soon}
        caught_delayed = {row["id"] for row in caught if row["state"] in _DELAYED}
        before = self._due_soon
        left = before - soon_ids - caught_delayed
        still: set[str] = set()
        changed: list[Row] = []
        if left:
            for row in await self._rows_of(session, tuple(left)):
                if row["state"] in _DELAYED:
                    still.add(row["id"])
                else:
                    changed.append(row)
        self._due_soon = soon_ids | caught_delayed | still
        started = [
            row for row in caught if row["state"] not in _DELAYED and row["id"] not in before
        ]
        self._remember_watch(soon, caught, catching, horizon)
        return [*changed, *started]

    async def _catch_up(self, session: Session, now: int) -> list[Row]:
        """Find the next jobs the last look could not watch, without reading every delayed job."""
        if self._watched_until is None:
            return []
        if self._after is None and self._from_due is None and now > self._watched_until:
            self._from_due = self._watched_until
        if self._after is None and self._from_due is None:
            return []
        horizon = max(self._watched_until, now)
        source = "".join((_CATCH_UP_FIELDS, " FROM fairlane_jobs j WHERE j.state IN (?)"))
        if self._after is not None:
            due_at, sequence = self._after
            return await session.rows(
                "".join(
                    (
                        source,
                        " AND j.due_at <= ?"
                        " AND (j.due_at > ? OR (j.due_at = ? AND j.sequence > ?))"
                        " ORDER BY j.due_at, j.sequence LIMIT ?",
                    )
                ),
                _CATCH_UP,
                horizon,
                due_at,
                due_at,
                sequence,
                DUE_SOON,
            )
        return await session.rows(
            "".join(
                (
                    source,
                    " AND j.due_at > ? AND j.due_at <= ? ORDER BY j.due_at, j.sequence LIMIT ?",
                )
            ),
            _CATCH_UP,
            self._from_due,
            horizon,
            DUE_SOON,
        )

    def _remember_watch(
        self,
        soon: Sequence[Row],
        caught: Sequence[Row],
        catching: bool,
        horizon: int,
    ) -> None:
        if catching:
            if caught:
                last = caught[-1]
                self._after = (last["due_at"], last["sequence"])
                self._from_due = None
            if len(caught) < DUE_SOON:
                self._after = None
                self._from_due = None
        self._watched_until = horizon
        if self._after is None and self._from_due is None and len(soon) == DUE_SOON:
            last = soon[-1]
            self._after = (last["due_at"], last["sequence"])

    async def _rows_of(self, session: Session, job_ids: Sequence[str]) -> list[Row]:
        rows: list[Row] = []
        for group in batched(job_ids, DUE_SOON):
            rows += await session.rows(
                "".join((_SELECT_FIELDS, " FROM fairlane_jobs j WHERE j.id IN (?)")),
                tuple(group),
            )
        return rows


@dataclass(frozen=True, slots=True, kw_only=True)
class _Place:
    """How far a table was read."""

    last: int
    missing: dict[int, float]
    """Numbers that were skipped, and until when they are looked for."""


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
        self.place = _Place(last=0, missing={})

    async def start(self, session: Session) -> None:
        """Begin a little before the end, to know which numbers are missing already."""
        newest = (await session.rows(self._newest))[0]["newest"] or 0
        self.place = _Place(last=max(0, newest - NUMBERS_WATCHED), missing={})

    async def newer(self, session: Session) -> list[Row]:
        found: list[Row] = []
        if self.place.missing:
            found += await session.rows(self._again, tuple(self.place.missing))
            self._forget(row["number"] for row in found)
        while True:
            rows = await session.rows(self._after, self.place.last, ROWS_PER_READ)
            found += rows
            if rows:
                self._advance([row["number"] for row in rows])
            if len(rows) < ROWS_PER_READ:
                return found

    def _forget(self, appeared: Iterable[int]) -> None:
        now, found = time.monotonic(), set(appeared)
        missing = {
            number: until
            for number, until in self.place.missing.items()
            if until > now and number not in found
        }
        self.place = _Place(last=self.place.last, missing=missing)

    def _advance(self, numbers: Sequence[int]) -> None:
        newest = numbers[-1]
        # A server that restarts may skip thousands of numbers that nobody will ever use.
        watched = ROWS_PER_READ + NUMBERS_WATCHED
        expected = range(max(self.place.last + 1, newest - watched), newest)
        until = time.monotonic() + MISSING_SECONDS
        missing = self.place.missing | dict.fromkeys(
            sorted(set(expected).difference(numbers)), until
        )
        self.place = _Place(last=newest, missing=dict([*missing.items()][-NUMBERS_WATCHED:]))


def _change(row: Row) -> JobChange:
    return JobChange(
        job_id=row["id"],
        kind=row["kind"],
        state=JobState(row["state"]),
        tenant=tenant_name(row["tenant"]),
        owner=row["owner"],
    )
