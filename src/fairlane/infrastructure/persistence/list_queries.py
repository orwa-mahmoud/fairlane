"""Lists jobs a page at a time, and counts them, in portable SQL."""

import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import ClassVar, Final

from fairlane.domain.jobs.activity import PERIOD, PERIODS, Activity
from fairlane.domain.jobs.entities import ALL, All, Job, JobState
from fairlane.domain.jobs.ports import (
    JOBS_ORDERED,
    JOBS_SEARCHED_AT_ONCE,
    JobPage,
    JobQuery,
    JobSort,
    PageQuery,
)
from fairlane.infrastructure.persistence.schema import from_micros, to_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    acting_for,
    for_tenant,
    micros,
    only,
)
from fairlane.infrastructure.persistence.stored_jobs import stored_job

SEARCH_SECONDS: Final = 0.5
"""How long one numbered page looks for jobs that no index finds. A page counts and orders the
queue, so it may spend longer than one interactive list request."""
PLACES_AT_ONCE: Final = 16
"""How many places of the queue one statement looks at to find a time."""
CLOCK_STEP_SECONDS: Final = 60.0
"""How far the database's clock may have been set back while jobs were submitted."""

_UNION: Final = " UNION ALL "
_DOWN: Final = "DESC"
_UP: Final = "ASC"

_ORDER: Final[Mapping[JobSort, tuple[str, str]]] = {
    JobSort.STATE: (
        "",
        "".join(
            (
                "CASE j.state",
                *(f" WHEN '{state}' THEN {place}" for place, state in enumerate(JobState)),
                " END",
            )
        ),
    ),
    JobSort.KIND: ("", "j.kind"),
    JobSort.TENANT: ("CASE WHEN j.tenant = '' THEN 1 ELSE 0 END, ", "j.tenant"),
    JobSort.OWNER: ("CASE WHEN j.owner IS NULL THEN 1 ELSE 0 END, ", "j.owner"),
    JobSort.ATTEMPTS: ("", "j.attempts"),
    JobSort.TIME: (
        "",
        "CASE WHEN j.state = 'running' THEN COALESCE(j.started_at, j.due_at)"
        " ELSE COALESCE(j.finished_at, j.due_at) END",
    ),
}
"""What an order compares, and before it what puts jobs without a name last."""


def _numbered(queries: Sequence[str]) -> str:
    """Ask several questions at once. The place of each one is in its rows."""
    return _UNION.join(
        "".join(("SELECT ", str(place), " AS place, ", query))
        for place, query in enumerate(queries)
    )


def _in(state: JobState) -> str:
    """Compare a state by its name in the statement, not as a value.

    A database keeps one plan for all values, and that plan cannot know which states are rare.
    To find the few jobs of one it would then pass every other job.
    """
    return f" WHERE state = '{state}'"


class ListQueries(SqlBase):
    """Reads many jobs without passing all the others on the way."""

    newest_jobs_hint: ClassVar[str] = ""
    """Follows the table name when the newest jobs of all tenants are read, if a database would
    otherwise pass every other job on the way."""
    owned_jobs_hint: ClassVar[str] = ""
    """The same for the newest jobs of one owner in all tenants."""
    paged: ClassVar[str] = " LIMIT ?, ?"
    """Leaves out some rows of an ordered statement, and then takes some."""

    async def _as_jobs(self, session: Session, rows: Sequence[Row]) -> list[Job]:
        """Turn rows into jobs. The clock matters only for a job that a worker holds."""
        held = any(row["lease_expires_at"] is not None for row in rows)
        now = await self._now(session) if held else 0
        return [stored_job(row, now=now) for row in rows]

    async def jobs(self, query: JobQuery) -> Sequence[Job]:
        """Read each wanted state through its index, then keep the newest of all of them."""

        async def work(session: Session) -> list[Job]:
            after, before = query.after, query.before
            if (query.since and after is None) or (query.until and before is None):
                first, end = await self._span(session, query.since, query.until)
                after = first if after is None else after
                before = end if before is None else before
            every_state, values = self._each_state(
                query, "*", after=after, before=before, limit=query.limit
            )
            rows = await session.rows(every_state, *values)
            newest = sorted(rows, key=lambda row: row["sequence"], reverse=True)
            return await self._as_jobs(session, newest[: query.limit])

        with acting_for(query.tenant):
            return await self._look(work)

    @for_tenant
    async def span(
        self, since: datetime | None, until: datetime | None, *, tenant: str | All | None
    ) -> tuple[int, int]:
        """Return the places in the queue between which the jobs of a time are."""
        return await self._look(lambda session: self._span(session, since, until))

    async def page(self, wanted: PageQuery) -> JobPage:
        with acting_for(wanted.jobs.tenant):
            return await self._page(wanted)

    async def _page(self, wanted: PageQuery) -> JobPage:
        query = wanted.jobs
        after, before = await self.span(query.since, query.until, tenant=query.tenant)
        reached = None
        if query.job_id is None and query.without_index:
            found, after, before, reached = await self._search(wanted, after, before)
        else:
            found = await self._count(query, after, before)
        skipped = (wanted.page - 1) * query.limit
        jobs: Sequence[Job] = ()
        if skipped < min(found, JOBS_ORDERED):
            jobs = await self._ordered(wanted, after, before, skipped)
        return JobPage(
            jobs=jobs,
            total=min(found, JOBS_ORDERED),
            more=found > JOBS_ORDERED,
            searched_to=reached,
        )

    async def _ordered(
        self, wanted: PageQuery, after: int, before: int, skipped: int
    ) -> Sequence[Job]:
        count = min(wanted.jobs.limit, JOBS_ORDERED - skipped)
        ordered, values = self._in_order(wanted, after, before, skipped + count)

        async def work(session: Session) -> list[Job]:
            listed = await session.rows(ordered + self.paged, *values, skipped, count)
            if not listed:
                return []
            places = [row["sequence"] for row in listed]
            rows = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE sequence IN (?)", tuple(places)
            )
            # A job that was deleted in between is left out.
            found = {row["sequence"]: row for row in rows}
            return await self._as_jobs(
                session, [found[place] for place in places if place in found]
            )

        return await self._look(work)

    def _in_order(
        self, wanted: PageQuery, after: int, before: int, needed: int
    ) -> tuple[str, list[object]]:
        """Return a statement for the sequence numbers of a list in its order, and its values."""
        direction = _DOWN if wanted.descending else _UP
        if wanted.sort is JobSort.SUBMITTED:
            every_state, values = self._each_state(
                wanted.jobs,
                "sequence",
                after=after,
                before=before,
                limit=needed,
                direction=direction,
            )
            parts = ["SELECT sequence FROM (", every_state, ") found ORDER BY sequence ", direction]
            return "".join(parts), values
        every_state, values = self._each_state(
            wanted.jobs, "sequence", after=after, before=before, limit=JOBS_ORDERED
        )
        nameless_last, compared = _ORDER[wanted.sort]
        parts = [
            "SELECT j.sequence AS sequence FROM fairlane_jobs j JOIN (SELECT sequence FROM (",
            every_state,
            ") each_state ORDER BY sequence DESC LIMIT ?) found ON found.sequence = j.sequence",
            " ORDER BY ",
            nameless_last,
            compared,
            " ",
            direction,
            ", j.sequence DESC",
        ]
        return "".join(parts), [*values, JOBS_ORDERED]

    async def _search(
        self, wanted: PageQuery, after: int, before: int
    ) -> tuple[int, int, int, datetime | None]:
        """Count jobs that no index finds, from the end of the queue where the order begins.

        The queue is searched in steps, so that a rare kind among millions of jobs neither keeps
        the user waiting nor the database busy for long. Returns how many were found, the part of
        the queue that was searched, and the time that it reaches to unless that is all.
        """
        ends_at, found = time.monotonic() + SEARCH_SECONDS, 0
        newest_first = wanted.descending or wanted.sort is not JobSort.SUBMITTED
        # Both places are outside the part that is left to search.
        low, high = after, before
        while high - low > 1:
            if newest_first:
                place = max(low, high - 1 - JOBS_SEARCHED_AT_ONCE)
                found += await self._count(wanted.jobs, place, high)
                high = place + 1
            else:
                place = min(high, low + 1 + JOBS_SEARCHED_AT_ONCE)
                found += await self._count(wanted.jobs, low, place)
                low = place - 1
            if found > JOBS_ORDERED or time.monotonic() >= ends_at:
                break
        reached = None
        if high - low > 1 and found <= JOBS_ORDERED:
            reached = await self._goes_on_at(
                high if newest_first else low, newest_first=newest_first
            )
        if newest_first:
            return found, high - 1, before, reached
        return found, after, low + 1, reached

    async def _goes_on_at(self, place: int, *, newest_first: bool) -> datetime | None:
        """Return the time from which the rest of the queue can be searched.

        Jobs that were submitted together have one time, so some may be looked at once more.
        """
        next_job = (
            "SELECT created_at FROM fairlane_jobs WHERE sequence < ? ORDER BY sequence DESC LIMIT ?"
            if newest_first
            else "SELECT created_at FROM fairlane_jobs WHERE sequence > ? ORDER BY sequence LIMIT ?"
        )
        rows = await self._look(lambda session: session.rows(next_job, place, 1))
        if not rows:
            return None
        # A list ends before the time that is its limit.
        return from_micros(rows[0]["created_at"] + (1 if newest_first else 0))

    async def _count(self, query: JobQuery, after: int, before: int) -> int:
        """Count the jobs of a query, up to one more than can be ordered."""
        every_state, values = self._each_state(
            query, "sequence", after=after, before=before, limit=JOBS_ORDERED + 1
        )
        statement = "".join(("SELECT COUNT(*) AS jobs FROM (", every_state, ") found"))
        rows = await self._look(lambda session: session.rows(statement, *values))
        found: int = rows[0]["jobs"]
        return found

    def _begins_with(self, column: str, text: str) -> tuple[str, str]:
        """Return the condition that a column begins with exactly this text, and its value."""
        pattern = "".join(f"!{sign}" if sign in "!%_[" else sign for sign in text)
        return f"{column} LIKE ? ESCAPE '!'", pattern + "%"

    def _each_state(
        self,
        query: JobQuery,
        columns: str,
        *,
        after: int | None,
        before: int | None,
        limit: int,
        direction: str = _DOWN,
    ) -> tuple[str, list[object]]:
        """Return a statement that reads the first jobs of every wanted state, and its values."""
        condition, chosen = only(
            tenant=query.tenant,
            owner=query.owner,
            kind=query.kind,
            id=query.job_id,
            error_code=query.error_code,
        )
        if query.error is not None:
            begins, wanted = self._begins_with("error", query.error)
            condition += f" AND {begins}"
            chosen.append(wanted)
        submitted, moments = _submitted(query.since, query.until)
        bounds = "".join(
            (
                "" if before is None else " AND sequence < ?",
                "" if after is None else " AND sequence > ?",
                submitted,
            )
        )
        limits = [*(place for place in (before, after) if place is not None), *moments]
        hint = ""
        if query.tenant is ALL and query.job_id is None:
            if query.owner is not None:
                hint = self.owned_jobs_hint
            elif query.kind is None or after is not None:
                hint = self.newest_jobs_hint
        states = query.states or tuple(JobState)
        each_state = [
            "".join(
                (
                    "SELECT ",
                    columns,
                    " FROM (SELECT ",
                    columns,
                    " FROM fairlane_jobs",
                    hint,
                    _in(state),
                    bounds,
                    condition,
                    " ORDER BY sequence ",
                    direction,
                    " LIMIT ?) bounded",
                )
            )
            for state in states
        ]
        return _UNION.join(each_state), [*limits, *chosen, limit] * len(states)

    async def _span(
        self, session: Session, since: datetime | None, until: datetime | None
    ) -> tuple[int, int]:
        """Find a time in the queue without an index of times, which every job would pay for.

        Jobs are numbered in the order of their submission. The clock can be set back, so the
        places leave some room, and every query compares the times as well.
        """
        rows = await session.rows(
            "SELECT (SELECT MIN(sequence) FROM fairlane_jobs) AS first,"
            " (SELECT MAX(sequence) FROM fairlane_jobs) AS last"
        )
        if rows[0]["last"] is None:
            return 0, 1
        low, high = rows[0]["first"] - 1, rows[0]["last"] + 1
        room = micros(CLOCK_STEP_SECONDS)
        after, before = low, high
        if since is not None:
            after, _ = await self._place(session, to_micros(since) - room, low, high)
        if until is not None:
            _, before = await self._place(session, to_micros(until) + room, low, high)
        return after, before

    async def _place(self, session: Session, moment: int, low: int, high: int) -> tuple[int, int]:
        """Return two places: jobs up to the first are older than a time, from the second newer."""
        one = (
            "created_at, sequence FROM (SELECT created_at, sequence FROM fairlane_jobs"
            " WHERE sequence >= ? ORDER BY sequence LIMIT ?) next_job"
        )
        while high - low > 1:
            step = (high - low) // (PLACES_AT_ONCE + 1) or 1
            places = [
                low + step * (number + 1) for number in range(min(PLACES_AT_ONCE, high - low - 1))
            ]
            values = [value for place in places for value in (place, 1)]
            rows = await session.rows(_numbered([one] * len(places)), *values)
            created = {row["place"]: row for row in rows}
            for number, place in enumerate(places):
                job = created.get(number)
                if job is None or job["created_at"] >= moment:
                    high = place
                    break
                low = max(low, job["sequence"])
        return low, high

    @for_tenant
    async def counts(
        self,
        *,
        tenant: str | All | None,
        owner: str | None,
        since: datetime | None = None,
        until: datetime | None = None,
        stop_at: int | None,
    ) -> Mapping[JobState, int]:
        condition, chosen = only(tenant=tenant, owner=owner)
        hint = self.owned_jobs_hint if tenant is ALL and owner is not None else ""
        states = tuple(JobState)

        async def work(session: Session) -> list[Row]:
            bounds, limits = "", []
            if since is not None or until is not None:
                after, before = await self._span(session, since, until)
                submitted, moments = _submitted(since, until)
                bounds = f" AND sequence > ? AND sequence < ?{submitted}"
                limits = [after, before, *moments]
            limit = "" if stop_at is None else " ORDER BY sequence LIMIT ?"
            counts: list[str] = []
            values: list[object] = []
            for state in states:
                found = ("SELECT sequence FROM fairlane_jobs", hint, _in(state), bounds)
                counts.append(
                    "".join(("COUNT(*) AS jobs FROM (", *found, condition, limit, ") found"))
                )
                values += [*limits, *chosen, *(() if stop_at is None else (stop_at,))]
            return await session.rows(_numbered(counts), *values)

        return {states[row["place"]]: row["jobs"] for row in await self._look(work)}

    @for_tenant
    async def activity(
        self, *, tenant: str | All | None, owner: str | None, stop_at: int
    ) -> Sequence[Activity]:
        condition, chosen = only(tenant=tenant, owner=owner)
        length = PERIOD // timedelta(microseconds=1)
        states = (JobState.SUCCEEDED, JobState.FAILED)
        count_each = [
            "".join(
                (
                    "COUNT(*) AS jobs FROM (SELECT finished_at FROM fairlane_jobs",
                    _in(state),
                    " AND finished_at >= ? AND finished_at < ?",
                    condition,
                    " ORDER BY finished_at LIMIT ?) ended",
                )
            )
            for state in states
        ]
        counts = _numbered(count_each * PERIODS)

        async def count(session: Session) -> tuple[int, list[Row]]:
            # Whole periods, so that a number stays the same until its period is over.
            end = (await self._now(session) // length + 1) * length
            first = end - PERIODS * length
            values: list[object] = []
            for period in range(PERIODS):
                start = first + period * length
                values += [start, start + length, *chosen, stop_at] * len(states)
            return first, await session.rows(counts, *values)

        first, rows = await self._look(count)
        found = {row["place"]: row["jobs"] for row in rows}
        return [
            Activity(
                starts_at=from_micros(first + period * length),
                succeeded=found[2 * period],
                failed=found[2 * period + 1],
            )
            for period in range(PERIODS)
        ]


def _submitted(since: datetime | None, until: datetime | None) -> tuple[str, list[int]]:
    """Return the conditions for the time of submission, and their values."""
    condition, moments = "", []
    if since is not None:
        condition += " AND created_at >= ?"
        moments.append(to_micros(since))
    if until is not None:
        condition += " AND created_at < ?"
        moments.append(to_micros(until))
    return condition, moments
