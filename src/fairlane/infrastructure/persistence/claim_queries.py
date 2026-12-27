"""Finds the jobs that a worker may start, and gives them to it, in portable SQL.

A look at the queue takes no lock and may be out of date a moment later. A claim therefore checks
each chosen job again once it has locked it.
"""

from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from time import monotonic
from typing import ClassVar, Final, NamedTuple

from fairlane.domain.jobs.entities import Job, JobState, Lease
from fairlane.domain.jobs.ports import ReadyWork, WorkFilter
from fairlane.domain.scheduling.limits import TenantLimits
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.tenants import Scope, TenantRule
from fairlane.errors import DuplicateRowError, StoreBusyError
from fairlane.infrastructure.persistence.candidate_queries import CandidateQueries, passed_over
from fairlane.infrastructure.persistence.locking import (
    claimable_jobs,
    due_jobs,
    limited_tenants,
    waiting_tenants,
)
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    demand,
    for_tenant,
    instant,
    micros,
    padded,
    repeated,
    tenant_name,
    tenant_value,
)
from fairlane.infrastructure.persistence.stored_jobs import stored_job

_LIMITED_TENANTS: Final = limited_tenants()

TENANTS_PER_ROUND: Final = 50
"""Tenants considered per lane and round, longest without a start first."""
DUE_PER_ROUND: Final = 500
"""Delayed jobs made ready per round."""
_FIRST_DUE: Final = (
    "SELECT * FROM (SELECT due_at, sequence FROM fairlane_jobs WHERE state = 'scheduled'"
    " AND due_at <= ? ORDER BY due_at, sequence LIMIT ?) bounded"
    " UNION ALL "
    "SELECT * FROM (SELECT due_at, sequence FROM fairlane_jobs WHERE state = 'retrying'"
    " AND due_at <= ? ORDER BY due_at, sequence LIMIT ?) bounded"
)
LOCKED_PAUSE_SECONDS: Final = 0.1
"""The wait before looking again at delayed jobs that another transaction had locked."""
PASS_OVER_SECONDS: Final = 60.0
"""How long claims pass over locked tenants after one of them waited for a lock in vain.

A worker that froze or lost its network in the middle of a claim may hold its tenants for hours.
"""
STARTED: Final = (
    "state = 'running', attempts = attempts + 1, generation = generation + 1,"
    " active_key = ordering_key, lease_owner = {owner}, lease_expires_at = {expires_at},"
    " started_at = {now}, progress = NULL"
)
"""What a claim changes in a waiting job: its owner, the end of its lease and its start."""
_RUNNING: Final = (
    "SELECT tenant, lane, COUNT(*) AS jobs, SUM(cpu_millicores) AS cpu_millicores,"
    " SUM(memory_mib) AS memory_mib"
)
"""What the running jobs of each tenant and lane count. ``_running_in`` reads the rows."""
_RUNNING_OF_TENANTS: Final = "".join(
    (_RUNNING, " FROM fairlane_jobs WHERE state = 'running' AND tenant IN (?)")
)
_BY_SCOPE: Final = " GROUP BY tenant, lane"
_NOT_OVER: Final = " AND NOT (lease_owner = ? AND id IN (?))"


class ClaimQueries(CandidateQueries):
    """Reads the queue for a worker and claims the jobs that it chose."""

    claimable_jobs: ClassVar[str] = claimable_jobs()
    """Finds jobs to claim. Databases with row locks skip a job another worker is claiming."""
    due_jobs: ClassVar[str] = due_jobs()
    limited_tenants: ClassVar[str] = _LIMITED_TENANTS
    free_tenants: ClassVar[str] = _LIMITED_TENANTS
    """The same, but databases with row locks leave out what another transaction holds."""
    waiting_tenants: ClassVar[str] = waiting_tenants()
    _only_free_until = 0.0
    """Until this monotonic time, claims leave out tenants that another transaction holds."""

    async def ready(self, work: WorkFilter, *, room: int = 1) -> ReadyWork:
        async with self._read_queue() as session:
            now, running, next_due = await self._overview(session)
            if next_due is None or next_due > now:
                found = await self._waiting(session, work, room)
                return _view(now, found, running, next_due)
            due = await self._first_due(session, now)
        made = await self._make_ready(due, now) if due else 0
        async with self._read_queue() as session:
            _, running, next_due = await self._overview(session)
            if made < len(due) and next_due is not None and next_due <= now:
                next_due = now + micros(LOCKED_PAUSE_SECONDS)
            found = await self._waiting(session, work, room)
            return _view(now, found, running, next_due)

    async def _make_ready(self, sequences: Sequence[int], now: int) -> int:
        """Let delayed jobs wait for a worker, and return how many of them do so now."""

        async def work(session: Session) -> int:
            rows = await session.rows(self.due_jobs, tuple(sequences), now)
            if rows:
                await session.run(
                    "UPDATE fairlane_jobs SET state = 'waiting' WHERE sequence IN (?)",
                    tuple(sorted(row["sequence"] for row in rows)),
                )
            return len(rows)

        return await self._transact(work)

    async def _first_due(self, session: Session, now: int) -> list[int]:
        """Find the delayed jobs that have been due for longest.

        Each state is read in the order of its index. Read together, the database would sort all
        jobs that are due, in every round.
        """
        rows = await session.rows(_FIRST_DUE, now, DUE_PER_ROUND, now, DUE_PER_ROUND)
        oldest = sorted((row["due_at"], row["sequence"]) for row in rows)[:DUE_PER_ROUND]
        return sorted(sequence for _, sequence in oldest)

    async def _waiting(self, session: Session, work: WorkFilter, room: int) -> "_Found":
        if not work.by_tenant:
            candidates, cut = await self._first_in(session, work, room)
            return _Found(candidates, {}, cut)
        tenants = await self._waiting_tenants(session, work)
        last_started = {
            _scope(row): from_micros(row["last_started_at"])
            for row in tenants
            if row["last_started_at"]
        }
        candidates, read_out = await self._candidates(session, work, tenants, room)
        cut = max(Counter(row["lane"] for row in tenants).values(), default=0) >= TENANTS_PER_ROUND
        return _Found(candidates, last_started, cut, read_out)

    async def _waiting_tenants(self, session: Session, work: WorkFilter) -> list[Row]:
        tenants = []
        for lane in work.lanes:
            tenants += await self._longest_without_a_start(session, lane, passed_over(work, lane))
        return tenants

    async def _longest_without_a_start(
        self, session: Session, lane: str, passed_over: Collection[str]
    ) -> list[Row]:
        most = TENANTS_PER_ROUND + len(passed_over)
        rows = await session.rows(self.waiting_tenants, lane, most)
        return [row for row in rows if row["tenant"] not in passed_over][:TENANTS_PER_ROUND]

    async def _overview(
        self, session: Session
    ) -> tuple[int, Mapping[Scope, Resources], int | None]:
        """Read the time, what each tenant runs and when the next delayed job is due."""
        time, value = self._time()
        statement = "".join(
            (
                _RUNNING,
                ", NULL AS due_at, NULL AS now FROM fairlane_jobs WHERE state = 'running'",
                _BY_SCOPE,
                " UNION ALL SELECT NULL, NULL, 0, 0, 0, MIN(due_at), ",
                time,
                " FROM fairlane_jobs WHERE state = 'scheduled'"
                " UNION ALL SELECT NULL, NULL, 0, 0, 0, MIN(due_at), NULL"
                " FROM fairlane_jobs WHERE state = 'retrying'",
            )
        )
        rows = await session.rows(statement, *value)
        now = next(row["now"] for row in rows if row["now"] is not None)
        due = [row["due_at"] for row in rows if row["due_at"] is not None]
        running = _running_in([row for row in rows if row["jobs"]])
        return now, running, min(due, default=None)

    async def claim(
        self,
        job_ids: Sequence[str],
        *,
        owner: str,
        lease_seconds: float,
        rules: Mapping[str | None, TenantRule] | None = None,
        sizes: Mapping[str, Resources] | None = None,
        ended: Collection[str] = (),
    ) -> Mapping[str, Job]:
        sizes = sizes or {}
        only_free = monotonic() < self._only_free_until
        step_by_step = bool(rules or sizes or only_free)

        async def work(session: Session) -> dict[str, Job]:
            if not step_by_step:
                rows = await self._start_waiting(session, job_ids, owner, lease_seconds)
                return _started(rows, owner, lease_seconds)
            found = await self._waiting_jobs(session, job_ids)
            by_id = {row["id"]: row for row in found}
            chosen = [_sized(by_id[job_id], sizes) for job_id in job_ids if job_id in by_id]
            if only_free:
                chosen = await self._of_free_tenants(session, chosen)
            if rules:
                over = _Over(owner, tuple(ended))
                chosen = await self._within_limits(session, chosen, rules, over)
            await self._mark_started(session, chosen, owner, lease_seconds)
            await _keep_sizes(session, [row for row in chosen if row["id"] in sizes])
            return _started(chosen, owner, lease_seconds)

        if not job_ids:
            return {}
        try:
            return await repeated(self._write if step_by_step else self._write_once, work)
        except StoreBusyError:
            self._only_free_until = monotonic() + PASS_OVER_SECONDS
            raise
        except DuplicateRowError:
            # The unique active key refuses a second running job of one ordering key.
            if len(job_ids) == 1:
                return {}
        started: dict[str, Job] = {}
        for job_id in job_ids:
            started |= await self.claim(
                [job_id],
                owner=owner,
                lease_seconds=lease_seconds,
                rules=rules,
                sizes=sizes,
                ended=ended,
            )
        return started

    async def _waiting_jobs(self, session: Session, job_ids: Sequence[str]) -> list[Row]:
        """Lock those of the jobs whose turn it is, and return them with the time."""
        time, value = self._time()
        return await session.rows(self.claimable_jobs.format(time=time), *value, padded(job_ids))

    async def _of_free_tenants(self, session: Session, chosen: Sequence[Row]) -> list[Row]:
        """Lock the tenants of the jobs, and leave out those that another transaction holds.

        All lanes of a tenant have to be free, because its limits are about all of them together.
        """
        tenants = tuple(sorted({row["tenant"] for row in chosen}))
        if not tenants:
            return []
        known = await session.rows(limited_tenants(), tenants)
        free = await session.rows(self.free_tenants, tenants)
        held = {_scope(row) for row in known} - {_scope(row) for row in free}
        held_tenants = {tenant for tenant, _ in held}
        return [row for row in chosen if tenant_name(row["tenant"]) not in held_tenants]

    async def _within_limits(
        self,
        session: Session,
        chosen: Sequence[Row],
        rules: Mapping[str | None, TenantRule],
        over: "_Over",
    ) -> list[Row]:
        """Keep the first jobs of each tenant that its limits have room for.

        Jobs whose work is ``over`` do not count, though the database still has them as running.
        """
        tenants = tuple(sorted({r["tenant"] for r in chosen if tenant_name(r["tenant"]) in rules}))
        if not tenants:
            return list(chosen)
        await session.rows(self.limited_tenants, tenants)
        over_or_none = (_NOT_OVER, *over) if over.job_ids else ("",)
        statement = "".join((_RUNNING_OF_TENANTS, over_or_none[0], _BY_SCOPE))
        running = await session.rows(statement, tenants, *over_or_none[1:])
        limits = TenantLimits(rules, _running_in(running))
        kept = []
        for row in chosen:
            job = *_scope(row), demand(row)
            if limits.wait(*job) is None:
                limits.take(*job)
                kept.append(row)
        return kept

    async def _start_waiting(
        self, session: Session, job_ids: Sequence[str], owner: str, lease_seconds: float
    ) -> list[Row]:
        """Start those of the jobs whose turn it is, and return them as they waited."""
        chosen = await self._waiting_jobs(session, job_ids)
        await self._mark_started(session, chosen, owner, lease_seconds)
        return chosen

    async def _mark_started(
        self, session: Session, chosen: Sequence[Row], owner: str, lease_seconds: float
    ) -> None:
        """Give locked jobs that still wait to a worker."""
        if not chosen:
            return
        now = chosen[0]["now"]
        # In one order, because each row stays locked until the end.
        scopes = sorted({(row["tenant"], row["lane"]) for row in chosen})
        await session.run_each(
            "UPDATE fairlane_tenants SET last_started_at = ? WHERE tenant = ? AND lane = ?",
            [(now, *scope) for scope in scopes],
        )
        # The jobs are locked, so they still wait.
        await self._update_jobs(
            session,
            STARTED.format(owner="?", expires_at="?", now="?"),
            (owner, now + micros(lease_seconds), now),
            [row["id"] for row in chosen],
        )

    async def _update_jobs(
        self,
        session: Session,
        changes: str,
        values: tuple[object, ...],
        job_ids: Sequence[str],
    ) -> None:
        """Make the same changes to jobs that are locked already."""
        statement = "".join(("UPDATE fairlane_jobs SET ", changes, " WHERE id IN (?)"))
        await session.run(statement, *values, padded(job_ids))

    @for_tenant
    async def running_of(self, tenant: str | None) -> Mapping[str, Resources]:
        statement = "".join((_RUNNING_OF_TENANTS, _BY_SCOPE))
        async with self._read() as session:
            rows = await session.rows(statement, (tenant_value(tenant),))
        return {lane: held for (_, lane), held in _running_in(rows).items()}


class _Over(NamedTuple):
    """Jobs of one worker whose work has ended while their outcome is being stored."""

    owner: str
    job_ids: tuple[str, ...]


def _scope(row: Row) -> Scope:
    return tenant_name(row["tenant"]), row["lane"]


def _running_in(rows: Sequence[Row]) -> dict[Scope, Resources]:
    """Read what running jobs count. A sum is not a plain integer on every database."""
    return {
        _scope(row): Resources(
            cpu_millicores=int(row["cpu_millicores"]),
            memory_mib=int(row["memory_mib"]),
            tasks=row["jobs"],
        )
        for row in rows
    }


async def _keep_sizes(session: Session, rows: Sequence[Row]) -> None:
    """Store the CPU and memory that the jobs of these rows were claimed with."""
    await session.run_each(
        "UPDATE fairlane_jobs SET cpu_millicores = ?, memory_mib = ? WHERE id = ?",
        [(row["cpu_millicores"], row["memory_mib"], row["id"]) for row in rows],
    )


def _sized(row: Row, sizes: Mapping[str, Resources]) -> Row:
    """Give a job the CPU and memory that the worker which starts it knows for it."""
    size = sizes.get(row["id"])
    if size is None:
        return row
    return dict(row) | {"cpu_millicores": size.cpu_millicores, "memory_mib": size.memory_mib}


class _Found(NamedTuple):
    """What one look finds among the waiting jobs."""

    candidates: Sequence[Candidate]
    last_started: Mapping[Scope, datetime]
    """Since when their tenants have gone without a start."""
    cut: bool
    """Whether there may be tenants that were not looked at."""
    read_out: Collection[Scope] = ()
    """The tenants and lanes that have no more jobs than were read."""


def _view(
    now: int, found: _Found, running: Mapping[Scope, Resources], next_due: int | None
) -> ReadyWork:
    return ReadyWork(
        now=from_micros(now),
        candidates=found.candidates,
        running=running,
        last_started=found.last_started,
        next_due_at=instant(next_due),
        cut=found.cut,
        read_out=found.read_out,
    )


def _started(rows: Sequence[Row], owner: str, lease_seconds: float) -> dict[str, Job]:
    """Return the jobs that waiting ones have become, by id."""
    started = {}
    for row in rows:
        now = row["now"]
        job = stored_job(row, now=now)
        generation = job.generation + 1
        expires_at = from_micros(now + micros(lease_seconds))
        started[job.id] = replace(
            job,
            state=JobState.RUNNING,
            attempts=job.attempts + 1,
            generation=generation,
            lease=Lease(owner=owner, generation=generation, expires_at=expires_at),
            started_at=from_micros(now),
            progress=None,
        )
    return started
