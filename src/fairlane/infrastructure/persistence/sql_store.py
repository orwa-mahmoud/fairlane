"""The job store in portable SQL.

Statements use ``?`` for values. An adapter supplies sessions, its clock and the few statements
that databases write differently.
"""

import json
from abc import abstractmethod
from collections import Counter
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from functools import partial
from itertools import batched
from typing import ClassVar, Final
from uuid import uuid4

from fairlane.domain.idempotency.entities import fingerprint
from fairlane.domain.jobs.activity import PERIOD, PERIODS, Activity
from fairlane.domain.jobs.entities import (
    ALL,
    All,
    HistoryEntry,
    Job,
    JobEvent,
    JobState,
    JobSubmission,
    Lane,
    Lease,
    Outcome,
    Progress,
    Resolution,
)
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.jobs.policies import (
    EVENT_OF_STATE,
    FINISHED,
    RESOLVED_STATE,
    require_transition,
    state_after_lost_lease,
)
from fairlane.domain.jobs.ports import (
    LARGEST_GROUP,
    JobQuery,
    OperatorAction,
    PoolUsage,
    ReadyWork,
    Settlement,
    Step,
    Submitted,
    WorkFilter,
)
from fairlane.domain.scheduling.ports import Candidate
from fairlane.errors import (
    DuplicateRowError,
    IdempotencyConflictError,
    InvalidTransitionError,
    JobNotFoundError,
    LeaseLostError,
    SchemaError,
    StaleJobError,
    StoreConflictError,
)
from fairlane.infrastructure.persistence.candidate_queries import CandidateQueries
from fairlane.infrastructure.persistence.change_queries import ChangeQueries
from fairlane.infrastructure.persistence.gate import ConnectionGate
from fairlane.infrastructure.persistence.retention_queries import RetentionQueries
from fairlane.infrastructure.persistence.schedule_queries import ScheduleQueries
from fairlane.infrastructure.persistence.schema import (
    SCHEMA_VERSION,
    TypeNames,
    from_micros,
    statements,
    to_micros,
)
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    demand,
    instant,
    micros,
    only,
    repeated,
    starting_with,
    tenant_name,
    tenant_value,
)
from fairlane.infrastructure.persistence.worker_queries import WorkerQueries

type _PerTenant[T] = Mapping[tuple[str | None, Lane], T]

_ITS_TURN: Final = (
    " AND (j.ordering_key IS NULL OR j.active_key IS NOT NULL OR ("
    "NOT EXISTS (SELECT 1 FROM fairlane_jobs a"
    " WHERE a.tenant = j.tenant AND a.active_key = j.ordering_key)"
    " AND NOT EXISTS (SELECT 1 FROM fairlane_jobs e WHERE e.tenant = j.tenant"
    " AND e.ordering_key = j.ordering_key AND e.state = 'waiting'"
    " AND e.sequence < j.sequence)))"
)
"""A job with an ordering key starts once no earlier one is waiting and none is unfinished."""

TENANTS_PER_ROUND: Final = 50
"""Tenants considered per lane and round, longest without a start first."""
LARGEST_SEQUENCE: Final = 2**63 - 1
DUE_PER_ROUND: Final = 500
"""Delayed jobs made ready per round."""

_UNION: Final = " UNION ALL "
_INSERT_JOB: Final = (
    "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane, priority,"
    " cpu_millicores, memory_mib, processes, max_attempts, ordering_key, idempotency_key,"
    " scheduled_for, attempt_limit, correlation_id, owner, state, due_at, created_at)"
    " SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
    " CASE WHEN COALESCE(?, clock.now) > clock.now THEN 'scheduled' ELSE 'waiting' END,"
    " COALESCE(?, clock.now), clock.now "
)
_HISTORY: Final = (
    "INSERT INTO fairlane_history"
    " (job_id, tenant, at, event, generation, attempt, actor, note, started_at)"
    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def claimable_jobs(*, hint: str = "", state: str = "j.state", lock: str = "") -> str:
    """Build the query for those of some jobs whose turn it is, with a database's lock words.

    It finds at most one job of an ordering key, and takes the time where ``{time}`` stands.
    ``state`` is for a database that would otherwise read every waiting job through an index on
    the state, instead of the chosen ones by their ids.
    """
    chosen = f" WHERE j.id IN (?) AND {state} = 'waiting'"
    return "".join(
        ("SELECT j.*, {time} AS now FROM fairlane_jobs j", hint, chosen, _ITS_TURN, lock)
    )


def held_jobs(*, hint: str = "", lock: str = "") -> str:
    """Build the query that locks running jobs. Every write to several of them starts with it.

    Locking them in one order keeps two such writes from waiting for each other. A job that no
    longer runs has no lease.
    """
    parts = (
        "SELECT id, lease_owner, generation, lease_expires_at, cancel_requested FROM fairlane_jobs",
        hint,
        " WHERE id IN (?) ORDER BY sequence",
        lock,
    )
    return "".join(parts)


def limited_tenants(*, hint: str = "", lock: str = "") -> str:
    """Build the query that locks tenants, so that claims count their running jobs in turn."""
    parts = (
        "SELECT tenant, lane FROM fairlane_tenants",
        hint,
        " WHERE tenant IN (?) AND lane IN (?) ORDER BY tenant, lane",
        lock,
    )
    return "".join(parts)


def waiting_tenants(*, hint: str = "") -> str:
    """Build the query for the tenants of a lane with waiting jobs, longest without a start first.

    The hint is for a database that would otherwise read every waiting job to answer it.
    """
    parts = (
        "SELECT t.tenant, t.lane, t.last_started_at FROM fairlane_tenants t"
        " WHERE t.lane = ? AND EXISTS (SELECT ",
        hint,
        " 1 FROM fairlane_jobs j"
        " WHERE j.state = 'waiting' AND j.lane = t.lane AND j.tenant = t.tenant)"
        " ORDER BY t.last_started_at, t.tenant LIMIT ?",
    )
    return "".join(parts)


class SqlStore(CandidateQueries, ScheduleQueries, RetentionQueries, WorkerQueries, ChangeQueries):
    """Job storage over any database that provides sessions."""

    types: ClassVar[TypeNames]
    claimable_jobs: ClassVar[str] = claimable_jobs()
    """Finds jobs to claim. Databases with row locks skip a job another worker is claiming."""
    held_jobs: ClassVar[str] = held_jobs()
    limited_tenants: ClassVar[str] = limited_tenants()
    waiting_tenants: ClassVar[str] = waiting_tenants()
    newest_jobs_hint: ClassVar[str] = ""
    """Follows the table name when the newest jobs of all tenants are read, if a database would
    otherwise pass every other job on the way."""
    owned_jobs_hint: ClassVar[str] = ""
    """The same for the newest jobs of one owner in all tenants."""

    async def enqueue(
        self, submission: JobSubmission, *, connection: object | None = None
    ) -> Submitted:
        if connection is not None:
            return await self._enqueue(self._join(connection), submission)
        lend: Callable[[], AbstractAsyncContextManager[Session]] = self._write
        if submission.idempotency_key is None and submission.ordering_key is None:
            lend = self._write_once
        return await repeated(lend, lambda session: self._enqueue(session, submission))

    async def get(self, job_id: str, *, tenant: str | None) -> Job | None:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE id = ? AND tenant = ?",
                job_id,
                tenant_value(tenant),
            )
        return _job(rows[0]) if rows else None

    async def ready(self, work: WorkFilter, *, room: int = 1) -> ReadyWork:
        async with self._read_queue() as session:
            now, running, next_due = await self._overview(session)
            if next_due is None or next_due > now:
                candidates, last_started = await self._waiting(session, work, room)
                return _view(now, candidates, running, last_started, next_due)
            due = await session.rows(
                "SELECT sequence FROM fairlane_jobs WHERE state IN ('scheduled', 'retrying')"
                " AND due_at <= ? ORDER BY due_at, sequence LIMIT ?",
                now,
                DUE_PER_ROUND,
            )
        if due:
            await self._make_ready(sorted(row["sequence"] for row in due), now)
        async with self._read_queue() as session:
            _, running, next_due = await self._overview(session)
            candidates, last_started = await self._waiting(session, work, room)
            return _view(now, candidates, running, last_started, next_due)

    async def claim(
        self,
        job_ids: Sequence[str],
        *,
        owner: str,
        lease_seconds: float,
        tenant_limits: Mapping[Lane, int] | None = None,
    ) -> Mapping[str, Job]:
        async def work(session: Session) -> dict[str, Job]:
            time, value = self._time()
            statement = self.claimable_jobs.format(time=time)
            found = await session.rows(statement, *value, _group(job_ids))
            by_id = {row["id"]: row for row in found}
            chosen = [by_id[job_id] for job_id in job_ids if job_id in by_id]
            if tenant_limits:
                chosen = await self._within_limits(session, chosen, tenant_limits)
            return await self._start(session, chosen, owner, lease_seconds) if chosen else {}

        if not job_ids:
            return {}
        try:
            return await self._transact(work)
        except DuplicateRowError:
            # The unique active key refuses a second running job of one ordering key.
            if len(job_ids) == 1:
                return {}
        started: dict[str, Job] = {}
        for job_id in job_ids:
            started |= await self.claim(
                [job_id], owner=owner, lease_seconds=lease_seconds, tenant_limits=tenant_limits
            )
        return started

    async def renew(self, jobs: Sequence[Job], *, lease_seconds: float) -> Mapping[str, Job]:
        async def work(session: Session, group: Sequence[Job]) -> dict[str, Job]:
            now, held = await self._hold(session, group)
            if held:
                values = (now + micros(lease_seconds),)
                await self._update_jobs(
                    session, "lease_expires_at = ?", values, [job.id for job, _ in held]
                )
            expires_at = from_micros(now + micros(lease_seconds))
            return {
                job.id: replace(job, lease=replace(job.lease, expires_at=expires_at))
                for job, _ in held
                if job.lease is not None
            }

        kept: dict[str, Job] = {}
        for group in batched(jobs, LARGEST_GROUP):
            kept |= await self._transact(partial(work, group=group), urgent=True)
        return kept

    async def settle(self, endings: Sequence[tuple[Job, Settlement]]) -> Collection[str]:
        for job, settlement in endings:
            require_transition(job.state, settlement.state)
        settlements = {job.id: settlement for job, settlement in endings}

        async def work(session: Session) -> list[str]:
            now, held = await self._hold(session, [job for job, _ in endings])
            ended = [
                (
                    job,
                    _ended(job, settlements[job.id], now, cancelled=bool(row["cancel_requested"])),
                )
                for job, row in held
            ]
            await self._end_attempts(session, ended, now)
            return [job.id for job, _ in held]

        return await self._transact(work)

    async def save_progress(self, reports: Sequence[tuple[Job, Progress]]) -> None:
        newest = {job.id: progress for job, progress in reports}

        async def work(session: Session, group: Sequence[Job]) -> None:
            _, held = await self._hold(session, group)
            await session.run_each(
                "UPDATE fairlane_jobs SET progress = ? WHERE id = ?",
                [(_text(newest[job.id]), job.id) for job, _ in held],
            )

        for group in batched((job for job, _ in reports), LARGEST_GROUP):
            await self._transact(partial(work, group=group))

    async def reclaim(self, *, limit: int) -> Sequence[str]:
        async with self._read_queue() as session:
            now = await self._now(session)
            expired = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE state = 'running' AND lease_expires_at <= ?"
                " ORDER BY lease_expires_at, sequence LIMIT ?",
                now,
                limit,
            )
        return [job.id for job in map(_job, expired) if await self._reclaim(job)]

    async def cancel(self, job_id: str, *, tenant: str | None, action: OperatorAction) -> Job:
        async def work(session: Session) -> Job:
            now, job = await self._lock_job(session, job_id, tenant)
            if job.state is JobState.RUNNING:
                await session.run(
                    "UPDATE fairlane_jobs SET cancel_requested = 1 WHERE id = ?", job.id
                )
                event = JobEvent.CANCEL_REQUESTED
            else:
                require_transition(job.state, JobState.CANCELLED)
                await self._move(session, job, JobState.CANCELLED, now)
                event = JobEvent.CANCELLED
            await self._record(session, job, event, now, action.actor, note=action.reason)
            return await self._load(session, job.id)

        return await self._transact(work)

    async def cancel_requests(self, owner: str) -> Sequence[str]:
        async with self._read_queue() as session:
            rows = await session.rows(
                "SELECT id FROM fairlane_jobs"
                " WHERE state = 'running' AND cancel_requested = 1 AND lease_owner = ?",
                owner,
            )
        return [row["id"] for row in rows]

    async def retry(
        self, job_id: str, *, tenant: str | None, generation: int, action: OperatorAction
    ) -> Job:
        async def work(session: Session) -> Job:
            now, job = await self._lock_job(session, job_id, tenant, generation)
            if job.state is not JobState.FAILED:
                raise InvalidTransitionError(job.state, JobState.WAITING)
            await self._run_again(session, job, now)
            await self._record(
                session, job, JobEvent.RETRIED, now, action.actor, note=action.reason
            )
            return await self._load(session, job.id)

        return await self._transact(work)

    async def resolve(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int,
        resolution: Resolution,
        action: OperatorAction,
    ) -> Job:
        target = RESOLVED_STATE[resolution]

        async def work(session: Session) -> Job:
            now, job = await self._lock_job(session, job_id, tenant, generation)
            if job.state is not JobState.UNCERTAIN:
                raise InvalidTransitionError(job.state, target)
            if resolution is Resolution.REPEAT:
                await session.run(
                    "DELETE FROM fairlane_steps WHERE job_id = ? AND finished_at IS NULL", job.id
                )
            elif resolution is Resolution.CONTINUE:
                await session.run(
                    "UPDATE fairlane_steps SET finished_at = ?, result = 'null'"
                    " WHERE job_id = ? AND finished_at IS NULL",
                    now,
                    job.id,
                )
            if target is JobState.WAITING:
                await self._run_again(session, job, now)
            else:
                await self._move(session, job, target, now)
            note = resolution.value + (f": {action.reason}" if action.reason else "")
            await self._record(session, job, JobEvent.RESOLVED, now, action.actor, note=note)
            return await self._load(session, job.id)

        return await self._transact(work)

    async def history(self, job_id: str, *, tenant: str | None) -> Sequence[HistoryEntry]:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT * FROM fairlane_history WHERE job_id = ? AND tenant = ? ORDER BY sequence",
                job_id,
                tenant_value(tenant),
            )
        return [
            HistoryEntry(
                at=from_micros(row["at"]),
                event=JobEvent(row["event"]),
                generation=row["generation"],
                attempt=row["attempt"],
                actor=row["actor"],
                note=row["note"],
                started_at=instant(row["started_at"]),
            )
            for row in rows
        ]

    async def step(self, job: Job, name: str) -> Step | None:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT finished_at, result FROM fairlane_steps WHERE job_id = ? AND name = ?",
                job.id,
                name,
            )
        return (
            Step(done=rows[0]["finished_at"] is not None, result=rows[0]["result"])
            if rows
            else None
        )

    async def start_step(self, job: Job, name: str) -> None:
        async def work(session: Session) -> None:
            now = await self._hold_lease(session, job)
            await session.run(
                "INSERT INTO fairlane_steps (job_id, name, started_at) VALUES (?, ?, ?)",
                job.id,
                name,
                now,
            )

        await self._transact(work)

    async def finish_step(self, job: Job, name: str, result: str) -> None:
        async def work(session: Session) -> None:
            now = await self._hold_lease(session, job)
            updated = await session.run(
                "UPDATE fairlane_steps SET finished_at = ?, result = ?"
                " WHERE job_id = ? AND name = ?",
                now,
                result,
                job.id,
                name,
            )
            if not updated:
                await session.run(
                    "INSERT INTO fairlane_steps (job_id, name, started_at, finished_at, result)"
                    " VALUES (?, ?, ?, ?, ?)",
                    job.id,
                    name,
                    now,
                    now,
                    result,
                )

        await self._transact(work)

    async def clear_step(self, job: Job, name: str) -> None:
        async def work(session: Session) -> None:
            await self._hold_lease(session, job)
            await session.run(
                "DELETE FROM fairlane_steps WHERE job_id = ? AND name = ?", job.id, name
            )

        await self._transact(work)

    async def migrate(self) -> None:
        await self._prepare_database()
        async with self._migrating() as session:
            current = await self._schema_version(session)
            if current > SCHEMA_VERSION:
                raise SchemaError(current, SCHEMA_VERSION)
            for version in range(current + 1, SCHEMA_VERSION + 1):
                for statement in statements(version, self.types):
                    await self._change_schema(session, statement)
                await session.run("INSERT INTO fairlane_schema (version) VALUES (?)", version)

    @abstractmethod
    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT: ...

    @property
    @abstractmethod
    def gate(self) -> ConnectionGate:
        """Counts the connections in use and the callers waiting for one."""

    def pool_usage(self) -> PoolUsage:
        gate = self.gate
        return PoolUsage(
            size=gate.size,
            in_use=gate.in_use,
            waiting=gate.waiting,
            most_in_use=gate.most_in_use,
            lent=gate.lent,
            lent_seconds=gate.lent_seconds,
        )

    async def blocker(self, job: Job) -> Job | None:
        """Read the job of the same ordering key that has to finish first."""
        key = job.submission.ordering_key
        if key is None:
            return None
        tenant = tenant_value(job.submission.tenant)

        async def work(session: Session) -> list[Row]:
            return await session.rows(
                "SELECT * FROM fairlane_jobs WHERE tenant = ? AND active_key = ?", tenant, key
            ) or await session.rows(
                "SELECT * FROM fairlane_jobs WHERE tenant = ? AND ordering_key = ?"
                " AND state = 'waiting' AND sequence < ? ORDER BY sequence LIMIT ?",
                tenant,
                key,
                job.sequence,
                1,
            )

        rows = await self._look(work)
        return _job(rows[0]) if rows and rows[0]["id"] != job.id else None

    async def running_jobs(self, *, tenant: str | None, lane: Lane) -> int:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT COUNT(*) AS jobs FROM fairlane_jobs"
                " WHERE state = 'running' AND lane = ? AND tenant = ?",
                lane.value,
                tenant_value(tenant),
            )
        found: int = rows[0]["jobs"]
        return found

    async def jobs(self, query: JobQuery) -> Sequence[Job]:
        """Read each wanted state through its index, then keep the newest of all of them."""
        condition, chosen = only(
            tenant=query.tenant, owner=query.owner, kind=query.kind, id=query.job_id
        )
        if query.error is not None:
            condition += " AND error LIKE ? ESCAPE '!'"
            chosen.append(starting_with(query.error))
        bounds = " AND sequence < ?"
        limits = [query.before or LARGEST_SEQUENCE]
        if query.after is not None:
            bounds += " AND sequence > ?"
            limits.append(query.after)
        hint = ""
        if query.tenant is ALL and query.job_id is None:
            if query.owner is not None:
                hint = self.owned_jobs_hint
            elif query.kind is None or query.after is not None:
                hint = self.newest_jobs_hint
        one_state = "".join(
            (
                "SELECT * FROM (SELECT * FROM fairlane_jobs",
                hint,
                " WHERE state = ?",
                bounds,
                condition,
                " ORDER BY sequence DESC LIMIT ?) bounded",
            )
        )
        states = query.states or tuple(JobState)
        values: list[object] = []
        for state in states:
            values += [state.value, *limits, *chosen, query.limit]
        every_state = _UNION.join([one_state] * len(states))
        rows = await self._look(lambda session: session.rows(every_state, *values))
        newest = sorted(rows, key=lambda row: row["sequence"], reverse=True)
        return [_job(row) for row in newest[: query.limit]]

    async def counts(
        self, *, tenant: str | All | None, owner: str | None, stop_at: int | None
    ) -> Mapping[JobState, int]:
        condition, chosen = only(tenant=tenant, owner=owner)
        hint = self.owned_jobs_hint if tenant is ALL and owner is not None else ""
        limit = "" if stop_at is None else " ORDER BY sequence LIMIT ?"
        states = tuple(JobState)
        counts: list[str] = []
        values: list[object] = []
        for position, state in enumerate(states):
            found = ("SELECT sequence FROM fairlane_jobs", hint, " WHERE state = ?")
            count = ("SELECT ", str(position), " AS place, COUNT(*) AS jobs FROM (")
            counts.append("".join((*count, *found, condition, limit, ") found")))
            values += [state.value, *chosen, *(() if stop_at is None else (stop_at,))]
        every_state = _UNION.join(counts)
        rows = await self._look(lambda session: session.rows(every_state, *values))
        return {states[row["place"]]: row["jobs"] for row in rows}

    async def activity(
        self, *, tenant: str | All | None, owner: str | None, stop_at: int
    ) -> Sequence[Activity]:
        condition, chosen = only(tenant=tenant, owner=owner)
        length = PERIOD // timedelta(microseconds=1)
        states = (JobState.SUCCEEDED, JobState.FAILED)
        counts = [
            "".join(
                (
                    "SELECT ",
                    str(position),
                    " AS place, COUNT(*) AS jobs FROM (SELECT finished_at FROM fairlane_jobs"
                    " WHERE state = ? AND finished_at >= ? AND finished_at < ?",
                    condition,
                    " ORDER BY finished_at LIMIT ?) ended",
                )
            )
            for position in range(PERIODS * len(states))
        ]

        async def count(session: Session) -> tuple[int, list[Row]]:
            # Whole periods, so that a number stays the same until its period is over.
            end = (await self._now(session) // length + 1) * length
            first = end - PERIODS * length
            values: list[object] = []
            for period in range(PERIODS):
                start = first + period * length
                for state in states:
                    values += [state.value, start, start + length, *chosen, stop_at]
            return first, await session.rows(_UNION.join(counts), *values)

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

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def listen(self, wake: Callable[[], None]) -> None: ...

    @abstractmethod
    async def _prepare_database(self) -> None:
        """Change settings that must precede the first migration."""

    @abstractmethod
    def _migrating(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection while no other process can migrate the same tables.

        The version table exists. Where the database allows it, everything is one transaction.
        """

    async def check_schema(self) -> None:
        async with self._read() as session:
            exists = await self._has_schema(session)
            current = await self._schema_version(session) if exists else 0
        if current != SCHEMA_VERSION:
            raise SchemaError(current, SCHEMA_VERSION)

    @abstractmethod
    async def _has_schema(self, session: Session) -> bool:
        """Tell whether the version table exists."""

    async def _schema_version(self, session: Session) -> int:
        rows = await session.rows("SELECT MAX(version) AS version FROM fairlane_schema")
        return rows[0]["version"] or 0

    async def _change_schema(self, session: Session, statement: str) -> None:
        await session.run(statement)

    @abstractmethod
    async def _announce(self, session: Session) -> None:
        """Tell workers about new work, if the database can do so when it commits."""

    @abstractmethod
    def _join(self, connection: object) -> Session:
        """Wrap a caller's connection without starting, committing or ending anything."""

    @abstractmethod
    async def _remember_tenant(self, session: Session, tenant: str, lane: str) -> None:
        """Insert a tenant and lane that have no row yet. Leave an existing row alone."""

    @abstractmethod
    async def _keep_first_key(self, session: Session, *values: object) -> bool:
        """Insert an idempotency record, or return False when its key exists.

        Waits for a concurrent transaction that is inserting the same key. Any other failure is
        raised.
        """

    @abstractmethod
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> list[Row]:
        """Read the committed record that ``_keep_first_key`` found."""

    @abstractmethod
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        """Hold a lock until the transaction ends so that jobs of one key commit in order."""

    async def _make_ready(self, sequences: Sequence[int], now: int) -> None:
        async def work(session: Session) -> None:
            await session.run(
                "UPDATE fairlane_jobs SET state = 'waiting' WHERE sequence IN (?)"
                " AND state IN ('scheduled', 'retrying') AND due_at <= ?",
                tuple(sequences),
                now,
            )

        await self._transact(work)

    async def _waiting_tenants(self, session: Session, work: WorkFilter) -> list[Row]:
        tenants = []
        for lane in work.lanes:
            tenants += await self._longest_without_a_start(session, lane)
        return tenants

    async def _longest_without_a_start(self, session: Session, lane: Lane) -> list[Row]:
        return await session.rows(self.waiting_tenants, lane.value, TENANTS_PER_ROUND)

    async def _overview(self, session: Session) -> tuple[int, _PerTenant[int], int | None]:
        """Read the time, what each tenant runs and when the next delayed job is due."""
        time, value = self._time()
        statement = "".join(
            (
                "SELECT tenant, lane, COUNT(*) AS jobs, NULL AS due_at, NULL AS now"
                " FROM fairlane_jobs WHERE state = 'running' GROUP BY tenant, lane"
                " UNION ALL SELECT NULL, NULL, 0, MIN(due_at), ",
                time,
                " FROM fairlane_jobs WHERE state = 'scheduled'"
                " UNION ALL SELECT NULL, NULL, 0, MIN(due_at), NULL"
                " FROM fairlane_jobs WHERE state = 'retrying'",
            )
        )
        rows = await session.rows(statement, *value)
        now = next(row["now"] for row in rows if row["now"] is not None)
        due = [row["due_at"] for row in rows if row["due_at"] is not None]
        running = {_scope(row): row["jobs"] for row in rows if row["jobs"]}
        return now, running, min(due, default=None)

    async def _waiting(
        self, session: Session, work: WorkFilter, room: int
    ) -> tuple[list[Candidate], _PerTenant[datetime]]:
        """Find candidates, and since when their tenants have gone without a start."""
        tenants = await self._waiting_tenants(session, work)
        last_started = {
            _scope(row): from_micros(row["last_started_at"])
            for row in tenants
            if row["last_started_at"]
        }
        return await self._candidates(session, work, tenants, room), last_started

    async def _within_limits(
        self, session: Session, chosen: Sequence[Row], limits: Mapping[Lane, int]
    ) -> list[Row]:
        """Keep the first jobs of each tenant that its limits have room for."""
        limited = [row for row in chosen if Lane(row["lane"]) in limits]
        if not limited:
            return list(chosen)
        tenants = tuple(sorted({row["tenant"] for row in limited}))
        lanes = tuple(sorted({row["lane"] for row in limited}))
        await session.rows(self.limited_tenants, tenants, lanes)
        counted = await session.rows(
            "SELECT tenant, lane, COUNT(*) AS jobs FROM fairlane_jobs"
            " WHERE state = 'running' AND lane IN (?) AND tenant IN (?) GROUP BY tenant, lane",
            lanes,
            tenants,
        )
        running = Counter({(row["tenant"], row["lane"]): row["jobs"] for row in counted})
        kept = []
        for row in chosen:
            limit = limits.get(Lane(row["lane"]))
            scope = row["tenant"], row["lane"]
            if limit is None or running[scope] < limit:
                running[scope] += 1
                kept.append(row)
        return kept

    async def _start(
        self, session: Session, chosen: Sequence[Row], owner: str, lease_seconds: float
    ) -> dict[str, Job]:
        now = chosen[0]["now"]
        # In one order, because each row stays locked until the end.
        scopes = sorted({(row["tenant"], row["lane"]) for row in chosen})
        await session.run_each(
            "UPDATE fairlane_tenants SET last_started_at = ? WHERE tenant = ? AND lane = ?",
            [(now, *scope) for scope in scopes],
        )
        expires_at = now + micros(lease_seconds)
        # The jobs are locked, so they still wait.
        await self._update_jobs(
            session,
            "state = 'running', attempts = attempts + 1, generation = generation + 1,"
            " active_key = ordering_key, lease_owner = ?, lease_expires_at = ?, started_at = ?,"
            " progress = NULL",
            (owner, expires_at, now),
            [row["id"] for row in chosen],
        )
        return {
            job.id: replace(
                job,
                state=JobState.RUNNING,
                attempts=job.attempts + 1,
                generation=job.generation + 1,
                lease=Lease(
                    owner=owner,
                    generation=job.generation + 1,
                    expires_at=from_micros(expires_at),
                ),
                started_at=from_micros(now),
                progress=None,
            )
            for job in map(_job, chosen)
        }

    async def _update_jobs(
        self,
        session: Session,
        changes: str,
        values: tuple[object, ...],
        job_ids: Sequence[str],
    ) -> None:
        """Make the same changes to jobs that are locked already."""
        statement = "".join(("UPDATE fairlane_jobs SET ", changes, " WHERE id IN (?)"))
        await session.run(statement, *values, _group(job_ids))

    async def _hold(
        self, session: Session, jobs: Sequence[Job]
    ) -> tuple[int, list[tuple[Job, Row]]]:
        """Lock the jobs that a worker still owns, and return the time and what may have changed."""
        rows = await session.rows(self.held_jobs, _group([job.id for job in jobs]))
        now = await self._now(session)
        valid = {
            (row["id"], row["lease_owner"], row["generation"]): row
            for row in rows
            if row["lease_expires_at"] is not None and row["lease_expires_at"] > now
        }
        return now, [(job, valid[_fence(job)]) for job in jobs if _fence(job) in valid]

    async def _reclaim(self, job: Job) -> bool:
        async def work(session: Session) -> bool:
            now = await self._now(session)
            # Locking the row first keeps a worker that is settling late out of the decision.
            expired = await session.run(
                "UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = ?"
                " AND state = 'running' AND lease_owner = ? AND generation = ?"
                " AND lease_expires_at <= ?",
                *_fence(job),
                now,
            )
            if not expired:
                return False
            unconfirmed = await session.rows(
                "SELECT name FROM fairlane_steps WHERE job_id = ? AND finished_at IS NULL", job.id
            )
            current = await self._load(session, job.id)
            state = state_after_lost_lease(current, effect_unconfirmed=bool(unconfirmed))
            ended = _Ended(
                state=state,
                event=JobEvent.LEASE_LOST,
                note="The worker stopped responding.",
                due_at=now,
                attempts=current.attempts,
            )
            await self._end_attempts(session, [(current, ended)], now)
            return True

        return await self._transact(work)

    async def _hold_lease(self, session: Session, job: Job) -> int:
        """Lock the job's row for a worker that still owns it, and return the time."""
        now = await self._now(session)
        held = await session.run(
            "UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = ?"
            " AND state = 'running' AND lease_owner = ? AND generation = ?"
            " AND lease_expires_at > ?",
            *_fence(job),
            now,
        )
        if not held:
            raise LeaseLostError(job.id)
        return now

    async def _lock_job(
        self, session: Session, job_id: str, tenant: str | None, generation: int | None = None
    ) -> tuple[int, Job]:
        """Lock a job for an operator's action, refusing one that changed since it was read."""
        found = await session.run(
            "UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = ? AND tenant = ?",
            job_id,
            tenant_value(tenant),
        )
        if not found:
            raise JobNotFoundError(job_id, tenant=tenant)
        job = await self._load(session, job_id)
        if generation is not None and job.generation != generation:
            raise StaleJobError(job_id)
        return await self._now(session), job

    async def _end_attempts(
        self, session: Session, endings: Sequence[tuple[Job, "_Ended"]], now: int
    ) -> None:
        """Leave the running state, freeing an ordering key only when its job is finished."""
        if not endings:
            return
        await session.run_each(
            "UPDATE fairlane_jobs SET state = ?, result = ?, error = ?, due_at = ?, attempts = ?,"
            " finished_at = ?, active_key = ?, lease_owner = NULL, lease_expires_at = NULL,"
            " progress = COALESCE(?, progress)"
            " WHERE id = ?",
            [
                (
                    ended.state.value,
                    ended.result,
                    ended.note,
                    ended.due_at if ended.state is JobState.RETRYING else to_micros(job.due_at),
                    ended.attempts,
                    now if ended.state in FINISHED else None,
                    None if ended.state in FINISHED else job.submission.ordering_key,
                    None if ended.progress is None else _text(ended.progress),
                    job.id,
                )
                for job, ended in endings
            ],
        )
        entries = []
        for job, ended in endings:
            owner = job.lease.owner if job.lease else ""
            started_at = None if job.started_at is None else to_micros(job.started_at)
            entry = _entry(job, ended.event, now, owner, note=ended.note, started_at=started_at)
            entries.append(entry)
        await session.run_each(_HISTORY, entries)

    async def _move(self, session: Session, job: Job, state: JobState, now: int) -> None:
        """Finish a job that is not running."""
        await session.run(
            "UPDATE fairlane_jobs SET state = ?, finished_at = ?, active_key = NULL WHERE id = ?",
            state.value,
            now,
            job.id,
        )

    async def _run_again(self, session: Session, job: Job, now: int) -> None:
        """Queue a settled job with a fresh allowance of attempts."""
        await session.run(
            "UPDATE fairlane_jobs SET state = 'waiting', due_at = ?, attempt_limit = ?,"
            " cancel_requested = 0, finished_at = NULL WHERE id = ?",
            now,
            job.attempts + job.submission.max_attempts,
            job.id,
        )
        await self._announce(session)

    async def _record(
        self, session: Session, job: Job, event: JobEvent, now: int, actor: str, *, note: str | None
    ) -> None:
        await session.run(_HISTORY, *_entry(job, event, now, actor, note=note, started_at=None))

    async def _load(self, session: Session, job_id: str) -> Job:
        return _job((await session.rows("SELECT * FROM fairlane_jobs WHERE id = ?", job_id))[0])

    async def _enqueue(self, session: Session, job: JobSubmission) -> Submitted:
        job_id = str(uuid4())
        tenant = tenant_value(job.tenant)
        if job.idempotency_key is not None:
            now = await self._now(session)
            digest = fingerprint(job)
            scope = (tenant, job.kind, job.idempotency_key)
            if not await self._keep_first_key(session, *scope, digest, job_id, now):
                existing = await self._existing_key(session, *scope)
                if not existing:
                    raise StoreConflictError("The idempotency key expired at the same moment.")
                original = existing[0]["job_id"]
                if existing[0]["fingerprint"] != digest:
                    raise IdempotencyConflictError(job.idempotency_key, original)
                return Submitted(job_id=original, replayed=True)
        await self._store_job(session, job_id, job)
        return Submitted(job_id=job_id, replayed=False)

    async def _store_job(self, session: Session, job_id: str, job: JobSubmission) -> None:
        """Insert a job, make its tenant known and tell workers."""
        tenant = tenant_value(job.tenant)
        await self._remember_tenant(session, tenant, job.lane.value)
        if job.ordering_key is not None:
            await self._lock_ordering_key(session, tenant, job.ordering_key)
        statement, values = self._insertion(job_id, job)
        await session.run(statement, *values)
        await self._announce(session)

    def _insertion(self, job_id: str, job: JobSubmission) -> tuple[str, list[object]]:
        """Return the statement that inserts a job, and its values."""
        time, value = self._time()
        asked = None if job.due_at is None else to_micros(job.due_at)
        statement = "".join((_INSERT_JOB, "FROM (SELECT ", time, " AS now) clock"))
        return statement, [
            job_id,
            tenant_value(job.tenant),
            job.kind,
            job.payload_version,
            job.payload,
            job.lane.value,
            job.priority,
            job.demand.cpu_millicores,
            job.demand.memory_mib,
            job.demand.processes,
            job.max_attempts,
            job.ordering_key,
            job.idempotency_key,
            asked,
            job.max_attempts,
            job.correlation_id,
            job.owner,
            asked,
            asked,
            *value,
        ]


@dataclass(frozen=True, slots=True, kw_only=True)
class _Ended:
    """What an attempt leaves behind."""

    state: JobState
    event: JobEvent
    attempts: int
    due_at: int
    note: str | None = None
    result: str | None = None
    progress: Progress | None = None


def _fence(job: Job) -> tuple[str, str, int]:
    """Identify one attempt: the job, its owner and the generation of its lease."""
    if job.lease is None:
        raise LeaseLostError(job.id)
    return job.id, job.lease.owner, job.lease.generation


def _scope(row: Row) -> tuple[str | None, Lane]:
    return tenant_name(row["tenant"]), Lane(row["lane"])


def _view(
    now: int,
    candidates: Sequence[Candidate],
    running: _PerTenant[int],
    last_started: _PerTenant[datetime],
    next_due: int | None,
) -> ReadyWork:
    return ReadyWork(
        now=from_micros(now),
        candidates=candidates,
        running=running,
        last_started=last_started,
        next_due_at=instant(next_due),
    )


def _group(job_ids: Sequence[str]) -> tuple[str, ...]:
    """Fill an ``IN (?)`` list up to a power of two, so that groups share a few statements.

    A database plans every statement text anew. A repeated id changes nothing.
    """
    size = 1 << (len(job_ids) - 1).bit_length()
    return (*job_ids, *[job_ids[-1]] * (size - len(job_ids)))


def _ended(job: Job, settlement: Settlement, now: int, *, cancelled: bool) -> _Ended:
    """Work out what a settlement leaves behind. A cancelled job does not run again."""
    state, event = settlement.state, EVENT_OF_STATE[settlement.state]
    if cancelled and state in (JobState.RETRYING, JobState.WAITING):
        state, event = JobState.CANCELLED, JobEvent.CANCELLED
    return _Ended(
        state=state,
        event=event,
        note=settlement.error,
        result=settlement.result,
        progress=settlement.progress,
        due_at=now + micros(settlement.retry_after_seconds),
        # A stopping worker gives the job back as if this attempt had not begun.
        attempts=job.attempts - (event is JobEvent.RELEASED),
    )


def _entry(
    job: Job, event: JobEvent, now: int, actor: str, *, note: str | None, started_at: int | None
) -> tuple[object, ...]:
    """Return one row of the history."""
    return (
        job.id,
        tenant_value(job.submission.tenant),
        now,
        event.value,
        job.generation,
        job.attempts,
        actor,
        note,
        started_at,
    )


def _text(progress: Progress) -> str:
    return json.dumps({"percent": progress.percent, "text": progress.text})


def _job(row: Row) -> Job:
    submission = JobSubmission(
        tenant=tenant_name(row["tenant"]),
        owner=row["owner"],
        kind=row["kind"],
        payload=row["payload"],
        payload_version=row["payload_version"],
        lane=Lane(row["lane"]),
        priority=row["priority"],
        demand=demand(row),
        max_attempts=row["max_attempts"],
        due_at=instant(row["scheduled_for"]),
        ordering_key=row["ordering_key"],
        idempotency_key=row["idempotency_key"],
        correlation_id=row["correlation_id"],
    )
    lease = None
    if row["lease_owner"] is not None:
        lease = Lease(
            owner=row["lease_owner"],
            generation=row["generation"],
            expires_at=from_micros(row["lease_expires_at"]),
        )
    return Job(
        id=row["id"],
        sequence=row["sequence"],
        submission=submission,
        state=JobState(row["state"]),
        created_at=from_micros(row["created_at"]),
        due_at=from_micros(row["due_at"]),
        attempts=row["attempts"],
        attempt_limit=row["attempt_limit"],
        generation=row["generation"],
        lease=lease,
        cancel_requested=bool(row["cancel_requested"]),
        started_at=instant(row["started_at"]),
        finished_at=instant(row["finished_at"]),
        progress=None if row["progress"] is None else Progress(**json.loads(row["progress"])),
        outcome=Outcome(result=row["result"], error=row["error"]),
    )
