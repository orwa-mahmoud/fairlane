"""The job store in portable SQL.

Statements use ``?`` for values. An adapter supplies sessions, its clock and the few statements
that databases write differently.
"""

import json
from abc import abstractmethod
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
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
    JobQuery,
    OperatorAction,
    PoolUsage,
    ReadyWork,
    Settlement,
    Step,
    Submitted,
    WorkFilter,
)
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
    starting_with,
    tenant_name,
    tenant_value,
)
from fairlane.infrastructure.persistence.worker_queries import WorkerQueries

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
JOBS_PER_PROGRESS_WRITE: Final = 400
"""Five values are bound for each job, and SQL Server accepts 2,100 in one statement."""
DUE_PER_ROUND: Final = 500
"""Delayed jobs made ready per round."""


def claimable_job(*, table_hint: str = "", suffix: str = "") -> str:
    """Build the query that finds a job if it is still its turn, with a database's lock words."""
    parts = (
        "SELECT j.tenant, j.lane, j.generation FROM fairlane_jobs j",
        table_hint,
        " WHERE j.id = ? AND j.state = 'waiting'",
        _ITS_TURN,
        suffix,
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
    claimable_job: ClassVar[str] = claimable_job()
    """Finds a job to claim. Databases with row locks skip a job another worker is claiming."""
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
        return await self._transact(lambda session: self._enqueue(session, submission))

    async def get(self, job_id: str, *, tenant: str | None) -> Job | None:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE id = ? AND tenant = ?",
                job_id,
                tenant_value(tenant),
            )
        return _job(rows[0]) if rows else None

    async def ready(self, work: WorkFilter) -> ReadyWork:
        async with self._read_queue() as session:
            now = await self._now(session)
            due = await session.rows(
                "SELECT sequence FROM fairlane_jobs WHERE state IN ('scheduled', 'retrying')"
                " AND due_at <= ? ORDER BY due_at, sequence LIMIT ?",
                now,
                DUE_PER_ROUND,
            )
        if due:
            await self._make_ready(sorted(row["sequence"] for row in due), now)
        async with self._read_queue() as session:
            tenants = await self._waiting_tenants(session, work)
            candidates = await self._candidates(session, work, tenants)
            running = await session.rows(
                "SELECT tenant, lane, COUNT(*) AS jobs FROM fairlane_jobs"
                " WHERE state = 'running' GROUP BY tenant, lane"
            )
            upcoming = await session.rows(
                "SELECT MIN(due_at) AS due_at FROM fairlane_jobs"
                " WHERE state IN ('scheduled', 'retrying')"
            )
        next_due = upcoming[0]["due_at"]
        return ReadyWork(
            now=from_micros(now),
            candidates=candidates,
            running={
                (tenant_name(row["tenant"]), Lane(row["lane"])): row["jobs"] for row in running
            },
            last_started={
                (tenant_name(row["tenant"]), Lane(row["lane"])): from_micros(row["last_started_at"])
                for row in tenants
                if row["last_started_at"]
            },
            next_due_at=None if next_due is None else from_micros(next_due),
        )

    async def claim(
        self, job_id: str, *, owner: str, lease_seconds: float, tenant_limit: int | None = None
    ) -> Job | None:
        async def work(session: Session) -> Job:
            return await self._claim(session, job_id, owner, lease_seconds, tenant_limit)

        try:
            return await self._transact(work)
        except (_NotClaimableError, DuplicateRowError):
            # The unique active key refuses a second running job of one ordering key.
            return None

    async def renew(self, jobs: Sequence[Job], *, lease_seconds: float) -> Mapping[str, Job]:
        async def work(session: Session) -> dict[str, Job]:
            now = await self._now(session)
            kept = {}
            for job in sorted(jobs, key=lambda j: j.sequence):
                renewed = await session.run(
                    "UPDATE fairlane_jobs SET lease_expires_at = ?, revision = revision + 1"
                    " WHERE id = ?"
                    " AND state = 'running' AND lease_owner = ? AND generation = ?"
                    " AND lease_expires_at > ?",
                    now + micros(lease_seconds),
                    *_fence(job),
                    now,
                )
                if renewed:
                    kept[job.id] = await self._load(session, job.id)
            return kept

        return await self._transact(work, urgent=True)

    async def settle(self, job: Job, settlement: Settlement) -> None:
        require_transition(job.state, settlement.state)

        async def work(session: Session) -> None:
            now = await self._hold_lease(session, job)
            current = await self._load(session, job.id)
            state, event = settlement.state, EVENT_OF_STATE[settlement.state]
            if current.cancel_requested and state in (JobState.RETRYING, JobState.WAITING):
                state, event = JobState.CANCELLED, JobEvent.CANCELLED
            ended = _Ended(
                state=state,
                event=event,
                note=settlement.error,
                result=settlement.result,
                progress=settlement.progress,
                due_at=now + micros(settlement.retry_after_seconds),
                # A stopping worker gives the job back as if this attempt had not begun.
                attempts=job.attempts - (event is JobEvent.RELEASED),
            )
            await self._end_attempt(session, current, ended, now)

        await self._transact(work)

    async def save_progress(self, reports: Sequence[tuple[Job, Progress]]) -> None:
        for batch in batched(reports, JOBS_PER_PROGRESS_WRITE):
            await self._transact(partial(_save_progress, reports=batch))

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
        every_state = " UNION ALL ".join([one_state] * len(states))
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
        every_state = " UNION ALL ".join(counts)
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
            return first, await session.rows(" UNION ALL ".join(counts), *values)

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
            tenants += await session.rows(
                self.waiting_tenants,
                lane.value,
                TENANTS_PER_ROUND,
            )
        return tenants

    async def _claim(
        self,
        session: Session,
        job_id: str,
        owner: str,
        lease_seconds: float,
        tenant_limit: int | None,
    ) -> Job:
        found = await session.rows(self.claimable_job, job_id)
        if not found:
            raise _NotClaimableError
        tenant, lane = found[0]["tenant"], found[0]["lane"]
        now = await self._now(session)
        # Locking the tenant's row makes concurrent claims count running jobs in turn.
        await session.run(
            "UPDATE fairlane_tenants SET last_started_at = ? WHERE tenant = ? AND lane = ?",
            now,
            tenant,
            lane,
        )
        if tenant_limit is not None:
            running = await session.rows(
                "SELECT COUNT(*) AS jobs FROM fairlane_jobs"
                " WHERE state = 'running' AND lane = ? AND tenant = ?",
                lane,
                tenant,
            )
            if running[0]["jobs"] >= tenant_limit:
                raise _NotClaimableError
        claimed = await session.run(
            "UPDATE fairlane_jobs SET state = 'running', attempts = attempts + 1,"
            " generation = generation + 1, active_key = ordering_key, lease_owner = ?,"
            " lease_expires_at = ?, started_at = ?, progress = NULL"
            " WHERE id = ? AND state = 'waiting' AND generation = ?",
            owner,
            now + micros(lease_seconds),
            now,
            job_id,
            found[0]["generation"],
        )
        if not claimed:
            raise _NotClaimableError
        return await self._load(session, job_id)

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
            await self._end_attempt(session, current, ended, now)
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

    async def _end_attempt(self, session: Session, job: Job, ended: "_Ended", now: int) -> None:
        """Leave the running state, freeing the ordering key only when the job is finished."""
        finished = ended.state in FINISHED
        due_at = ended.due_at if ended.state is JobState.RETRYING else to_micros(job.due_at)
        await session.run(
            "UPDATE fairlane_jobs SET state = ?, result = ?, error = ?, due_at = ?, attempts = ?,"
            " finished_at = ?, active_key = ?, lease_owner = NULL, lease_expires_at = NULL,"
            " progress = COALESCE(?, progress)"
            " WHERE id = ?",
            ended.state.value,
            ended.result,
            ended.note,
            due_at,
            ended.attempts,
            now if finished else None,
            None if finished else job.submission.ordering_key,
            None if ended.progress is None else _text(ended.progress),
            job.id,
        )
        owner = job.lease.owner if job.lease else ""
        started_at = None if job.started_at is None else to_micros(job.started_at)
        await self._record(
            session, job, ended.event, now, owner, note=ended.note, started_at=started_at
        )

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
        self,
        session: Session,
        job: Job,
        event: JobEvent,
        now: int,
        actor: str,
        *,
        note: str | None,
        started_at: int | None = None,
    ) -> None:
        await session.run(
            "INSERT INTO fairlane_history"
            " (job_id, tenant, at, event, generation, attempt, actor, note, started_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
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

    async def _load(self, session: Session, job_id: str) -> Job:
        return _job((await session.rows("SELECT * FROM fairlane_jobs WHERE id = ?", job_id))[0])

    async def _enqueue(self, session: Session, job: JobSubmission) -> Submitted:
        job_id = str(uuid4())
        tenant = tenant_value(job.tenant)
        now = await self._now(session)
        if job.idempotency_key is not None:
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
        await self._remember_tenant(session, tenant, job.lane.value)
        if job.ordering_key is not None:
            await self._lock_ordering_key(session, tenant, job.ordering_key)
        due = now if job.due_at is None else to_micros(job.due_at)
        state = JobState.SCHEDULED if due > now else JobState.WAITING
        await session.run(
            "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane,"
            " priority, cpu_millicores, memory_mib, processes, max_attempts, ordering_key,"
            " idempotency_key, scheduled_for, state, due_at, created_at, attempt_limit,"
            " correlation_id, owner)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            job_id,
            tenant,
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
            None if job.due_at is None else to_micros(job.due_at),
            state.value,
            due,
            now,
            job.max_attempts,
            job.correlation_id,
            job.owner,
        )
        await self._announce(session)
        return Submitted(job_id=job_id, replayed=False)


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


class _NotClaimableError(Exception):
    """Undoes a claim that lost a race."""


def _fence(job: Job) -> tuple[str, str, int]:
    """Identify one attempt: the job, its owner and the generation of its lease."""
    if job.lease is None:
        raise LeaseLostError(job.id)
    return job.id, job.lease.owner, job.lease.generation


async def _save_progress(session: Session, *, reports: Sequence[tuple[Job, Progress]]) -> None:
    """Store many values in one statement, each only while its attempt is still running."""
    statement = "".join(
        (
            "UPDATE fairlane_jobs SET progress = CASE id",
            " WHEN ? THEN ?" * len(reports),
            " END WHERE state = 'running' AND (",
            " OR ".join(["(id = ? AND lease_owner = ? AND generation = ?)"] * len(reports)),
            ")",
        )
    )
    values: list[object] = []
    for job, progress in reports:
        values += [job.id, _text(progress)]
    for job, _ in reports:
        values += _fence(job)
    await session.run(statement, *values)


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
