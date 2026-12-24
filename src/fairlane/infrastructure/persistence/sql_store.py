"""The job store in portable SQL.

Statements use ``?`` for values. An adapter supplies sessions, its clock and the few statements
that databases write differently.
"""

import json
from abc import abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, replace
from functools import partial
from itertools import batched
from typing import ClassVar, Final
from uuid import uuid4

from fairlane.domain.idempotency.entities import fingerprint
from fairlane.domain.jobs.entities import (
    MAX_COUNT,
    ErrorCode,
    HistoryEntry,
    Job,
    JobEvent,
    JobState,
    JobSubmission,
    Progress,
    Resolution,
)
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.jobs.policies import (
    DELAYED,
    EVENT_OF_STATE,
    FINISHED,
    RESOLVED_STATE,
    require_transition,
    state_after_attempt,
    state_after_lost_lease,
)
from fairlane.domain.jobs.ports import (
    LARGEST_GROUP,
    OperatorAction,
    PoolUsage,
    RunNow,
    Settlement,
    Step,
    Submitted,
)
from fairlane.domain.tenant_guard import TenantGuard
from fairlane.errors import (
    ConfigurationError,
    FairlaneError,
    IdempotencyConflictError,
    InvalidTransitionError,
    JobNotFoundError,
    JobRunningError,
    LeaseLostError,
    SchemaError,
    StaleJobError,
    StoreConflictError,
)
from fairlane.infrastructure.persistence.change_queries import ChangeQueries
from fairlane.infrastructure.persistence.claim_queries import ClaimQueries
from fairlane.infrastructure.persistence.gate import ConnectionGate
from fairlane.infrastructure.persistence.list_queries import ListQueries
from fairlane.infrastructure.persistence.locking import (
    held_jobs,
    lost_job,
)
from fairlane.infrastructure.persistence.retention_queries import RetentionQueries
from fairlane.infrastructure.persistence.schedule_queries import ScheduleQueries
from fairlane.infrastructure.persistence.schema import (
    SCHEMA_VERSION,
    WORKS_WITH,
    TypeNames,
    from_micros,
    statements,
    to_micros,
)
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    Then,
    acting_for,
    for_tenant,
    instant,
    micros,
    padded,
    repeated,
    tenant_value,
)
from fairlane.infrastructure.persistence.sqlalchemy_connection import (
    SharedDriver,
    driver_connection,
)
from fairlane.infrastructure.persistence.stored_jobs import stored_job
from fairlane.infrastructure.persistence.tenant_queries import TenantQueries
from fairlane.infrastructure.persistence.worker_queries import WorkerQueries

type _KeepKey = Callable[..., Awaitable[bool]]
"""Stores an idempotency key, given a session and the row, and tells whether it was new."""
type _Check = Callable[[Job], None]
"""Raises when an operator's action does not fit the job."""
type _Lock = Callable[[Session, str, str | None, _Check], Awaitable[tuple[int, Job]]]


_INSERT_JOB: Final = (
    "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane, priority,"
    " cpu_millicores, memory_mib, processes, max_attempts, ordering_key, idempotency_key,"
    " scheduled_for, attempt_limit, correlation_id, owner, state, due_at, created_at)"
    " SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
    " CASE WHEN COALESCE(?, clock.now) > clock.now THEN 'scheduled' ELSE 'waiting' END,"
    " COALESCE(?, clock.now), clock.now "
)
HISTORY: Final = (
    "INSERT INTO fairlane_history"
    " (job_id, tenant, at, event, generation, attempt, actor, note, message, started_at) "
)
_HISTORY_ROW: Final = "".join((HISTORY, "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"))


class SqlStore(
    ListQueries,
    ClaimQueries,
    ScheduleQueries,
    RetentionQueries,
    TenantQueries,
    WorkerQueries,
    ChangeQueries,
):
    """Job storage over any database that provides sessions."""

    types: ClassVar[TypeNames]
    held_jobs: ClassVar[str] = held_jobs()
    lost_job: ClassVar[str] = lost_job()
    sqlalchemy_driver: ClassVar[SharedDriver | None] = None
    """The driver whose connection a SQLAlchemy session can share, when there is one."""
    can_guard: ClassVar[bool] = False
    """Whether the database can show a user the rows of one tenant only."""

    async def enqueue(
        self,
        submission: JobSubmission,
        *,
        connection: object | None = None,
        wait_for_key: bool = True,
    ) -> Submitted:
        keep_key = self._keep_first_key if wait_for_key else self._keep_first_key_at_once
        if connection is not None:
            return await self._enqueue(await self._join(connection), submission, keep_key)
        lend: Callable[[], AbstractAsyncContextManager[Session]] = self._write
        if submission.idempotency_key is None and submission.ordering_key is None:
            lend = self._write_once
        elif not wait_for_key:
            lend = self._write_at_once
        with acting_for(submission.tenant):
            return await repeated(
                lend, lambda session: self._enqueue(session, submission, keep_key)
            )

    @for_tenant
    async def get(self, job_id: str, *, tenant: str | None) -> Job | None:
        async with self._read() as session:
            rows = await self._job_rows(session, job_id, tenant)
            jobs = await self._as_jobs(session, rows)
        return jobs[0] if jobs else None

    @for_tenant
    async def find(self, kind: str, idempotency_key: str, *, tenant: str | None) -> Job | None:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT j.* FROM fairlane_idempotency_keys k"
                " JOIN fairlane_jobs j ON j.id = k.job_id"
                " WHERE k.tenant = ? AND k.kind = ? AND k.idempotency_key = ?",
                tenant_value(tenant),
                kind,
                idempotency_key,
            )
            jobs = await self._as_jobs(session, rows)
        return jobs[0] if jobs else None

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

    async def settle(self, endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        for job, settlement in endings:
            require_transition(job.state, settlement.state)
        if all(settlement.state is JobState.SUCCEEDED for _, settlement in endings):
            ended = await repeated(self._write_once, partial(self._succeed, endings=endings))
            return dict.fromkeys(ended, JobState.SUCCEEDED)
        return await self._transact(partial(self._settle, endings=endings))

    async def finish[ResultT](
        self,
        job: Job,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        *,
        settlement: Callable[[ResultT], Settlement],
    ) -> ResultT:
        async def end(session: Session, result: ResultT) -> None:
            # Last, because renewing the leases of a worker waits for the row that this locks.
            if not await self._succeed(session, [(job, settlement(result))]):
                raise LeaseLostError(job.id)

        return await self.operate(operation, arguments, keywords, then=end)

    async def save_progress(self, reports: Sequence[tuple[Job, Progress]]) -> None:
        newest = {job.id: progress for job, progress in reports}

        async def work(session: Session, group: Sequence[Job]) -> None:
            _, held = await self._hold(session, group)
            await session.run_each(
                "UPDATE fairlane_jobs SET progress = ? WHERE id = ?",
                [(as_text(newest[job.id]), job.id) for job, _ in held],
            )

        for group in batched((job for job, _ in reports), LARGEST_GROUP):
            await self._transact(partial(work, group=group))

    async def reclaim(
        self, *, limit: int, report: Callable[[Job, JobState], None] | None = None
    ) -> Sequence[str]:
        async with self._read_queue() as session:
            now = await self._now(session)
            expired = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE state = 'running' AND lease_expires_at <= ?"
                " ORDER BY lease_expires_at, sequence LIMIT ?",
                now,
                limit,
            )
        reclaimed: list[str] = []
        for job in [stored_job(row, now=now) for row in expired]:
            if state := await self._reclaim(job):
                reclaimed.append(job.id)
                if report is not None:
                    report(job, state)
        return reclaimed

    async def cancel(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int | None = None,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Job:
        def check(job: Job) -> None:
            if generation is not None:
                _require_generation(job, generation)
            if job.state is not JobState.RUNNING:
                require_transition(job.state, JobState.CANCELLED)
            elif connection is not None:
                raise JobRunningError(job.id)

        async def change(session: Session, job: Job, now: int) -> None:
            if job.state is JobState.RUNNING:
                await session.run(
                    "UPDATE fairlane_jobs SET cancel_requested = 1 WHERE id = ?", job.id
                )
                event = JobEvent.CANCEL_REQUESTED
            else:
                await self._move(session, job, JobState.CANCELLED, now)
                event = JobEvent.CANCELLED
            await self._record(session, job, event, now, action.actor, note=action.reason)
            if job.worker_lost_at is not None:
                # Nobody is left to hear the request.
                await self._end_lost(session, job.id, now)

        return await self._act(job_id, tenant, check, change, connection)

    async def run_now(
        self,
        job_id: str,
        *,
        tenant: str | None,
        action: OperatorAction,
        connection: object | None = None,
    ) -> RunNow:
        def check(job: Job) -> None:
            if job.state not in DELAYED:
                raise _NotDelayedError(job)

        async def change(session: Session, job: Job, now: int) -> None:
            await session.run(
                "UPDATE fairlane_jobs SET state = 'waiting', due_at = ? WHERE id = ?", now, job.id
            )
            await self._record(
                session, job, JobEvent.RUN_NOW, now, action.actor, note=action.reason
            )
            await self._announce(session)

        try:
            job = await self._act(job_id, tenant, check, change, connection)
        except _NotDelayedError as found:
            return RunNow(job=found.job, changed=False)
        return RunNow(job=job, changed=True)

    async def cancel_requests(self, owner: str) -> Sequence[str]:
        async with self._read_queue() as session:
            rows = await session.rows(
                "SELECT id FROM fairlane_jobs"
                " WHERE state = 'running' AND cancel_requested = 1 AND lease_owner = ?",
                owner,
            )
        return [row["id"] for row in rows]

    async def retry(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Job:
        async def change(session: Session, job: Job, now: int) -> None:
            await self._run_again(session, job, now)
            await self._record(
                session, job, JobEvent.RETRIED, now, action.actor, note=action.reason
            )

        check = _unchanged(generation, JobState.FAILED, JobState.WAITING)
        return await self._act(job_id, tenant, check, change, connection)

    async def resolve(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int,
        resolution: Resolution,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Job:
        target = RESOLVED_STATE[resolution]

        async def change(session: Session, job: Job, now: int) -> None:
            if resolution in (Resolution.REPEAT, Resolution.CONTINUE):
                # Each step by its whole key, so that no lock covers the steps of other jobs.
                steps = [(job.id, name) for name in await self._unfinished_steps(session, job.id)]
                if resolution is Resolution.REPEAT:
                    await session.run_each(
                        "DELETE FROM fairlane_steps WHERE job_id = ? AND name = ?", steps
                    )
                else:
                    await session.run_each(
                        "UPDATE fairlane_steps SET finished_at = ?, result = 'null'"
                        " WHERE job_id = ? AND name = ?",
                        [(now, *step) for step in steps],
                    )
            if target is JobState.WAITING:
                await self._run_again(session, job, now)
            else:
                await self._move(session, job, target, now)
            note = resolution.value + (f": {action.reason}" if action.reason else "")
            await self._record(session, job, JobEvent.RESOLVED, now, action.actor, note=note)

        check = _unchanged(generation, JobState.UNCERTAIN, target)
        return await self._act(job_id, tenant, check, change, connection)

    @for_tenant
    async def history(
        self, job_id: str, *, tenant: str | None, connection: object | None = None
    ) -> Sequence[HistoryEntry]:
        async def work(session: Session) -> list[Row]:
            return await session.rows(
                "SELECT * FROM fairlane_history WHERE job_id = ? AND tenant = ? ORDER BY sequence",
                job_id,
                tenant_value(tenant),
            )

        if connection is None:
            async with self._read() as session:
                rows = await work(session)
        else:
            rows = await work(await self._join(connection))
        return [
            HistoryEntry(
                at=from_micros(row["at"]),
                event=JobEvent(row["event"]),
                generation=row["generation"],
                attempt=row["attempt"],
                actor=row["actor"],
                note=row["note"],
                message=row["message"],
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

    async def migrate(self, guard: TenantGuard | None = None) -> None:
        if guard is not None and not self.can_guard:
            raise ConfigurationError(
                "Only PostgreSQL can guard the rows of each tenant. Run migrate without the guard."
            )
        await self._prepare_database()
        async with self._migrating() as session:
            current = await self._schema_version(session)
            if current > SCHEMA_VERSION:
                await self._require_support(session, current)
            for version in range(current + 1, SCHEMA_VERSION + 1):
                for statement in statements(version, self.types):
                    await self._change_schema(session, statement)
                await self._record_version(session, version)
            await self._keep_guards(session, guard)

    async def _keep_guards(self, session: Session, guard: TenantGuard | None) -> None:
        """Complete the row rules of every guarded user, if the database has such rules."""

    @abstractmethod
    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        *,
        then: Then[ResultT] | None = None,
    ) -> ResultT:
        """Run an application's operation in a transaction, and ``then`` before it commits."""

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

        async def work(session: Session) -> list[Job]:
            rows = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE tenant = ? AND active_key = ?", tenant, key
            ) or await session.rows(
                "SELECT * FROM fairlane_jobs WHERE tenant = ? AND ordering_key = ?"
                " AND state = 'waiting' AND sequence < ? ORDER BY sequence LIMIT ?",
                tenant,
                key,
                job.sequence,
                1,
            )
            return await self._as_jobs(session, rows)

        with acting_for(job.submission.tenant):
            blockers = await self._look(work)
        return blockers[0] if blockers and blockers[0].id != job.id else None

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
            if current < SCHEMA_VERSION:
                raise SchemaError(current, SCHEMA_VERSION)
            if current > SCHEMA_VERSION:
                await self._require_support(session, current)

    async def _require_support(self, session: Session, current: int) -> None:
        """Raise ``SchemaError`` unless every later change to the tables allows this release."""
        rows = await session.rows(
            "SELECT MAX(COALESCE(works_with, version)) AS oldest FROM fairlane_schema"
            " WHERE version > ?",
            SCHEMA_VERSION,
        )
        oldest: int = rows[0]["oldest"]
        if oldest > SCHEMA_VERSION:
            raise SchemaError(current, SCHEMA_VERSION, oldest=oldest)

    @abstractmethod
    async def _has_schema(self, session: Session) -> bool:
        """Tell whether the version table exists."""

    async def _schema_version(self, session: Session) -> int:
        rows = await session.rows("SELECT MAX(version) AS version FROM fairlane_schema")
        return rows[0]["version"] or 0

    async def _record_version(self, session: Session, version: int) -> None:
        if version < min(WORKS_WITH):  # The table has no place for it yet.
            await session.run("INSERT INTO fairlane_schema (version) VALUES (?)", version)
            return
        await session.run(
            "INSERT INTO fairlane_schema (version, works_with) VALUES (?, ?)",
            version,
            WORKS_WITH[version],
        )

    async def _change_schema(self, session: Session, statement: str) -> None:
        await session.run(statement)

    @abstractmethod
    async def _announce(self, session: Session) -> None:
        """Tell workers about new work, if the database can do so when it commits."""

    async def _join(self, connection: object) -> Session:
        """Write in the transaction of a caller, who commits it or rolls it back.

        The caller passes a connection of the driver, or a SQLAlchemy session or connection that
        uses the same driver.
        """
        if self.sqlalchemy_driver is not None:
            connection = await driver_connection(connection, self.sqlalchemy_driver)
        return self._join_driver(connection)

    @abstractmethod
    def _join_driver(self, connection: object) -> Session:
        """Wrap a driver's connection without starting, committing or ending anything."""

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
    async def _keep_first_key_at_once(self, session: Session, *values: object) -> bool:
        """Do the same, but raise ``IdempotencyKeyBusyError`` instead of waiting.

        Nothing is saved then, and a caller's transaction stays usable.
        """

    @abstractmethod
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> list[Row]:
        """Read the committed record that ``_keep_first_key`` found."""

    @abstractmethod
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        """Hold a lock until the transaction ends so that jobs of one key commit in order."""

    async def _settle(
        self, session: Session, endings: Sequence[tuple[Job, Settlement]]
    ) -> Mapping[str, JobState]:
        """End the attempts that a worker still owns, and return the states of their jobs."""
        settlements = {job.id: settlement for job, settlement in endings}
        now, held = await self._hold(session, [job for job, _ in endings])
        ended = [
            (job, _ended(job, settlements[job.id], now, cancelled=bool(row["cancel_requested"])))
            for job, row in held
        ]
        await self._end_attempts(session, ended, now)
        return {job.id: ending.state for job, ending in ended}

    async def _succeed(
        self, session: Session, endings: Sequence[tuple[Job, Settlement]]
    ) -> Collection[str]:
        """Do the same for attempts that all succeeded, and return the ids of their jobs.

        A database may do this in one step.
        """
        return await self._settle(session, endings)

    async def _hold(
        self, session: Session, jobs: Sequence[Job]
    ) -> tuple[int, list[tuple[Job, Row]]]:
        """Lock the jobs that a worker still owns, and return the time and what may have changed."""
        rows = await session.rows(self.held_jobs, padded([job.id for job in jobs]))
        now = await self._now(session)
        valid = {
            (row["id"], row["lease_owner"], row["generation"]): row
            for row in rows
            if row["lease_expires_at"] is not None and row["lease_expires_at"] > now
        }
        return now, [(job, valid[fence(job)]) for job in jobs if fence(job) in valid]

    async def _reclaim(self, job: Job) -> JobState | None:
        """Take a job back and return its new state, or None when someone else has it."""

        async def work(session: Session) -> JobState | None:
            now = await self._now(session)
            # Locking the row first keeps a worker that is settling late out of the decision.
            expired = await session.rows(self.lost_job, *fence(job), now)
            return await self._end_lost(session, job.id, now) if expired else None

        return await self._transact(work)

    async def _end_lost(self, session: Session, job_id: str, now: int) -> JobState:
        """End the attempt of a worker that lost its lease and return the job's new state.

        The job's row is locked.
        """
        unconfirmed = await self._unfinished_steps(session, job_id)
        job = await self._load(session, job_id)
        state = state_after_lost_lease(job, effect_unconfirmed=bool(unconfirmed))
        unknown = state is JobState.UNCERTAIN
        ended = _Ended(
            state=state,
            event=JobEvent.LEASE_LOST,
            note="The worker stopped responding.",
            error_code=(ErrorCode.UNKNOWN_OUTCOME if unknown else ErrorCode.WORKER_LOST).value,
            due_at=now,
            attempts=job.attempts,
        )
        await self._end_attempts(session, [(job, ended)], now)
        return ended.state

    async def _hold_lease(self, session: Session, job: Job) -> int:
        """Lock the job's row for a worker that still owns it, and return the time."""
        now = await self._now(session)
        held = await session.run(
            "UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = ?"
            " AND state = 'running' AND lease_owner = ? AND generation = ?"
            " AND lease_expires_at > ?",
            *fence(job),
            now,
        )
        if not held:
            raise LeaseLostError(job.id)
        return now

    @for_tenant
    async def _act(
        self,
        job_id: str,
        tenant: str | None,
        check: _Check,
        change: Callable[[Session, Job, int], Awaitable[None]],
        connection: object | None,
    ) -> Job:
        """Change a job by hand if ``check`` lets it, in a transaction of its own or the caller's.

        ``change`` gets the locked job and the time.
        """

        async def work(session: Session, lock: _Lock) -> Job:
            now, job = await lock(session, job_id, tenant, check)
            await change(session, job, now)
            return await self._load(session, job.id)

        if connection is None:
            return await self._transact(partial(work, lock=self._lock_job))
        session = await self._join(connection)
        async with self._undone_if_refused(session):
            return await work(session, self._lock_for_caller)

    async def _lock_job(
        self, session: Session, job_id: str, tenant: str | None, check: _Check
    ) -> tuple[int, Job]:
        """Lock a job for an operator's action, and return the time and the job."""
        found = await session.run(
            "UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = ? AND tenant = ?",
            job_id,
            tenant_value(tenant),
        )
        if not found:
            raise JobNotFoundError(job_id, tenant=tenant)
        job = await self._load(session, job_id)
        check(job)
        return await self._now(session), job

    async def _lock_for_caller(
        self, session: Session, job_id: str, tenant: str | None, check: _Check
    ) -> tuple[int, Job]:
        """Lock a job until the caller's transaction ends, but never one that ``check`` refuses.

        The lock on a running job would keep its worker from renewing any of its leases.
        ``check`` therefore comes first. A job that a worker starts right after it is refused
        once it is locked, and ``_undone_if_refused`` lets go of it.
        """
        rows = await self._job_rows(session, job_id, tenant)
        if not rows:
            raise JobNotFoundError(job_id, tenant=tenant)
        check((await self._as_jobs(session, rows))[0])
        return await self._lock_job(session, job_id, tenant, check)

    @asynccontextmanager
    async def _undone_if_refused(self, session: Session) -> AsyncIterator[None]:
        """Undo a part of the caller's transaction, with its locks, when an error leaves it."""
        yield

    async def _job_rows(
        self, session: Session, job_id: str, tenant: str | None, *, lock: str = ""
    ) -> list[Row]:
        statement = "".join(("SELECT * FROM fairlane_jobs WHERE id = ? AND tenant = ?", lock))
        return await session.rows(statement, job_id, tenant_value(tenant))

    async def _unfinished_steps(self, session: Session, job_id: str) -> list[str]:
        rows = await session.rows(
            "SELECT name FROM fairlane_steps WHERE job_id = ? AND finished_at IS NULL", job_id
        )
        return [row["name"] for row in rows]

    async def _end_attempts(
        self, session: Session, endings: Sequence[tuple[Job, "_Ended"]], now: int
    ) -> None:
        """Leave the running state, freeing an ordering key only when its job is finished."""
        if not endings:
            return
        await session.run_each(
            "UPDATE fairlane_jobs SET state = ?, result = ?, error = ?, error_code = ?,"
            " due_at = ?, attempts = ?, finished_at = ?, active_key = ?,"
            " lease_owner = NULL, lease_expires_at = NULL, progress = COALESCE(?, progress)"
            " WHERE id = ?",
            [
                (
                    ended.state.value,
                    ended.result,
                    ended.note,
                    ended.error_code,
                    ended.due_at if ended.state is JobState.RETRYING else to_micros(job.due_at),
                    ended.attempts,
                    now if ended.state in FINISHED else None,
                    None if ended.state in FINISHED else job.submission.ordering_key,
                    None if ended.progress is None else as_text(ended.progress),
                    job.id,
                )
                for job, ended in endings
            ],
        )
        entries = []
        for job, ended in endings:
            owner = job.lease.owner if job.lease else ""
            started_at = None if job.started_at is None else to_micros(job.started_at)
            entry = _entry(
                job,
                ended.event,
                now,
                owner,
                note=ended.note,
                message=ended.message,
                started_at=started_at,
            )
            entries.append(entry)
        await session.run_each(_HISTORY_ROW, entries)

    async def _move(self, session: Session, job: Job, state: JobState, now: int) -> None:
        """Finish a job that is not running. One that counts as succeeded has no error left."""
        no_error = ", error = NULL, error_code = NULL" if state is JobState.SUCCEEDED else ""
        statement = (
            "UPDATE fairlane_jobs SET state = ?, finished_at = ?, active_key = NULL",
            no_error,
            " WHERE id = ?",
        )
        await session.run("".join(statement), state.value, now, job.id)

    async def _run_again(self, session: Session, job: Job, now: int) -> None:
        """Queue a settled job with a fresh allowance of attempts."""
        await session.run(
            "UPDATE fairlane_jobs SET state = 'waiting', due_at = ?, attempt_limit = ?,"
            " cancel_requested = 0, finished_at = NULL WHERE id = ?",
            now,
            min(job.attempts + job.submission.max_attempts, MAX_COUNT),
            job.id,
        )
        await self._announce(session)

    async def _record(
        self, session: Session, job: Job, event: JobEvent, now: int, actor: str, *, note: str | None
    ) -> None:
        await session.run(_HISTORY_ROW, *_entry(job, event, now, actor, note=note))

    async def _load(self, session: Session, job_id: str) -> Job:
        rows = await session.rows("SELECT * FROM fairlane_jobs WHERE id = ?", job_id)
        return (await self._as_jobs(session, rows))[0]

    async def _enqueue(
        self, session: Session, job: JobSubmission, keep_key: _KeepKey | None = None
    ) -> Submitted:
        keep_key = keep_key or self._keep_first_key
        job_id = str(uuid4())
        tenant = tenant_value(job.tenant)
        if job.idempotency_key is not None:
            now = await self._now(session)
            digest = fingerprint(job)
            scope = (tenant, job.kind, job.idempotency_key)
            if not await keep_key(session, *scope, digest, job_id, now):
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
        await self._remember_tenant(session, tenant, job.lane)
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
            job.lane,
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
    error_code: str | None = None
    message: str | None = None
    result: str | None = None
    progress: Progress | None = None


def _require_generation(job: Job, generation: int) -> None:
    if job.generation != generation:
        raise StaleJobError(job.id)


class _NotDelayedError(FairlaneError):
    """Undoes the lock on a job whose time has come. It never reaches the caller."""

    def __init__(self, job: Job) -> None:
        super().__init__(f"The time of job {job.id} has come.")
        self.job = job


def _unchanged(generation: int, state: JobState, target: JobState) -> _Check:
    """Refuse a job that changed since it was read, or that is not in ``state``."""

    def check(job: Job) -> None:
        _require_generation(job, generation)
        if job.state is not state:
            raise InvalidTransitionError(job.state, target)

    return check


def fence(job: Job) -> tuple[str, str, int]:
    """Identify one attempt: the job, its owner and the generation of its lease."""
    if job.lease is None:
        raise LeaseLostError(job.id)
    return job.id, job.lease.owner, job.lease.generation


def _ended(job: Job, settlement: Settlement, now: int, *, cancelled: bool) -> _Ended:
    """Work out what a settlement leaves behind."""
    state = state_after_attempt(settlement.state, cancel_requested=cancelled)
    event = EVENT_OF_STATE[state]
    return _Ended(
        state=state,
        event=event,
        note=settlement.error,
        error_code=settlement.error_code,
        message=settlement.message,
        result=settlement.result,
        progress=settlement.progress,
        due_at=now + micros(settlement.retry_after_seconds),
        # A stopping worker gives the job back as if this attempt had not begun.
        attempts=job.attempts - (event is JobEvent.RELEASED),
    )


def _entry(
    job: Job,
    event: JobEvent,
    now: int,
    actor: str,
    *,
    note: str | None,
    message: str | None = None,
    started_at: int | None = None,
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
        message,
        started_at,
    )


def as_text(progress: Progress) -> str:
    return json.dumps({"percent": progress.percent, "text": progress.text})
