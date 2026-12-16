"""The job store in portable SQL.

Statements use ``?`` for values. An adapter supplies sessions, its clock and the few statements
that databases write differently.
"""

from abc import ABC, abstractmethod
from asyncio import sleep
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, ClassVar, Final, Protocol
from uuid import uuid4

from fairlane import _jitter
from fairlane.domain.idempotency.entities import fingerprint
from fairlane.domain.jobs.entities import (
    HistoryEntry,
    Job,
    JobEvent,
    JobState,
    JobSubmission,
    Lane,
    Lease,
    Outcome,
    Resolution,
)
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.jobs.policies import (
    FINISHED,
    RESOLVED_STATE,
    require_transition,
    state_after_lost_lease,
)
from fairlane.domain.jobs.ports import (
    Clock,
    OperatorAction,
    ReadyWork,
    Settlement,
    Step,
    Submitted,
    WorkFilter,
)
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.resources import Resources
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
from fairlane.infrastructure.persistence.schema import (
    SCHEMA_VERSION,
    TypeNames,
    from_micros,
    statements,
    to_micros,
)

type Row = Mapping[str, Any]

TENANTS_PER_ROUND: Final = 50
"""Tenants considered per lane and round, longest without a start first."""
JOBS_PER_TENANT: Final = 8
"""Jobs considered per tenant and lane by priority. The oldest one is always added."""
DUE_PER_ROUND: Final = 500
"""Delayed jobs made ready per round."""
MAX_PARAMETERS: Final = 2000
"""Values bound per statement. SQL Server accepts 2,100."""
TRANSACTION_TRIES: Final = 4
"""How often a transaction that the database undid is run."""

_ITS_TURN: Final = (
    " AND (j.ordering_key IS NULL OR j.active_key IS NOT NULL OR ("
    "NOT EXISTS (SELECT 1 FROM fairlane_jobs a"
    " WHERE a.tenant = j.tenant AND a.active_key = j.ordering_key)"
    " AND NOT EXISTS (SELECT 1 FROM fairlane_jobs e WHERE e.tenant = j.tenant"
    " AND e.ordering_key = j.ordering_key AND e.state = 'waiting'"
    " AND e.sequence < j.sequence)))"
)
"""A job with an ordering key starts once no earlier one is waiting and none is unfinished."""

_SETTLED_EVENT: Final = {
    JobState.SUCCEEDED: JobEvent.SUCCEEDED,
    JobState.RETRYING: JobEvent.RETRYING,
    JobState.FAILED: JobEvent.FAILED,
    JobState.CANCELLED: JobEvent.CANCELLED,
    JobState.UNCERTAIN: JobEvent.UNCERTAIN,
    JobState.WAITING: JobEvent.RELEASED,
}
_CANDIDATES: Final = (
    "SELECT * FROM (SELECT j.id, j.sequence, j.tenant, j.lane, j.priority, j.due_at,"
    " j.cpu_millicores, j.memory_mib, j.processes, j.ordering_key FROM fairlane_jobs j"
    " WHERE j.state = 'waiting' AND j.lane = ? AND j.tenant = ?"
    " AND j.cpu_millicores <= ? AND j.memory_mib <= ? AND j.processes <= ?"
)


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


class Session(Protocol):
    """One connection, used for the length of one transaction."""

    async def run(self, sql: str, *values: object) -> int:
        """Execute a statement and return how many rows it changed."""
        ...

    async def rows(self, sql: str, *values: object) -> list[Row]: ...


class SqlStore(ABC):
    """Job storage over any database that provides sessions."""

    types: ClassVar[TypeNames]
    claimable_job: ClassVar[str] = claimable_job()
    """Finds a job to claim. Databases with row locks skip a job another worker is claiming."""

    def __init__(self, clock: Clock | None = None) -> None:
        self._clock = clock

    async def enqueue(
        self, submission: JobSubmission, *, connection: object | None = None
    ) -> Submitted:
        if connection is not None:
            return await self._enqueue(self._join(connection), submission)
        return await self._transact(lambda session: self._enqueue(session, submission))

    async def get(self, job_id: str, *, tenant: str) -> Job | None:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE id = ? AND tenant = ?", job_id, tenant
            )
        return _job(rows[0]) if rows else None

    async def ready(self, work: WorkFilter) -> ReadyWork:
        async with self._read() as session:
            now = await self._now(session)
            due = await session.rows(
                "SELECT sequence FROM fairlane_jobs WHERE state IN ('scheduled', 'retrying')"
                " AND due_at <= ? ORDER BY due_at, sequence LIMIT ?",
                now,
                DUE_PER_ROUND,
            )
        if due:
            await self._make_ready(sorted(row["sequence"] for row in due), now)
        async with self._read() as session:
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
            running={(row["tenant"], Lane(row["lane"])): row["jobs"] for row in running},
            last_started={
                (row["tenant"], Lane(row["lane"])): from_micros(row["last_started_at"])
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
                    now + _micros(lease_seconds),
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
            state, event = settlement.state, _SETTLED_EVENT[settlement.state]
            if current.cancel_requested and state in (JobState.RETRYING, JobState.WAITING):
                state, event = JobState.CANCELLED, JobEvent.CANCELLED
            ended = _Ended(
                state=state,
                event=event,
                note=settlement.error,
                result=settlement.result,
                due_at=now + _micros(settlement.retry_after_seconds),
                # A stopping worker gives the job back as if this attempt had not begun.
                attempts=job.attempts - (event is JobEvent.RELEASED),
            )
            await self._end_attempt(session, current, ended, now)

        await self._transact(work)

    async def reclaim(self, *, limit: int) -> Sequence[str]:
        async with self._read() as session:
            now = await self._now(session)
            expired = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE state = 'running' AND lease_expires_at <= ?"
                " ORDER BY lease_expires_at, sequence LIMIT ?",
                now,
                limit,
            )
        return [job.id for job in map(_job, expired) if await self._reclaim(job)]

    async def cancel(self, job_id: str, *, tenant: str, action: OperatorAction) -> Job:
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
        async with self._read() as session:
            rows = await session.rows(
                "SELECT id FROM fairlane_jobs"
                " WHERE state = 'running' AND cancel_requested = 1 AND lease_owner = ?",
                owner,
            )
        return [row["id"] for row in rows]

    async def retry(
        self, job_id: str, *, tenant: str, generation: int, action: OperatorAction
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
        tenant: str,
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

    async def history(self, job_id: str, *, tenant: str) -> Sequence[HistoryEntry]:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT * FROM fairlane_history WHERE job_id = ? AND tenant = ? ORDER BY sequence",
                job_id,
                tenant,
            )
        return [
            HistoryEntry(
                at=from_micros(row["at"]),
                event=JobEvent(row["event"]),
                generation=row["generation"],
                attempt=row["attempt"],
                actor=row["actor"],
                note=row["note"],
                started_at=_instant(row["started_at"]),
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

    async def _schema_version(self, session: Session) -> int:
        rows = await session.rows("SELECT MAX(version) AS version FROM fairlane_schema")
        return rows[0]["version"] or 0

    async def _change_schema(self, session: Session, statement: str) -> None:
        await session.run(statement)

    @abstractmethod
    async def _announce(self, session: Session) -> None:
        """Tell workers about new work, if the database can do so when it commits."""

    @abstractmethod
    def _read(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection for reading."""

    @abstractmethod
    def _write(self, *, urgent: bool = False) -> AbstractAsyncContextManager[Session]:
        """Lend a connection inside a transaction that commits on success.

        Urgent transactions use a connection that ordinary work cannot take.
        """

    @abstractmethod
    def _join(self, connection: object) -> Session:
        """Wrap a caller's connection without starting, committing or ending anything."""

    @abstractmethod
    async def _database_now(self, session: Session) -> int:
        """Read the database host's clock in microseconds."""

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

    async def _now(self, session: Session) -> int:
        if self._clock is not None:
            return to_micros(self._clock())
        return await self._database_now(session)

    async def _transact[T](
        self, work: Callable[[Session], Awaitable[T]], *, urgent: bool = False
    ) -> T:
        """Run work in its own transaction, repeating it when the database undid it whole.

        Only transactions the store owns are repeated. A lost connection is never retried here,
        because its commit may have succeeded.
        """
        for _ in range(TRANSACTION_TRIES - 1):
            try:
                async with self._write(urgent=urgent) as session:
                    return await work(session)
            except StoreConflictError:
                await sleep(_jitter.between(0.005, 0.05))
        async with self._write(urgent=urgent) as session:
            return await work(session)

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
                "SELECT t.tenant, t.lane, t.last_started_at FROM fairlane_tenants t"
                " WHERE t.lane = ? AND EXISTS (SELECT 1 FROM fairlane_jobs j"
                " WHERE j.state = 'waiting' AND j.lane = t.lane AND j.tenant = t.tenant)"
                " ORDER BY t.last_started_at, t.tenant LIMIT ?",
                lane.value,
                TENANTS_PER_ROUND,
            )
        return tenants

    async def _candidates(
        self, session: Session, work: WorkFilter, tenants: Sequence[Row]
    ) -> list[Candidate]:
        if not work.kinds:
            return []
        handled = " OR ".join(["j.kind = ? AND j.payload_version = ?"] * len(work.kinds))
        eligible = _CANDIDATES + " AND (" + handled + ")" + _ITS_TURN
        urgent = eligible + " ORDER BY j.priority DESC, j.sequence LIMIT ?) bounded"
        oldest = eligible + " ORDER BY j.sequence LIMIT ?) bounded"
        kinds = [part for kind in work.kinds for part in kind]
        found = {}
        for batch in _batches(tenants, 2 * (len(kinds) + 6)):
            values: list[object] = []
            for row in batch:
                most = work.lanes[Lane(row["lane"])]
                limits = (most.cpu_millicores, most.memory_mib, most.processes)
                shared = (row["lane"], row["tenant"], *limits, *kinds)
                values += [*shared, JOBS_PER_TENANT, *shared, 1]
            sql = " UNION ALL ".join([urgent, oldest] * len(batch))
            for row in await session.rows(sql, *values):
                found[row["id"]] = _candidate(row)
        return list(found.values())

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
            " lease_expires_at = ?, started_at = ?"
            " WHERE id = ? AND state = 'waiting' AND generation = ?",
            owner,
            now + _micros(lease_seconds),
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
        self, session: Session, job_id: str, tenant: str, generation: int | None = None
    ) -> tuple[int, Job]:
        """Lock a job for an operator's action, refusing one that changed since it was read."""
        found = await session.run(
            "UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = ? AND tenant = ?",
            job_id,
            tenant,
        )
        if not found:
            raise JobNotFoundError(job_id)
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
            " finished_at = ?, active_key = ?, lease_owner = NULL, lease_expires_at = NULL"
            " WHERE id = ?",
            ended.state.value,
            ended.result,
            ended.note,
            due_at,
            ended.attempts,
            now if finished else None,
            None if finished else job.submission.ordering_key,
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
            job.submission.tenant,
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
        now = await self._now(session)
        if job.idempotency_key is not None:
            digest = fingerprint(job)
            scope = (job.tenant, job.kind, job.idempotency_key)
            if not await self._keep_first_key(session, *scope, digest, job_id, now):
                existing = await self._existing_key(session, *scope)
                if not existing:
                    raise StoreConflictError("The idempotency key expired at the same moment.")
                original = existing[0]["job_id"]
                if existing[0]["fingerprint"] != digest:
                    raise IdempotencyConflictError(job.idempotency_key, original)
                return Submitted(job_id=original, replayed=True)
        await self._remember_tenant(session, job.tenant, job.lane.value)
        if job.ordering_key is not None:
            await self._lock_ordering_key(session, job.tenant, job.ordering_key)
        due = now if job.due_at is None else to_micros(job.due_at)
        state = JobState.SCHEDULED if due > now else JobState.WAITING
        await session.run(
            "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane,"
            " priority, cpu_millicores, memory_mib, processes, max_attempts, ordering_key,"
            " idempotency_key, scheduled_for, state, due_at, created_at, attempt_limit)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            job_id,
            job.tenant,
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


class _NotClaimableError(Exception):
    """Undoes a claim that lost a race."""


def expand(sql: str, values: Sequence[object]) -> tuple[str, list[object]]:
    """Give each tuple value as many placeholders as it has members, for ``IN (?)``."""
    parts = sql.split("?")
    flat: list[object] = []
    text = parts[0]
    for value, following in zip(values, parts[1:], strict=True):
        members = value if isinstance(value, tuple) else (value,)
        flat += members
        text += ", ".join(["?"] * len(members)) + following
    return text, flat


def _batches(rows: Sequence[Row], parameters_each: int) -> Iterator[Sequence[Row]]:
    size = max(1, MAX_PARAMETERS // parameters_each)
    for start in range(0, len(rows), size):
        yield rows[start : start + size]


def _micros(seconds: float) -> int:
    return timedelta(seconds=seconds) // timedelta(microseconds=1)


def _fence(job: Job) -> tuple[str, str, int]:
    """Identify one attempt: the job, its owner and the generation of its lease."""
    if job.lease is None:
        raise LeaseLostError(job.id)
    return job.id, job.lease.owner, job.lease.generation


def _candidate(row: Row) -> Candidate:
    return Candidate(
        job_id=row["id"],
        sequence=row["sequence"],
        tenant=row["tenant"],
        lane=Lane(row["lane"]),
        demand=_demand(row),
        ready_at=from_micros(row["due_at"]),
        priority=row["priority"],
        ordering_key=row["ordering_key"],
    )


def _instant(value: int | None) -> datetime | None:
    return None if value is None else from_micros(value)


def _job(row: Row) -> Job:
    submission = JobSubmission(
        tenant=row["tenant"],
        kind=row["kind"],
        payload=row["payload"],
        payload_version=row["payload_version"],
        lane=Lane(row["lane"]),
        priority=row["priority"],
        demand=_demand(row),
        max_attempts=row["max_attempts"],
        due_at=_instant(row["scheduled_for"]),
        ordering_key=row["ordering_key"],
        idempotency_key=row["idempotency_key"],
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
        started_at=_instant(row["started_at"]),
        finished_at=_instant(row["finished_at"]),
        outcome=Outcome(result=row["result"], error=row["error"]),
    )


def _demand(row: Row) -> Resources:
    return Resources(
        cpu_millicores=row["cpu_millicores"],
        memory_mib=row["memory_mib"],
        tasks=1,
        processes=row["processes"],
    )
