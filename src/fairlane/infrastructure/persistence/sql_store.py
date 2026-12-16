"""The job store in portable SQL.

Statements use ``?`` for values. An adapter supplies sessions, its clock and the few statements
that databases write differently.
"""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager
from typing import Any, Protocol
from uuid import uuid4

from fairlane.domain.idempotency.entities import fingerprint
from fairlane.domain.jobs.entities import (
    Job,
    JobState,
    JobSubmission,
    Lane,
    Lease,
    Outcome,
)
from fairlane.domain.jobs.ports import Clock, Submitted
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import IdempotencyConflictError
from fairlane.infrastructure.persistence.schema import from_micros, to_micros

type Row = Mapping[str, Any]


class Session(Protocol):
    """One connection, used for the length of one transaction."""

    async def run(self, sql: str, *values: object) -> int:
        """Execute a statement and return how many rows it changed."""
        ...

    async def rows(self, sql: str, *values: object) -> list[Row]: ...


class SqlStore(ABC):
    """Job storage over any database that provides sessions."""

    def __init__(self, clock: Clock | None = None) -> None:
        self._clock = clock

    async def enqueue(
        self, submission: JobSubmission, *, connection: object | None = None
    ) -> Submitted:
        if connection is not None:
            return await self._enqueue(self._join(connection), submission)
        async with self._write() as session:
            return await self._enqueue(session, submission)

    async def get(self, job_id: str, *, tenant: str) -> Job | None:
        async with self._read() as session:
            rows = await session.rows(
                "SELECT * FROM fairlane_jobs WHERE id = ? AND tenant = ?", job_id, tenant
            )
        return _job(rows[0]) if rows else None

    @abstractmethod
    async def migrate(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    def _read(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection for reading."""

    @abstractmethod
    def _write(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection inside a transaction that commits on success."""

    @abstractmethod
    def _join(self, connection: object) -> Session:
        """Wrap a caller's connection without starting, committing or ending anything."""

    @abstractmethod
    async def _database_now(self, session: Session) -> int:
        """Read the database host's clock in microseconds."""

    @abstractmethod
    async def _keep_first_key(self, session: Session, *values: object) -> bool:
        """Insert an idempotency record, or return False when its key exists.

        Waits for a concurrent transaction that is inserting the same key. Any other failure is
        raised.
        """

    @abstractmethod
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> Row:
        """Read the committed record that ``_keep_first_key`` found."""

    @abstractmethod
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        """Hold a lock until the transaction ends so that jobs of one key commit in order."""

    async def _now(self, session: Session) -> int:
        if self._clock is not None:
            return to_micros(self._clock())
        return await self._database_now(session)

    async def _enqueue(self, session: Session, job: JobSubmission) -> Submitted:
        job_id = str(uuid4())
        now = await self._now(session)
        if job.idempotency_key is not None:
            digest = fingerprint(job)
            scope = (job.tenant, job.kind, job.idempotency_key)
            if not await self._keep_first_key(session, *scope, digest, job_id, now):
                existing = await self._existing_key(session, *scope)
                if existing["fingerprint"] != digest:
                    raise IdempotencyConflictError(job.idempotency_key, existing["job_id"])
                return Submitted(job_id=existing["job_id"], replayed=True)
        if job.ordering_key is not None:
            await self._lock_ordering_key(session, job.tenant, job.ordering_key)
        due = now if job.due_at is None else to_micros(job.due_at)
        state = JobState.SCHEDULED if due > now else JobState.WAITING
        await session.run(
            "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane,"
            " priority, cpu_millicores, memory_mib, processes, max_attempts, ordering_key,"
            " idempotency_key, scheduled_for, state, due_at, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
        )
        return Submitted(job_id=job_id, replayed=False)


def _job(row: Row) -> Job:
    scheduled_for, finished_at = row["scheduled_for"], row["finished_at"]
    submission = JobSubmission(
        tenant=row["tenant"],
        kind=row["kind"],
        payload=row["payload"],
        payload_version=row["payload_version"],
        lane=Lane(row["lane"]),
        priority=row["priority"],
        demand=_demand(row),
        max_attempts=row["max_attempts"],
        due_at=None if scheduled_for is None else from_micros(scheduled_for),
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
        generation=row["generation"],
        lease=lease,
        cancel_requested=bool(row["cancel_requested"]),
        finished_at=None if finished_at is None else from_micros(finished_at),
        outcome=Outcome(result=row["result"], error=row["error"]),
    )


def _demand(row: Row) -> Resources:
    return Resources(
        cpu_millicores=row["cpu_millicores"],
        memory_mib=row["memory_mib"],
        tasks=1,
        processes=row["processes"],
    )
