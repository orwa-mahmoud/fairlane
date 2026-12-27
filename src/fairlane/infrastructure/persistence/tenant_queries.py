"""Deleting everything of one tenant, in portable SQL."""

from abc import abstractmethod
from collections.abc import Sequence
from functools import partial
from itertools import groupby
from typing import ClassVar, Final

from fairlane.domain.jobs.entities import Job, JobState, validate_name
from fairlane.domain.jobs.ports import OperatorAction
from fairlane.domain.jobs.retention import TenantDeletion
from fairlane.errors import InvalidTransitionError, JobNotFoundError
from fairlane.infrastructure.persistence.retention_queries import (
    ROWS_PER_TRANSACTION,
    delete_with_steps,
)
from fairlane.infrastructure.persistence.sql_base import Row, Session, SqlBase, for_tenant

_NOT_RUNNING: Final = (
    JobState.SCHEDULED,
    JobState.RETRYING,
    JobState.WAITING,
    JobState.UNCERTAIN,
    JobState.SUCCEEDED,
    JobState.FAILED,
    JobState.CANCELLED,
)
"""In the order a job goes through them, so that one that moves on is found again."""
_HAS_JOB: Final = "EXISTS (SELECT 1 FROM fairlane_jobs j WHERE j.id = x.job_id)"
_RUNS: Final = (
    "EXISTS (SELECT 1 FROM fairlane_jobs j WHERE j.id = x.job_id AND j.state = 'running')"
)
_COUNTS: Final = {
    "jobs": "fairlane_jobs x WHERE x.tenant = ? AND x.state <> 'running'",
    "steps": "fairlane_jobs j JOIN fairlane_steps x ON x.job_id = j.id"
    " WHERE j.tenant = ? AND j.state <> 'running'",
    "history": f"fairlane_history x WHERE x.tenant = ? AND NOT {_RUNS}",
    "keys": f"fairlane_idempotency_keys x WHERE x.tenant = ? AND NOT {_RUNS}",
    "schedules": "fairlane_schedules x WHERE x.tenant = ?",
    "events": "fairlane_events x WHERE x.tenant = ?",
    "refused": "fairlane_refused_messages x WHERE x.tenant = ?",
    "left": "fairlane_jobs x WHERE x.tenant = ? AND x.state = 'running'",
}
"""Where to count each number of a ``TenantDeletion``."""


class TenantQueries(SqlBase):
    """Counts and deletes all rows of a tenant."""

    held_jobs: ClassVar[str]

    @abstractmethod
    async def cancel(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int | None = None,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Job:
        """Cancel a job, or ask its worker to stop it."""

    @abstractmethod
    async def _remember_tenant(self, session: Session, tenant: str, lane: str) -> None:
        """Insert a tenant and lane that have no row yet."""

    @for_tenant
    async def preview_tenant_deletion(self, tenant: str) -> TenantDeletion:
        validate_name("tenant", tenant)
        counts: dict[str, int] = {}
        for name, rows_of in _COUNTS.items():
            count = " ".join(("SELECT COUNT(*) AS found FROM", rows_of))
            async with self._read() as session:
                rows = await session.rows(count, tenant)
            counts[name] = rows[0]["found"]
        return TenantDeletion(**counts)

    @for_tenant
    async def delete_tenant(self, tenant: str, *, action: OperatorAction) -> TenantDeletion:
        validate_name("tenant", tenant)
        # Schedules go first, because they submit new jobs. The jobs that wait go before the
        # running ones are asked to stop, so that none of them starts in the freed place.
        schedules = await self._delete_schedules(tenant)
        jobs, steps = await self._delete_jobs(tenant)
        await self._stop_running(tenant, action)
        ended_jobs, ended_steps = await self._delete_jobs(tenant)
        history = await self._delete_history(tenant)
        events = await self._delete_rows_of(tenant, "fairlane_events")
        refused = await self._delete_rows_of(tenant, "fairlane_refused_messages")
        keys = await self._delete_keys(tenant)
        return TenantDeletion(
            jobs=jobs + ended_jobs,
            steps=steps + ended_steps,
            history=history,
            keys=keys,
            schedules=schedules,
            events=events,
            refused=refused,
            left=await self._forget_tenant(tenant),
        )

    async def _delete_schedules(self, tenant: str) -> int:
        async def work(session: Session) -> int:
            return await session.run("DELETE FROM fairlane_schedules WHERE tenant = ?", tenant)

        return await self._transact(work)

    async def _delete_jobs(self, tenant: str) -> tuple[int, int]:
        """Delete the jobs that no worker runs. Return how many, and how many steps they had."""
        jobs = steps = 0
        for state in _NOT_RUNNING:
            last = 0
            while found := await self._batch(
                "SELECT id, sequence FROM fairlane_jobs WHERE tenant = ? AND state = ?"
                " AND sequence > ? ORDER BY sequence LIMIT ?",
                tenant,
                state.value,
                last,
            ):
                last = found[-1]["sequence"]
                gone = await self._delete_unless_running(tuple(row["id"] for row in found))
                jobs, steps = jobs + gone[0], steps + gone[1]
        return jobs, steps

    async def _delete_unless_running(self, job_ids: tuple[str, ...]) -> tuple[int, int]:
        async def work(session: Session) -> tuple[int, int]:
            locked = await session.rows(self.held_jobs, job_ids)
            # A worker may have started one since it was found. Only a running job has an owner.
            chosen = tuple(row["id"] for row in locked if row["lease_owner"] is None)
            return await delete_with_steps(session, chosen)

        return await self._transact(work)

    async def _stop_running(self, tenant: str, action: OperatorAction) -> None:
        """Ask the workers to stop the tenant's jobs. A job whose worker is lost ends at once."""
        async with self._read() as session:
            now = await self._now(session)
            running = await session.rows(
                "SELECT id, cancel_requested, lease_expires_at FROM fairlane_jobs"
                " WHERE tenant = ? AND state = 'running' ORDER BY sequence",
                tenant,
            )
        for row in running:
            if row["cancel_requested"] and row["lease_expires_at"] > now:
                continue  # Its worker knows already.
            try:
                await self.cancel(row["id"], tenant=tenant, action=action)
            except (InvalidTransitionError, JobNotFoundError):
                continue  # It ended since it was found, which is all that was wanted.

    async def _delete_history(self, tenant: str) -> int:
        """Delete the history of jobs that are gone."""
        return await self._delete_rows_of(tenant, "fairlane_history", f"AND NOT {_HAS_JOB}")

    async def _delete_rows_of(self, tenant: str, table: str, also: str = "") -> int:
        """Delete a tenant's rows of a table that has a sequence, going through it once."""
        deleted = last = 0
        find = " ".join(
            (
                "SELECT x.sequence FROM",
                table,
                "x WHERE x.tenant = ?",
                also,
                "AND x.sequence > ? ORDER BY x.sequence LIMIT ?",
            )
        )
        delete = " ".join(("DELETE FROM", table, "WHERE sequence IN (?)"))
        while found := await self._batch(find, tenant, last):
            sequences = tuple(row["sequence"] for row in found)
            last = sequences[-1]
            deleted += await self._transact(partial(_run, statement=delete, value=sequences))
        return deleted

    async def _delete_keys(self, tenant: str) -> int:
        """Delete the idempotency keys of jobs that are gone."""
        deleted = 0
        find = " ".join(
            (
                "SELECT x.kind, x.idempotency_key FROM fairlane_idempotency_keys x"
                " WHERE x.tenant = ? AND NOT",
                _HAS_JOB,
                "ORDER BY x.kind, x.idempotency_key LIMIT ?",
            )
        )
        # The condition is repeated, because the key may belong to a new job by now.
        delete = " ".join(
            (
                self.delete_from("fairlane_idempotency_keys"),
                "WHERE x.tenant = ? AND x.kind = ? AND x.idempotency_key IN (?) AND NOT",
                _HAS_JOB,
            )
        )
        while found := await self._batch(find, tenant):

            async def work(session: Session, rows: Sequence[Row] = found) -> int:
                gone = 0
                for kind, same_kind in groupby(rows, key=lambda row: row["kind"]):
                    keys = tuple(row["idempotency_key"] for row in same_kind)
                    gone += await session.run(delete, tenant, kind, keys)
                return gone

            deleted += await self._transact(work)
        return deleted

    async def _forget_tenant(self, tenant: str) -> int:
        """Forget its limits, and its turns unless it still has jobs. Return how many those are."""
        delete = " ".join(
            (
                self.delete_from("fairlane_tenants"),
                "WHERE x.tenant = ? AND NOT EXISTS"
                " (SELECT 1 FROM fairlane_jobs j WHERE j.tenant = x.tenant)",
            )
        )

        async def forget(session: Session) -> None:
            await session.run(delete, tenant)
            await session.run("DELETE FROM fairlane_worker_tenants WHERE tenant = ?", tenant)

        async def count(session: Session) -> int:
            lanes = await session.rows(
                "SELECT lane, COUNT(*) AS jobs FROM fairlane_jobs WHERE tenant = ? GROUP BY lane",
                tenant,
            )
            for row in lanes:
                # Workers find a job through this row, and one may have come at the same moment.
                await self._remember_tenant(session, tenant, row["lane"])
            return sum(row["jobs"] for row in lanes)

        await self._transact(forget)
        return await self._transact(count)

    async def _batch(self, sql: str, *values: object) -> list[Row]:
        """Read one batch, outside the transaction that deletes it, which so stays short."""
        async with self._read() as session:
            return await session.rows(sql, *values, ROWS_PER_TRANSACTION)

    @abstractmethod
    def delete_from(self, table: str) -> str:
        """Start a DELETE that calls its table ``x``."""


async def _run(session: Session, *, statement: str, value: object) -> int:
    return await session.run(statement, value)
