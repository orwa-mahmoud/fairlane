"""Schedules in portable SQL."""

import logging
from abc import abstractmethod
from collections.abc import Sequence

from fairlane.domain.jobs.entities import All, JobSubmission, Lane
from fairlane.domain.jobs.ports import Submitted
from fairlane.domain.schedules.entities import Missed, Schedule, StoredSchedule
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    IdempotencyConflictError,
    ScheduleNotFoundError,
    StoreConflictError,
)
from fairlane.infrastructure.persistence.schema import from_micros, to_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    demand,
    only,
    tenant_name,
    tenant_value,
)

logger = logging.getLogger("fairlane.store")


class ScheduleQueries(SqlBase):
    """Stores schedules and submits their jobs."""

    @abstractmethod
    async def _enqueue(self, session: Session, job: JobSubmission) -> Submitted:
        """Store one job in the session's transaction."""

    async def put_schedule(self, schedule: Schedule) -> StoredSchedule:
        async def work(session: Session) -> StoredSchedule:
            job, rule = schedule.submission, schedule.recurrence
            tenant = tenant_value(job.tenant)
            now = from_micros(await self._now(session))
            found = await self._lock_schedule(session, schedule.name, tenant)
            if found is None or found.schedule.recurrence != rule:
                next_run_at = schedule.next_run(now)
            else:
                next_run_at = found.next_run_at
            if found is not None:
                await session.run(
                    "DELETE FROM fairlane_schedules WHERE tenant = ? AND name = ?",
                    tenant,
                    schedule.name,
                )
            paused = schedule.paused if found is None else found.schedule.paused
            try:
                await session.run(
                    "INSERT INTO fairlane_schedules (tenant, name, cron_rule, zone, missed, kind,"
                    " payload_version, payload, lane, priority, cpu_millicores, memory_mib,"
                    " processes, max_attempts, ordering_key, paused, next_run_at, owner)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    tenant,
                    schedule.name,
                    rule.rule,
                    rule.zone,
                    schedule.missed.value,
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
                    int(paused),
                    to_micros(next_run_at),
                    job.owner,
                )
            except DuplicateRowError as exc:
                raise StoreConflictError("The schedule was created at the same moment.") from exc
            return await self._load_schedule(session, schedule.name, tenant)

        return await self._transact(work)

    async def schedules(
        self, *, tenant: str | All | None, owner: str | None
    ) -> Sequence[StoredSchedule]:
        condition, chosen = only(tenant=tenant, owner=owner)
        wanted = "".join(
            ("SELECT * FROM fairlane_schedules WHERE 1 = 1", condition, " ORDER BY tenant, name")
        )
        async with self._read() as session:
            rows = await session.rows(wanted, *chosen)
        return [_schedule(row) for row in rows]

    async def pause_schedule(
        self, name: str, *, tenant: str | None, paused: bool
    ) -> StoredSchedule:
        stored = tenant_value(tenant)

        async def work(session: Session) -> StoredSchedule:
            found = await self._lock_schedule(session, name, stored)
            if found is None:
                raise ScheduleNotFoundError(name, tenant=tenant)
            next_run_at = found.next_run_at
            if found.schedule.paused and not paused:
                next_run_at = found.schedule.next_run(from_micros(await self._now(session)))
            await session.run(
                "UPDATE fairlane_schedules SET paused = ?, next_run_at = ?"
                " WHERE tenant = ? AND name = ?",
                int(paused),
                to_micros(next_run_at),
                stored,
                name,
            )
            return await self._load_schedule(session, name, stored)

        return await self._transact(work)

    async def delete_schedule(self, name: str, *, tenant: str | None) -> None:
        async def work(session: Session) -> int:
            return await session.run(
                "DELETE FROM fairlane_schedules WHERE tenant = ? AND name = ?",
                tenant_value(tenant),
                name,
            )

        if not await self._transact(work):
            raise ScheduleNotFoundError(name, tenant=tenant)

    async def run_schedules(self, *, limit: int) -> float | None:
        async with self._read() as session:
            now = await self._now(session)
            due = await session.rows(
                "SELECT tenant, name FROM fairlane_schedules WHERE paused = 0"
                " AND next_run_at <= ? ORDER BY next_run_at, tenant, name LIMIT ?",
                now,
                limit,
            )
        for row in due:
            try:
                await self._run_schedule(row["name"], row["tenant"])
            except ConfigurationError:
                # For example a zone that this host has no data for. The others still run.
                logger.exception("Schedule %s cannot run on this host.", row["name"])
        async with self._read() as session:
            upcoming = await session.rows(
                "SELECT MIN(next_run_at) AS next_run_at FROM fairlane_schedules"
                " WHERE paused = 0 AND next_run_at > ?",
                now,
            )
        next_run_at = upcoming[0]["next_run_at"]
        return None if next_run_at is None else (next_run_at - now) / 1_000_000

    async def _run_schedule(self, name: str, tenant: str) -> None:
        async def work(session: Session) -> None:
            # The lock makes competing workers wait, and the fresh row shows what they changed.
            found = await self._lock_schedule(session, name, tenant)
            now = from_micros(await self._now(session))
            if found is None or found.schedule.paused or found.next_run_at > now:
                return
            for job in found.schedule.due(found.next_run_at, now):
                try:
                    await self._enqueue(session, job)
                except IdempotencyConflictError:
                    # The clock went back over a run that was submitted with other content.
                    logger.warning("Schedule %s already ran at %s.", name, job.due_at)
            await session.run(
                "UPDATE fairlane_schedules SET next_run_at = ? WHERE tenant = ? AND name = ?",
                to_micros(found.schedule.next_run(now)),
                tenant,
                name,
            )

        await self._transact(work)

    async def _lock_schedule(
        self, session: Session, name: str, tenant: str
    ) -> StoredSchedule | None:
        locked = await session.run(
            "UPDATE fairlane_schedules SET revision = revision + 1 WHERE tenant = ? AND name = ?",
            tenant,
            name,
        )
        return await self._load_schedule(session, name, tenant) if locked else None

    async def _load_schedule(self, session: Session, name: str, tenant: str) -> StoredSchedule:
        rows = await session.rows(
            "SELECT * FROM fairlane_schedules WHERE tenant = ? AND name = ?", tenant, name
        )
        return _schedule(rows[0])


def _schedule(row: Row) -> StoredSchedule:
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
        ordering_key=row["ordering_key"],
    )
    schedule = Schedule(
        name=row["name"],
        recurrence=Recurrence.parse(row["cron_rule"], row["zone"]),
        submission=submission,
        missed=Missed(row["missed"]),
        paused=bool(row["paused"]),
    )
    return StoredSchedule(schedule=schedule, next_run_at=from_micros(row["next_run_at"]))
