"""Schedules in portable SQL."""

import logging
from abc import abstractmethod
from collections.abc import Sequence
from dataclasses import replace
from typing import Final, Literal

from fairlane.domain.jobs.entities import All, Job, JobEvent, JobSubmission, Publish
from fairlane.domain.jobs.ports import Clock, OperatorAction, Submitted
from fairlane.domain.schedules.entities import Missed, Schedule, StoredSchedule
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    IdempotencyConflictError,
    ScheduleConflictError,
    ScheduleNotFoundError,
    StoreBusyError,
    StoreConflictError,
)
from fairlane.infrastructure.persistence.schema import from_micros, to_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    acting_for,
    demand,
    for_tenant,
    only,
    tenant_name,
    tenant_value,
)

logger = logging.getLogger("fairlane.store")

HELD_UP_PAUSE_SECONDS: Final = 1.0
"""When to try a schedule again that another transaction held up."""


class ScheduleQueries(SqlBase):
    """Stores schedules and submits their jobs."""

    def __init__(self, clock: Clock | None = None) -> None:
        super().__init__(clock)
        self._cannot_run: set[tuple[str, str]] = set()
        """The schedules that failed when they were last due, by tenant and name."""

    @abstractmethod
    async def _enqueue(self, session: Session, job: JobSubmission) -> Submitted:
        """Store one job in the session's transaction."""

    @abstractmethod
    async def _load(self, session: Session, job_id: str) -> Job:
        """Read one job."""

    @abstractmethod
    async def _record(
        self, session: Session, job: Job, event: JobEvent, now: int, actor: str, *, note: str | None
    ) -> None:
        """Add an entry to a job's history."""

    async def _lock_schedules_of(self, session: Session, tenant: str) -> None:
        """Keep apart the transactions that change a schedule and go through all of a tenant's.

        A database does nothing here when it only waits for the rows that such a one matches.
        """

    async def put_schedule(self, schedule: Schedule) -> StoredSchedule:
        async def work(session: Session) -> StoredSchedule:
            tenant = tenant_value(schedule.submission.tenant)
            await self._lock_schedules_of(session, tenant)
            now = from_micros(await self._now(session))
            found = await self._lock_schedule(session, schedule.name, tenant)
            stored = StoredSchedule(schedule=schedule, next_run_at=schedule.next_run(now))
            if found is None:
                try:
                    await self._insert_schedule(session, stored)
                except DuplicateRowError as exc:
                    raise StoreConflictError(
                        "The schedule was created at the same moment."
                    ) from exc
            else:
                values = _values(_put_over(found, stored))
                await self._write_schedules(session, values, "name", schedule.name, tenant)
            await self._write_schedules(
                session, _job_values(schedule), "copy_of", schedule.name, tenant
            )
            return await self._load_schedule(session, schedule.name, tenant)

        with acting_for(schedule.submission.tenant):
            return await self._transact(work)

    @for_tenant
    async def change_schedule(
        self, name: str, *, tenant: str | None, recurrence: Recurrence | None
    ) -> StoredSchedule:
        async def work(session: Session) -> StoredSchedule:
            stored = tenant_value(tenant)
            await self._lock_schedules_of(session, stored)
            found = await self._lock_schedule(session, name, stored)
            if found is None:
                raise ScheduleNotFoundError(name, tenant=tenant)
            current = found.schedule.recurrence
            # An operator's own schedule has no other times to go back to.
            app = None if found.copy_of else found.app_recurrence or current
            wanted = recurrence or app or current
            if wanted == current:
                return found
            await self._refuse_same_times(session, stored, found.copy_of or name, name, wanted)
            changed = replace(found.schedule, recurrence=wanted)
            now = from_micros(await self._now(session))
            kept = None if app == wanted else app
            await session.run(
                "UPDATE fairlane_schedules SET cron_rule = ?, zone = ?, app_rule = ?,"
                " app_zone = ?, next_run_at = ? WHERE tenant = ? AND name = ?",
                wanted.rule,
                wanted.zone,
                kept and kept.rule,
                kept and kept.zone,
                to_micros(changed.next_run(now)),
                stored,
                name,
            )
            return await self._load_schedule(session, name, stored)

        return await self._transact(work)

    @for_tenant
    async def add_schedule(
        self, name: str, *, tenant: str | None, copy_of: str, recurrence: Recurrence
    ) -> StoredSchedule:
        async def work(session: Session) -> StoredSchedule:
            stored = tenant_value(tenant)
            await self._lock_schedules_of(session, stored)
            found = await self._lock_schedule(session, copy_of, stored)
            if found is None:
                raise ScheduleNotFoundError(copy_of, tenant=tenant)
            original = found.copy_of or copy_of
            await self._refuse_same_times(session, stored, original, name, recurrence)
            schedule = replace(found.schedule, name=name, recurrence=recurrence, paused=False)
            next_run_at = schedule.next_run(from_micros(await self._now(session)))
            added = StoredSchedule(schedule=schedule, next_run_at=next_run_at, copy_of=original)
            await self._insert_schedule(session, added)
            return await self._load_schedule(session, name, stored)

        try:
            return await self._transact(work)
        except DuplicateRowError as exc:
            raise ScheduleConflictError(
                f"There is a schedule named {name!r} already. Choose another name."
            ) from exc

    @abstractmethod
    async def _join(self, connection: object) -> Session:
        """Wrap a caller's connection without starting, committing or ending anything."""

    @for_tenant
    async def run_schedule(
        self,
        name: str,
        *,
        tenant: str | None,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Submitted:
        async def work(session: Session) -> Submitted:
            rows = await self._schedule_rows(session, name, tenant_value(tenant))
            if not rows:
                raise ScheduleNotFoundError(name, tenant=tenant)
            submitted = await self._enqueue(session, _schedule(rows[0]).schedule.submission)
            job, now = await self._load(session, submitted.job_id), await self._now(session)
            event = JobEvent.RUN_BY_HAND
            await self._record(session, job, event, now, action.actor, note=action.reason)
            return submitted

        if connection is not None:
            return await work(await self._join(connection))
        return await self._transact(work)

    @for_tenant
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

    @for_tenant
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

    @for_tenant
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
        held_up = False
        last: Row = {"next_run_at": -1, "tenant": "", "name": ""}
        while limit and (due := await self._due_schedules(now, last, limit)):
            for row in due:
                try:
                    limit -= await self._ran(row)
                except StoreBusyError:
                    # For example an open transaction that submitted a job with its ordering key.
                    held_up = True
                    logger.warning(
                        "Schedule %s waits for another transaction to end. Trying again.",
                        row["name"],
                        exc_info=True,
                    )
            last = due[-1]
        if not limit:
            return 0.0  # Others may be due too.
        waits = [HELD_UP_PAUSE_SECONDS] if held_up else []
        if (until_next := await self._until_next_run(now)) is not None:
            waits.append(until_next)
        return min(waits, default=None)

    async def _ran(self, row: Row) -> bool:
        """Run a schedule that is due, unless this host cannot. The others still run then."""
        schedule = row["tenant"], row["name"]
        try:
            await self._run_due(row["name"], row["tenant"])
        except ConfigurationError:  # For example a zone that this host has no data for.
            if schedule not in self._cannot_run:
                logger.exception("Schedule %s cannot run on this host.", row["name"])
            self._cannot_run.add(schedule)
            return False
        self._cannot_run.discard(schedule)
        return True

    async def _until_next_run(self, now: int) -> float | None:
        """Return the seconds to the first run after ``now``, or None when nothing is planned."""
        async with self._read() as session:
            upcoming = await session.rows(
                "SELECT MIN(next_run_at) AS next_run_at FROM fairlane_schedules"
                " WHERE paused = 0 AND next_run_at > ?",
                now,
            )
            now = await self._now(session)  # One of them may have waited for a transaction.
        next_run_at = upcoming[0]["next_run_at"]
        return None if next_run_at is None else max(0.0, (next_run_at - now) / 1_000_000)

    async def _due_schedules(self, now: int, last: Row, limit: int) -> Sequence[Row]:
        """Return the next schedules that are due, behind the last one that was looked at."""
        async with self._read() as session:
            return await session.rows(
                "SELECT tenant, name, next_run_at FROM fairlane_schedules WHERE paused = 0"
                " AND next_run_at <= ? AND (next_run_at > ?"
                " OR next_run_at = ? AND (tenant > ? OR tenant = ? AND name > ?))"
                " ORDER BY next_run_at, tenant, name LIMIT ?",
                now,
                last["next_run_at"],
                last["next_run_at"],
                last["tenant"],
                last["tenant"],
                last["name"],
                limit,
            )

    async def _run_due(self, name: str, tenant: str) -> None:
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
        return _schedule((await self._schedule_rows(session, name, tenant))[0])

    async def _schedule_rows(self, session: Session, name: str, tenant: str) -> Sequence[Row]:
        return await session.rows(
            "SELECT * FROM fairlane_schedules WHERE tenant = ? AND name = ?", tenant, name
        )

    async def _insert_schedule(self, session: Session, stored: StoredSchedule) -> None:
        values = {
            "tenant": tenant_value(stored.schedule.submission.tenant),
            "name": stored.schedule.name,
            **_values(stored),
        }
        columns, marks = ", ".join(values), ", ".join("?" * len(values))
        statement = ("INSERT INTO fairlane_schedules (", columns, ") VALUES (", marks, ")")
        await session.run("".join(statement), *values.values())

    async def _write_schedules(
        self,
        session: Session,
        values: dict[str, object],
        which: Literal["name", "copy_of"],
        name: str,
        tenant: str,
    ) -> None:
        changes = ", ".join(f"{column} = ?" for column in values)
        statement = (
            "UPDATE fairlane_schedules SET ",
            changes,
            f" WHERE tenant = ? AND {which} = ?",
        )
        await session.run("".join(statement), *values.values(), tenant, name)

    async def _refuse_same_times(
        self, session: Session, tenant: str, original: str, name: str, wanted: Recurrence
    ) -> None:
        """Keep one job from being run twice at each of its times."""
        rows = await session.rows(
            "SELECT * FROM fairlane_schedules"
            " WHERE tenant = ? AND (name = ? OR copy_of = ?) AND name <> ?",
            tenant,
            original,
            original,
            name,
        )
        for other in map(_schedule, rows):
            if other.schedule.recurrence.same_times(wanted):
                raise ScheduleConflictError(
                    f"The schedule {other.schedule.name!r} runs this job at the same times already."
                )


def _values(stored: StoredSchedule) -> dict[str, object]:
    """Return every column of a schedule but the two that identify it."""
    schedule, app = stored.schedule, stored.app_recurrence
    return {
        "cron_rule": schedule.recurrence.rule,
        "zone": schedule.recurrence.zone,
        "paused": int(schedule.paused),
        "next_run_at": to_micros(stored.next_run_at),
        "app_rule": app and app.rule,
        "app_zone": app and app.zone,
        "copy_of": stored.copy_of,
        **_job_values(schedule),
    }


def _job_values(schedule: Schedule) -> dict[str, object]:
    """Return what the application's code decides. An added schedule has the same."""
    job = schedule.submission
    return {
        "missed": schedule.missed.value,
        "kind": job.kind,
        "payload_version": job.payload_version,
        "payload": job.payload,
        "lane": job.lane,
        "priority": job.priority,
        "cpu_millicores": job.demand.cpu_millicores,
        "memory_mib": job.demand.memory_mib,
        "processes": job.demand.processes,
        "max_attempts": job.max_attempts,
        "ordering_key": job.ordering_key,
        "owner": job.owner,
        "publish": None if job.publish is None else job.publish.value,
    }


def _put_over(found: StoredSchedule, wanted: StoredSchedule) -> StoredSchedule:
    """Keep what an operator decided, and the next run while the times stay the same."""
    app = wanted.schedule.recurrence
    schedule = replace(wanted.schedule, paused=found.schedule.paused)
    if found.app_recurrence is not None:
        schedule = replace(schedule, recurrence=found.schedule.recurrence)
    unchanged = schedule.recurrence == found.schedule.recurrence
    return StoredSchedule(
        schedule=schedule,
        next_run_at=found.next_run_at if unchanged else wanted.next_run_at,
        app_recurrence=None if app == schedule.recurrence else app,
    )


def _schedule(row: Row) -> StoredSchedule:
    app_rule = row["app_rule"]
    try:
        recurrence = Recurrence.parse(row["cron_rule"], row["zone"])
        app = None if app_rule is None else Recurrence.parse(app_rule, row["app_zone"])
    except ConfigurationError as exc:  # Such as a zone that this host has no data for.
        raise ConfigurationError(
            f"The schedule {row['name']!r} cannot be read on this host. {exc}"
        ) from exc
    submission = JobSubmission(
        tenant=tenant_name(row["tenant"]),
        owner=row["owner"],
        kind=row["kind"],
        payload=row["payload"],
        payload_version=row["payload_version"],
        lane=row["lane"],
        priority=row["priority"],
        demand=demand(row),
        max_attempts=row["max_attempts"],
        ordering_key=row["ordering_key"],
        publish=None if row["publish"] is None else Publish(row["publish"]),
    )
    schedule = Schedule(
        name=row["name"],
        recurrence=recurrence,
        submission=submission,
        missed=Missed(row["missed"]),
        paused=bool(row["paused"]),
    )
    return StoredSchedule(
        schedule=schedule,
        next_run_at=from_micros(row["next_run_at"]),
        app_recurrence=app,
        copy_of=row["copy_of"],
    )
