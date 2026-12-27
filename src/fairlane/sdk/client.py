"""Submits jobs and reads them back."""

import asyncio
import math
import time
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import datetime
from types import TracebackType
from typing import Self

from fairlane.application.capacity import read_capacity, read_demand
from fairlane.application.changes import ChangeWatch
from fairlane.application.wakeup import WakeSignal, WakeTransport
from fairlane.bootstrap.stores import open_store
from fairlane.bootstrap.wakeups import open_redis
from fairlane.configuration.settings import DEFAULT_REDIS_NAMESPACE, Settings
from fairlane.domain.bridges.events import EventState, StoredEvent
from fairlane.domain.bridges.refusals import RefusedMessage
from fairlane.domain.jobs.activity import Activity
from fairlane.domain.jobs.changes import JobChange
from fairlane.domain.jobs.entities import (
    MAX_KEY_LENGTH,
    All,
    HistoryEntry,
    Job,
    JobState,
    JobSubmission,
    Resolution,
    chosen,
    job_id_text,
    validate_name,
    validate_owner,
)
from fairlane.domain.jobs.policies import SETTLED
from fairlane.domain.jobs.ports import (
    Clock,
    JobPage,
    JobQuery,
    JobSort,
    JobStore,
    OperatorAction,
    PageQuery,
    RunNow,
    Submitted,
    validate_limit,
    validate_period,
)
from fairlane.domain.jobs.registration import JobKind, require_kind
from fairlane.domain.jobs.retention import Cleanup, Retention, TenantDeletion
from fairlane.domain.schedules.entities import Missed, Schedule, StoredSchedule
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.domain.scheduling.explain import Explanation, explain
from fairlane.domain.scheduling.fit import AskedSize
from fairlane.domain.scheduling.seen import WINDOW_SECONDS, Demand
from fairlane.domain.scheduling.sizing import CapacityReport
from fairlane.domain.tenant_guard import TenantGuard
from fairlane.domain.workers import StoredWorker, WorkerHealth
from fairlane.errors import (
    EventNotFoundError,
    InvalidJobError,
    JobNotFoundError,
    MessageNotFoundError,
)
from fairlane.sdk.audit import AuditLog, audit_logger, whose_work

FIRST_PAUSE_SECONDS = 0.01
LAST_LOOK_SECONDS = 0.1
"""How long before its time runs out a wait looks once more, however long its pauses are by then."""


class Client:
    """A producer's connection to the queue. Use it as an async context manager.

    A ``tenant`` keeps the jobs, schedules and keys of one company or workspace apart. Leave it
    out for work that belongs to none, such as a job of the system itself. When reading or
    changing something, leaving it out means the work without a tenant, never that of any tenant.

    Using a client whose connections are closed raises ``StoreError``. Entering it again opens it,
    also in another event loop, as the tests of a web application do that start it several times.
    """

    def __init__(
        self, store: JobStore, settings: Settings, transport: WakeTransport | None = None
    ) -> None:
        self.store = store
        self.settings = settings
        self.transport = transport
        self.signals: set[WakeSignal] = set()
        self.watch = ChangeWatch(store)
        """Notices changed jobs for the open pages and for ``changes()``."""
        self._audit = AuditLog(store)
        self._closed = False
        self._open_again: Callable[[], tuple[JobStore, WakeTransport | None]] | None = None

    @classmethod
    def connect(
        cls,
        url: str,
        *,
        settings: Settings | None = None,
        pool: object | None = None,
        redis_url: str | None = None,
        redis_namespace: str = DEFAULT_REDIS_NAMESPACE,
        clock: Clock | None = None,
    ) -> Self:
        """Open the database at ``url``. Connections are made on first use.

        Pass ``pool`` to share one your application already has. It stays open when the client
        closes.

        ``redis_url`` adds wake-ups through Redis, so that workers in other processes start new
        jobs without waiting for their next poll. Processes that share a queue must share the
        ``redis_namespace``. Jobs are never stored in Redis and do not depend on it.

        ``clock`` replaces the database's time, for tests that move time themselves.
        """
        chosen = settings or Settings.load()

        def transport() -> WakeTransport | None:
            return open_redis(redis_url, namespace=redis_namespace) if redis_url else None

        def store() -> JobStore:
            return open_store(url, chosen, pool=pool, clock=clock)

        client = cls(store(), chosen, transport())
        # A pool of the application stays in the event loop in which the application opened it.
        client._open_again = lambda: (store() if pool is None else client.store, transport())
        return client

    async def migrate(self, *, guard: TenantGuard | None = None) -> None:
        """Create or upgrade Fairlane's tables.

        On PostgreSQL, ``guard`` makes the database show one of its users only the rows of the
        tenant that the transaction names. It stays in force, and every later call completes it on
        new tables, also without ``guard``.
        """
        await self.store.migrate(guard)

    async def enqueue[PayloadT](
        self,
        job: JobKind[PayloadT],
        payload: PayloadT,
        *,
        tenant: str | None = None,
        owner: str | None = None,
        due_at: datetime | None = None,
        priority: int | None = None,
        ordering_key: str | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
        connection: object | None = None,
        wait_for_key: bool = True,
    ) -> Submitted:
        """Store one job and return its identity.

        ``job`` is a registered handler, or a kind that ``JobRegistry.describe`` returned.

        ``owner`` names the user the job is started for, so that ``jobs`` can list them. Use an
        id of yours, not a name or an address.

        Repeating a call with the same tenant, job kind and ``idempotency_key`` returns the
        original job. Pass ``connection`` to commit the job together with your own writes: the
        job exists once you commit and never if you roll back. It is a connection of your
        database's driver, or a SQLAlchemy ``AsyncSession`` or ``AsyncConnection`` that uses
        ``postgresql+asyncpg`` or ``mysql+asyncmy``.

        While another open transaction is saving the same key, the call waits for it to end. With
        ``wait_for_key=False`` it raises ``IdempotencyKeyBusyError`` instead and saves nothing.
        """
        if not wait_for_key and idempotency_key is None:
            raise InvalidJobError("wait_for_key=False needs an idempotency_key.")
        if idempotency_key is None:  # With a key the program would only find its job again.
            end_starting_child("submit a job")
        submission = self._submission(
            job,
            payload,
            tenant=tenant,
            owner=owner,
            due_at=due_at,
            priority=priority,
            ordering_key=ordering_key,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
        )
        submitted = await self.store.enqueue(
            submission, connection=connection, wait_for_key=wait_for_key
        )
        if connection is None:
            self.wake()
        return submitted

    def wake(self) -> None:
        """Tell workers to look at the queue now.

        Call it after committing a transaction whose ``connection`` you passed to a method of the
        client. Without it the job starts at the next poll. It also lets the audit log record what
        you did to a job in that transaction, once the database confirms the commit.
        """
        self._audit.confirm()
        for signal in self.signals:
            signal.wake()
        if self.transport is not None:
            self.transport.publish()

    async def get(self, job_id: str, *, tenant: str | None = None) -> Job | None:
        """Read one job, or None when there is no such job for this tenant."""
        job_id = job_id_text(job_id)
        return await self.store.get(job_id, tenant=tenant)

    async def find(
        self, kind: str, *, idempotency_key: str, tenant: str | None = None
    ) -> Job | None:
        """Read the job that was submitted with this kind and key, or None.

        It is the job that ``enqueue`` returns when the request is repeated. None means that this
        tenant never used the key, or that a clean-up has removed the key or its job.
        """
        validate_name("kind", kind)
        validate_name("idempotency_key", idempotency_key, limit=MAX_KEY_LENGTH)
        return await self.store.find(kind, idempotency_key, tenant=tenant)

    async def jobs(
        self,
        *,
        tenant: str | All | None = None,
        owner: str | None = None,
        states: Sequence[JobState] = (),
        kind: str | None = None,
        error: str | None = None,
        error_code: str | None = None,
        job_id: str | None = None,
        before: int | None = None,
        after: int | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 50,
    ) -> Sequence[Job]:
        """List the jobs of a tenant, or those without one, newest first.

        Give ``tenant=ALL`` for every tenant and the jobs without one.
        ``owner`` keeps only the jobs that were started for that user, ``error`` those whose latest
        error starts with that text, ``error_code`` those whose latest error has exactly that code,
        and ``job_id`` only that job. Pass the last job's ``sequence`` as ``before`` to read the
        next page. Jobs that ran out of attempts are in state ``failed``, and those that need a
        decision are ``uncertain``. ``since`` and ``until`` keep the jobs that were submitted from
        the one time on and before the other.

        ``kind``, ``error`` and ``error_code`` have no index of their own. With millions of jobs,
        ``after`` limits how far back one call looks for them.
        """
        query = JobQuery(
            tenant=tenant,
            owner=owner,
            states=states,
            kind=kind,
            error=error,
            error_code=error_code,
            job_id=job_id,
            before=before,
            after=after,
            since=since,
            until=until,
            limit=limit,
        )
        return await self.store.jobs(query)

    async def page(
        self,
        number: int = 1,
        *,
        tenant: str | All | None = None,
        owner: str | None = None,
        states: Sequence[JobState] = (),
        kind: str | None = None,
        error: str | None = None,
        error_code: str | None = None,
        job_id: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        sort: JobSort = JobSort.SUBMITTED,
        descending: bool = True,
        limit: int = 50,
    ) -> JobPage:
        """Read a numbered page of a list in the order you choose, and how long the list is.

        The filters are those of ``jobs``. Use this for a table with pages, and ``jobs`` to go
        through every job once, because jobs move to other pages while new ones arrive.

        A list has pages for up to 10,000 jobs, so that a queue with millions of them answers as
        fast. Give a shorter time with ``since`` and ``until`` to see others.
        """
        jobs = JobQuery(
            tenant=tenant,
            owner=owner,
            states=states,
            kind=kind,
            error=error,
            error_code=error_code,
            job_id=job_id,
            since=since,
            until=until,
            limit=limit,
        )
        wanted = PageQuery(jobs=jobs, sort=sort, descending=descending, page=number)
        return await self.store.page(wanted)

    async def counts(
        self,
        *,
        tenant: str | All | None = None,
        owner: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        stop_at: int | None = None,
    ) -> Mapping[JobState, int]:
        """Count the jobs in every state for a tenant, for no tenant or for ``ALL``.

        A queue with millions of finished jobs takes long to count. ``stop_at=10_000`` stops at
        that many in each state, so the answer 10,000 then means at least that many. ``since`` and
        ``until`` count only the jobs that were submitted in that time.
        """
        validate_owner(owner)
        validate_period(since, until)
        if stop_at is not None and stop_at < 1:
            raise InvalidJobError("stop_at must be at least 1.")
        return await self.store.counts(
            tenant=tenant, owner=owner, since=since, until=until, stop_at=stop_at
        )

    async def activity(
        self,
        *,
        tenant: str | All | None = None,
        owner: str | None = None,
        stop_at: int = 10_000,
    ) -> Sequence[Activity]:
        """Count the jobs that succeeded and failed in each two minutes of the last hour.

        The oldest period is first. A number stops at ``stop_at``, which then means at least that
        many.
        """
        validate_owner(owner)
        if stop_at < 1:
            raise InvalidJobError("stop_at must be at least 1.")
        return await self.store.activity(tenant=tenant, owner=owner, stop_at=stop_at)

    async def explain(self, job_id: str, *, tenant: str | None = None) -> Explanation:
        """Say why a job has not started, from its state and the reports of live workers.

        Reports can be a few seconds old. The answer names nothing of other tenants.
        """
        job = await self.get(job_id, tenant=tenant)
        if job is None:
            raise JobNotFoundError(job_id, tenant=tenant)
        workers = await self.store.workers()
        return explain(
            job,
            is_due=await self.store.is_due(job),
            blocker=await self.store.blocker(job),
            workers=[w.report for w in workers if w.health is WorkerHealth.RUNNING],
            tenant_running=await self.store.running_of(tenant),
        )

    async def changes(self) -> AsyncGenerator[JobChange]:
        """Yield every job that is submitted, starts, makes progress, loses its worker, ends or is
        changed by hand.

        Use it to send news over a live connection that your application has already. It does not
        matter which process changed the job. The database is asked once a second, however many
        loops and open pages this process has.

        A job that changes again before you have read its last change appears once, with its newest
        state. What happened before the loop began is not told, so let a page load its list when it
        connects.
        """
        async for change in self.watch.changes():
            yield change

    async def workers(self) -> Sequence[StoredWorker]:
        """List every worker with its load, including ones that stopped reporting."""
        return await self.store.workers()

    async def capacity(
        self,
        *,
        window_seconds: float = WINDOW_SECONDS,
        jobs_at_once: int | None = None,
        cpu_millicores: int | None = None,
        memory_mib: int | None = None,
    ) -> CapacityReport:
        """Report observed demand and a size for a worker. Nothing on a worker is changed.

        ``jobs_at_once``, or ``cpu_millicores`` with ``memory_mib``, asks what that size would do.
        A size in which a seen job can never fit is refused and names the job.
        """
        return await read_capacity(
            self.store,
            window_seconds=window_seconds,
            asked=AskedSize(
                jobs_at_once=jobs_at_once,
                cpu_millicores=cpu_millicores,
                memory_mib=memory_mib,
            ),
        )

    async def demand(self, *, window_seconds: float = WINDOW_SECONDS) -> Demand:
        """Read the sums a capacity report is made from. Nothing is written."""
        return await read_demand(self.store, window_seconds=window_seconds)

    async def check_schema(self) -> None:
        """Raise ``SchemaError`` unless this release can work with the tables."""
        await self.store.check_schema()

    async def history(self, job_id: str, *, tenant: str | None = None) -> Sequence[HistoryEntry]:
        """Read every ended attempt and operator action of a job, oldest first."""
        job_id = job_id_text(job_id)
        return await self.store.history(job_id, tenant=tenant)

    async def cancel(
        self,
        job_id: str,
        *,
        tenant: str | None = None,
        generation: int | None = None,
        actor: str,
        reason: str | None = None,
        connection: object | None = None,
    ) -> Job:
        """Cancel a job, or ask its worker to stop it.

        The returned job is ``cancelled`` when it had not started, or when its worker is lost and
        it was not in a step that must not repeat. While it is still
        ``running``, its ``cancel_requested`` is true and it becomes ``cancelled`` only once the
        handler has really stopped. A handler that finishes first keeps its result.

        Pass the ``generation`` of the job as you read it to cancel only that version. If a worker
        has started the job since, ``StaleJobError`` is raised and the job goes on.

        Pass ``connection`` to cancel the job together with your own writes: nothing happens to it
        if you roll back, and no worker starts it before you commit. Call ``wake`` after the
        commit. A job that is running raises ``JobRunningError``: cancel it after the commit,
        without ``connection``.
        """
        job_id = job_id_text(job_id)
        action = OperatorAction(actor=actor, reason=reason)
        job = await self.store.cancel(
            job_id, tenant=tenant, generation=generation, action=action, connection=connection
        )
        await self._audit.record("cancel", job, action, connection=connection)
        if connection is None:
            self.wake()
        return job

    async def run_now(
        self,
        job_id: str,
        *,
        tenant: str | None = None,
        actor: str,
        reason: str | None = None,
        connection: object | None = None,
    ) -> RunNow:
        """Run a job now whose time has not come: one with a later ``due_at``, or one that waits
        for its next attempt.

        It is the same job, so it does not run again at the old time. It starts as soon as there
        is room, and its handler still finds the time you first asked for in ``scheduled_for``.

        A job that already waits for a worker, runs or has ended stays as it is. That is no error:
        ``changed`` is then false, and ``summary`` says why in words.

        Pass ``connection`` to do it together with your own writes, and call ``wake`` after the
        commit.
        """
        job_id = job_id_text(job_id)
        action = OperatorAction(actor=actor, reason=reason)
        answer = await self.store.run_now(
            job_id, tenant=tenant, action=action, connection=connection
        )
        if answer.changed:
            await self._audit.record("run now", answer.job, action, connection=connection)
            if connection is None:
                self.wake()
        return answer

    async def retry(
        self,
        job: Job,
        *,
        actor: str,
        reason: str | None = None,
        connection: object | None = None,
    ) -> Job:
        """Give a failed job new attempts.

        Pass the job as you read it. If it has changed since, ``StaleJobError`` is raised and
        nothing happens, so two operators cannot both retry one failure.

        Pass ``connection`` to retry it together with your own writes, and call ``wake`` after the
        commit.
        """
        action = OperatorAction(actor=actor, reason=reason)
        retried = await self.store.retry(
            job.id,
            tenant=job.submission.tenant,
            generation=job.generation,
            action=action,
            connection=connection,
        )
        await self._audit.record("retry", retried, action, connection=connection)
        if connection is None:
            self.wake()
        return retried

    async def resolve(
        self,
        job: Job,
        resolution: Resolution,
        *,
        actor: str,
        reason: str | None = None,
        connection: object | None = None,
    ) -> Job:
        """Say what really happened to an uncertain job, after checking with the other side.

        Pass ``connection`` to do it together with your own writes, and call ``wake`` after the
        commit.
        """
        action = OperatorAction(actor=actor, reason=reason)
        resolved = await self.store.resolve(
            job.id,
            tenant=job.submission.tenant,
            generation=job.generation,
            resolution=chosen("resolution", resolution, Resolution),
            action=action,
            connection=connection,
        )
        await self._audit.record(
            f"resolve as {resolution}", resolved, action, connection=connection
        )
        if connection is None:
            self.wake()
        return resolved

    async def schedule[PayloadT](
        self,
        job: JobKind[PayloadT],
        payload: PayloadT,
        *,
        name: str,
        tenant: str | None = None,
        owner: str | None = None,
        rule: str,
        zone: str,
        missed: Missed = Missed.LATEST,
        priority: int | None = None,
        ordering_key: str | None = None,
    ) -> StoredSchedule:
        """Create or replace a recurring job, named within its tenant.

        ``rule`` is a cron rule with five fields, in the named time ``zone``. An application can
        call this on every start: storing the same rule again keeps the next run and catches up
        on missed ones, while a changed rule counts from now. Times that ``change_schedule`` set
        stay in force.
        """
        submission = self._submission(
            job,
            payload,
            tenant=tenant,
            owner=owner,
            priority=priority,
            ordering_key=ordering_key,
        )
        stored = await self.store.put_schedule(
            Schedule(
                name=name,
                recurrence=Recurrence.parse(rule, zone),
                submission=submission,
                missed=missed,
            )
        )
        self.wake()
        return stored

    async def schedules(
        self, *, tenant: str | All | None = None, owner: str | None = None
    ) -> Sequence[StoredSchedule]:
        """List the schedules of a tenant, of no tenant or of ``ALL``, by tenant and name.

        ``owner`` keeps only the schedules whose jobs are started for that user.
        """
        validate_owner(owner)
        return await self.store.schedules(tenant=tenant, owner=owner)

    async def pause_schedule(self, name: str, *, tenant: str | None = None) -> StoredSchedule:
        """Stop a schedule until it is resumed."""
        return await self.store.pause_schedule(name, tenant=tenant, paused=True)

    async def resume_schedule(self, name: str, *, tenant: str | None = None) -> StoredSchedule:
        """Restart a schedule from now. Times that passed during the pause do not run."""
        resumed = await self.store.pause_schedule(name, tenant=tenant, paused=False)
        self.wake()
        return resumed

    async def change_schedule(
        self, name: str, *, tenant: str | None = None, rule: str, zone: str
    ) -> StoredSchedule:
        """Run a schedule at other times, from now on.

        They stay in force when the application calls ``schedule`` again, until
        ``restore_schedule`` goes back to the application's own.
        """
        recurrence = Recurrence.parse(rule, zone)
        changed = await self.store.change_schedule(name, tenant=tenant, recurrence=recurrence)
        self.wake()
        return changed

    async def restore_schedule(self, name: str, *, tenant: str | None = None) -> StoredSchedule:
        """Run a schedule at the times the application gave it."""
        restored = await self.store.change_schedule(name, tenant=tenant, recurrence=None)
        self.wake()
        return restored

    async def add_schedule(
        self, name: str, *, copy_of: str, tenant: str | None = None, rule: str, zone: str
    ) -> StoredSchedule:
        """Run the job of the schedule ``copy_of`` at more times, as a schedule of its own.

        It gets the same input, and also the new one when the application changes it.
        """
        recurrence = Recurrence.parse(rule, zone)
        added = await self.store.add_schedule(
            name, tenant=tenant, copy_of=copy_of, recurrence=recurrence
        )
        self.wake()
        return added

    async def run_schedule(
        self,
        name: str,
        *,
        tenant: str | None = None,
        actor: str,
        reason: str | None = None,
        connection: object | None = None,
    ) -> Submitted:
        """Run a schedule's job once, now. The schedule itself goes on as before.

        Pass ``connection`` to do it together with your own writes, and call ``wake`` after the
        commit.
        """
        action = OperatorAction(actor=actor, reason=reason)
        submitted = await self.store.run_schedule(
            name, tenant=tenant, action=action, connection=connection
        )
        if connection is None:
            self.wake()
        return submitted

    async def delete_schedule(self, name: str, *, tenant: str | None = None) -> None:
        """End a schedule. Cancel jobs it already submitted with ``cancel``."""
        await self.store.delete_schedule(name, tenant=tenant)

    async def events(
        self,
        *,
        tenant: str | All | None = None,
        state: EventState | None = None,
        before: int | None = None,
        limit: int = 50,
    ) -> Sequence[StoredEvent]:
        """List what a ``Bridge`` tells a broker about the jobs of a tenant, newest first.

        Pass the last event's ``sequence`` as ``before`` to read the next page.
        """
        validate_limit(limit)
        return await self.store.events(tenant=tenant, state=state, before=before, limit=limit)

    async def send_again(self, event_id: str, *, tenant: str | None = None) -> None:
        """Send an event once more that was set aside, or that a receiver has lost.

        It keeps its id. Raises ``EventNotFoundError`` when there is none, or when it waits.
        """
        if not await self.store.send_again(event_id, tenant=tenant):
            raise EventNotFoundError(event_id)

    async def refused_messages(
        self,
        *,
        tenant: str | All | None = None,
        intake: str | None = None,
        before: int | None = None,
        limit: int = 50,
    ) -> Sequence[RefusedMessage]:
        """List the messages that did not become a job, newest first.

        A message whose tenant its route did not allow, or that could not be read, has no tenant
        here. Pass the last one's ``sequence`` as ``before`` to read the next page.
        """
        validate_limit(limit)
        return await self.store.refused_messages(
            tenant=tenant, intake=intake, before=before, limit=limit
        )

    async def try_message_again(self, message_id: str, *, tenant: str | None = None) -> None:
        """Let the intake look at a refused message again, for example after a new route.

        The running ``Bridge`` with this intake does so within some seconds. The message leaves the
        list when it has become a job.
        """
        if not await self.store.try_message_again(message_id, tenant=tenant):
            raise MessageNotFoundError(message_id)

    async def forget_message(self, message_id: str, *, tenant: str | None = None) -> None:
        """Delete a refused message that nobody needs."""
        if not await self.store.forget_message(message_id, tenant=tenant):
            raise MessageNotFoundError(message_id)

    async def preview_cleanup(
        self, retention: Retention, *, tenant: str | All | None = None
    ) -> Cleanup:
        """Count the rows ``clean_up`` would delete."""
        return await self.store.preview_cleanup(retention, tenant=tenant)

    async def clean_up(self, retention: Retention, *, tenant: str | All | None = None) -> Cleanup:
        """Delete finished work that is older than ``retention`` allows.

        It covers one tenant, or the work without a tenant when none is given. Pass
        ``tenant=ALL`` for every tenant and the work without one.

        Run it regularly, for example from a recurring job. It works in small transactions and
        can be stopped and repeated at any time.
        """
        return await self.store.clean_up(retention, tenant=tenant)

    async def preview_tenant_deletion(self, tenant: str) -> TenantDeletion:
        """Count the rows ``delete_tenant`` would delete now."""
        return await self.store.preview_tenant_deletion(tenant)

    async def delete_tenant(
        self, tenant: str, *, actor: str, reason: str | None = None
    ) -> TenantDeletion:
        """Delete everything of one tenant: its jobs with their results, steps and history, its
        idempotency keys and its schedules. This cannot be undone.

        Stop submitting work for the tenant first. A job that a worker runs cannot be deleted
        under it: it is asked to stop, and ``left`` in the answer counts such jobs. Repeat the
        call until ``left`` is 0.

        It works in small transactions. If it stops half way, call it again to finish. The audit
        log records who did it.
        """
        action = OperatorAction(actor=actor, reason=reason)
        validate_name("tenant", tenant)
        audit_logger.info("delete everything by %s: work %s", action.actor, whose_work(tenant))
        deleted = await self.store.delete_tenant(tenant, action=action)
        self.wake()
        return deleted

    async def wait(
        self, job_id: str, *, tenant: str | None = None, timeout_seconds: float | None = None
    ) -> Job:
        """Return the job once it has finished or needs an operator.

        Raises ``TimeoutError`` when that takes longer than ``timeout_seconds``. The job itself
        is not affected.

        Do not wait for a job inside a handler. The waiting job keeps its place, and nothing runs
        once every place of the workers is taken like this.
        """
        pause = FIRST_PAUSE_SECONDS
        ends_at = math.inf if timeout_seconds is None else time.monotonic() + timeout_seconds
        async with asyncio.timeout(timeout_seconds):
            while True:
                job = await self.get(job_id, tenant=tenant)
                if job is None:
                    raise JobNotFoundError(job_id, tenant=tenant)
                if job.state in SETTLED:
                    return job
                last_look_in = ends_at - LAST_LOOK_SECONDS - time.monotonic()
                await asyncio.sleep(min(pause, last_look_in) if last_look_in > 0 else pause)
                pause = min(2 * pause, self.settings.poll_seconds)

    def _submission[PayloadT](
        self,
        job: JobKind[PayloadT],
        payload: PayloadT,
        *,
        tenant: str | None,
        owner: str | None,
        priority: int | None,
        ordering_key: str | None,
        due_at: datetime | None = None,
        idempotency_key: str | None = None,
        correlation_id: str | None = None,
    ) -> JobSubmission:
        require_kind(job)
        options = job.options
        return JobSubmission(
            tenant=tenant,
            owner=owner,
            kind=options.kind,
            payload=job.payloads.encode(payload, max_bytes=self.settings.max_payload_bytes),
            payload_version=options.version,
            lane=options.lane,
            priority=options.priority if priority is None else priority,
            demand=options.demand,
            max_attempts=options.max_attempts,
            due_at=due_at,
            ordering_key=ordering_key,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            publish=options.publish,
        )

    async def close(self) -> None:
        """Close the connections the client opened. Leaving ``async with`` does the same."""
        self._closed = True
        async with AsyncExitStack() as closing:  # Closes the rest when one fails or is cancelled.
            closing.push_async_callback(self.store.close)
            if self.transport is not None:
                closing.push_async_callback(self.transport.close)
            closing.push_async_callback(self._audit.close)
            closing.push_async_callback(self.watch.close)

    async def __aenter__(self) -> Self:
        if self._closed and self._open_again is not None:
            self.store, self.transport = self._open_again()
            self.watch, self._audit = ChangeWatch(self.store), AuditLog(self.store)
            self._closed = False
        return self

    async def __aexit__(
        self,
        _type: type[BaseException] | None,
        _error: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        await self.close()
