"""Submits jobs and reads them back."""

import asyncio
from collections.abc import Sequence
from datetime import datetime
from types import TracebackType
from typing import Any, Self

from fairlane.application.wakeup import WakeSignal, WakeTransport
from fairlane.bootstrap.stores import open_store
from fairlane.bootstrap.wakeups import open_redis
from fairlane.configuration.settings import Settings
from fairlane.domain.jobs.entities import HistoryEntry, Job, JobSubmission, Resolution
from fairlane.domain.jobs.policies import SETTLED
from fairlane.domain.jobs.ports import Clock, JobStore, OperatorAction, Submitted
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import JobNotFoundError

FIRST_PAUSE_SECONDS = 0.01


class Client:
    """A producer's connection to the queue. Use it as an async context manager."""

    def __init__(
        self, store: JobStore, settings: Settings, transport: WakeTransport | None = None
    ) -> None:
        self.store = store
        self.settings = settings
        self.transport = transport
        self.signals: set[WakeSignal] = set()

    @classmethod
    def connect(
        cls,
        url: str,
        *,
        settings: Settings | None = None,
        pool: object | None = None,
        redis_url: str | None = None,
        redis_namespace: str = "default",
        clock: Clock | None = None,
    ) -> Self:
        """Open the database at ``url``. Connections are made on first use.

        Pass ``pool`` to share one your application already has. It stays open when the client
        closes.

        ``redis_url`` adds wake-ups through Redis, so that workers in other processes start new
        jobs without waiting for their next poll. Processes that share a queue must share the
        ``redis_namespace``. Jobs are never stored in Redis and do not depend on it.
        """
        chosen = settings or Settings.load()
        transport = open_redis(redis_url, namespace=redis_namespace) if redis_url else None
        return cls(open_store(url, chosen, pool=pool, clock=clock), chosen, transport)

    async def migrate(self) -> None:
        """Create or upgrade Fairlane's tables."""
        await self.store.migrate()

    async def enqueue[PayloadT](
        self,
        job: JobDefinition[PayloadT, Any],
        payload: PayloadT,
        *,
        tenant: str,
        due_at: datetime | None = None,
        priority: int | None = None,
        ordering_key: str | None = None,
        idempotency_key: str | None = None,
        connection: object | None = None,
    ) -> Submitted:
        """Store one job and return its identity.

        Repeating a call with the same tenant, job kind and ``idempotency_key`` returns the
        original job. Pass ``connection`` to commit the job together with your own writes: the
        job exists once you commit and never if you roll back.
        """
        options = job.options
        submission = JobSubmission(
            tenant=tenant,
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
        )
        submitted = await self.store.enqueue(submission, connection=connection)
        if connection is None:
            self.wake()
        return submitted

    def wake(self) -> None:
        """Tell workers to look at the queue now.

        Call it after committing a transaction you passed to ``enqueue``. Without it the job
        starts at the next poll.
        """
        for signal in self.signals:
            signal.wake()
        if self.transport is not None:
            self.transport.publish()

    async def get(self, job_id: str, *, tenant: str) -> Job | None:
        """Read one job, or None when the tenant has no such job."""
        return await self.store.get(job_id, tenant=tenant)

    async def history(self, job_id: str, *, tenant: str) -> Sequence[HistoryEntry]:
        """Read every ended attempt and operator action of a job, oldest first."""
        return await self.store.history(job_id, tenant=tenant)

    async def cancel(
        self, job_id: str, *, tenant: str, actor: str, reason: str | None = None
    ) -> Job:
        """Cancel a job, or ask its worker to stop it.

        The returned job is ``cancelled`` when it had not started. While it is still
        ``running``, its ``cancel_requested`` is true and it becomes ``cancelled`` only once the
        handler has really stopped. A handler that finishes first keeps its result.
        """
        action = OperatorAction(actor=actor, reason=reason)
        return await self.store.cancel(job_id, tenant=tenant, action=action)

    async def retry(self, job: Job, *, actor: str, reason: str | None = None) -> Job:
        """Give a failed job new attempts.

        Pass the job as you read it. If it has changed since, ``StaleJobError`` is raised and
        nothing happens, so two operators cannot both retry one failure.
        """
        retried = await self.store.retry(
            job.id,
            tenant=job.submission.tenant,
            generation=job.generation,
            action=OperatorAction(actor=actor, reason=reason),
        )
        self.wake()
        return retried

    async def resolve(
        self, job: Job, resolution: Resolution, *, actor: str, reason: str | None = None
    ) -> Job:
        """Say what really happened to an uncertain job, after checking with the other side."""
        resolved = await self.store.resolve(
            job.id,
            tenant=job.submission.tenant,
            generation=job.generation,
            resolution=resolution,
            action=OperatorAction(actor=actor, reason=reason),
        )
        self.wake()
        return resolved

    async def wait(self, job_id: str, *, tenant: str, timeout_seconds: float | None = None) -> Job:
        """Return the job once it has finished or needs an operator.

        Raises ``TimeoutError`` when that takes longer than ``timeout_seconds``. The job itself
        is not affected.
        """
        pause = FIRST_PAUSE_SECONDS
        async with asyncio.timeout(timeout_seconds):
            while True:
                job = await self.get(job_id, tenant=tenant)
                if job is None:
                    raise JobNotFoundError(job_id)
                if job.state in SETTLED:
                    return job
                await asyncio.sleep(pause)
                pause = min(2 * pause, self.settings.poll_seconds)

    async def close(self) -> None:
        if self.transport is not None:
            await self.transport.close()
        await self.store.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        _type: type[BaseException] | None,
        _error: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        await self.close()
