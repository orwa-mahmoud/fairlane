"""Submits jobs and reads them back."""

from datetime import datetime
from types import TracebackType
from typing import Any, Self

from fairlane.bootstrap.stores import open_store
from fairlane.configuration.settings import Settings
from fairlane.domain.jobs.entities import Job, JobSubmission
from fairlane.domain.jobs.ports import Clock, JobStore, Submitted
from fairlane.domain.jobs.registration import JobDefinition


class Client:
    """A producer's connection to the queue. Use it as an async context manager."""

    def __init__(self, store: JobStore, settings: Settings) -> None:
        self._store = store
        self._settings = settings

    @classmethod
    def connect(
        cls, url: str, *, settings: Settings | None = None, clock: Clock | None = None
    ) -> Self:
        """Open the database at ``url``. Connections are made on first use."""
        chosen = settings or Settings.load()
        return cls(open_store(url, chosen, clock=clock), chosen)

    async def migrate(self) -> None:
        """Create or upgrade Fairlane's tables."""
        await self._store.migrate()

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
            payload=job.payloads.encode(payload, max_bytes=self._settings.max_payload_bytes),
            payload_version=options.version,
            lane=options.lane,
            priority=options.priority if priority is None else priority,
            demand=options.demand,
            max_attempts=options.max_attempts,
            due_at=due_at,
            ordering_key=ordering_key,
            idempotency_key=idempotency_key,
        )
        return await self._store.enqueue(submission, connection=connection)

    async def get(self, job_id: str, *, tenant: str) -> Job | None:
        """Read one job, or None when the tenant has no such job."""
        return await self._store.get(job_id, tenant=tenant)

    async def close(self) -> None:
        await self._store.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        _type: type[BaseException] | None,
        _error: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        await self.close()
