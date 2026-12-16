"""Runs jobs in the application's own process."""

import os
import socket
from uuid import uuid4

from fairlane.application.wakeup import WakeSignal
from fairlane.application.worker import WorkerRunner, WorkerTiming
from fairlane.domain.jobs.registration import JobRegistry
from fairlane.domain.scheduling.budget import WorkerBudget
from fairlane.domain.scheduling.ports import SchedulingPolicy
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.roles import WorkerRole
from fairlane.sdk.client import Client

DEFAULT_LIMIT = Resources(cpu_millicores=1000, memory_mib=1024, tasks=50)


class Worker:
    """Takes jobs from a client's queue and runs their registered handlers.

    The worker uses the client's connections and leaves them open when it stops.
    """

    def __init__(
        self,
        client: Client,
        registry: JobRegistry,
        *,
        role: WorkerRole | None = None,
        policy: SchedulingPolicy | None = None,
        name: str | None = None,
    ) -> None:
        settings = client.settings
        self._client = client
        self._signal = WakeSignal()
        self.name = name or f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"
        self._runner = WorkerRunner(
            store=client.store,
            registry=registry,
            role=role or WorkerRole.shared(WorkerBudget(limit=DEFAULT_LIMIT)),
            policy=policy or SchedulingPolicy(),
            timing=WorkerTiming(
                lease_seconds=settings.lease_seconds,
                poll_seconds=settings.poll_seconds,
                drain_seconds=settings.drain_seconds,
            ),
            signal=self._signal,
            name=self.name,
            max_result_bytes=settings.max_payload_bytes,
        )

    async def run(self) -> None:
        """Run jobs until ``stop`` is called. Cancelling it returns unfinished jobs at once."""
        self._client.signals.add(self._signal)
        try:
            await self._runner.run()
        finally:
            self._client.signals.discard(self._signal)

    def stop(self) -> None:
        """Take on no new jobs. ``run`` returns once running jobs end or the drain time is up."""
        self._runner.stop()
