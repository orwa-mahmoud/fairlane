"""Runs jobs in the application's own process."""

import logging
import os
import socket
from collections.abc import Sequence
from uuid import uuid4

from fairlane.application.execute import Executor
from fairlane.application.wakeup import WakeSignal
from fairlane.application.worker import WorkerRunner, WorkerTiming
from fairlane.domain.events import Observer
from fairlane.domain.jobs.entities import Profile
from fairlane.domain.jobs.registration import JobRegistry
from fairlane.domain.scheduling.budget import WorkerBudget
from fairlane.domain.scheduling.ports import SchedulingPolicy
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.roles import WorkerRole
from fairlane.infrastructure.execution.async_executor import AsyncExecutor
from fairlane.infrastructure.execution.process_executor import ProcessExecutor
from fairlane.sdk.client import Client

logger = logging.getLogger("fairlane.worker")

DEFAULT_LIMIT = Resources(cpu_millicores=4000, memory_mib=2048, tasks=50, processes=2)
"""Used when no role is given. Set a role that matches the worker's container in production."""


class Worker:
    """Takes jobs from a client's queue and runs their registered handlers.

    The worker uses the client's connections and leaves them open when it stops.

    ``observers`` receive typed events, for example a ``Metrics`` object. They run in the
    background and can neither delay nor fail a job.
    """

    def __init__(
        self,
        client: Client,
        registry: JobRegistry,
        *,
        role: WorkerRole | None = None,
        policy: SchedulingPolicy | None = None,
        name: str | None = None,
        observers: Sequence[Observer] = (),
    ) -> None:
        settings = client.settings
        self._client = client
        self._signal = WakeSignal()
        self.name = name or f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"
        chosen = role or WorkerRole.shared(WorkerBudget(limit=DEFAULT_LIMIT))
        for kind, lane, demand in registry.demands:
            if lane in chosen.guarantees and not chosen.can_ever_run(lane, demand):
                logger.warning("Worker %s can never run job %s: it is too large.", self.name, kind)
        self._runner = WorkerRunner(
            store=client.store,
            registry=registry,
            role=chosen,
            policy=policy or SchedulingPolicy(),
            timing=WorkerTiming(
                lease_seconds=settings.lease_seconds,
                poll_seconds=settings.poll_seconds,
                drain_seconds=settings.drain_seconds,
                report_seconds=settings.report_seconds,
            ),
            signal=self._signal,
            transport=client.transport,
            observers=observers,
            name=self.name,
            jobs_ahead=settings.jobs_ahead,
            max_result_bytes=settings.max_payload_bytes,
            executors=_executors(registry, chosen, settings.max_payload_bytes),
        )

    @property
    def stopping(self) -> bool:
        """Whether ``stop`` was called."""
        return self._runner.stopping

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


def _executors(registry: JobRegistry, role: WorkerRole, max_bytes: int) -> dict[Profile, Executor]:
    """Set up child processes only when the role has slots and a registered job needs them."""
    executors: dict[Profile, Executor] = {Profile.IO: AsyncExecutor(max_result_bytes=max_bytes)}
    slots = role.budget.usable.processes
    if slots and registry.kinds_for((Profile.COMPUTE,)):
        executors[Profile.COMPUTE] = ProcessExecutor(
            registry, slots=slots, max_message_bytes=max_bytes
        )
    return executors
