"""Runs jobs in the application's own process."""

import logging
import os
import socket
import threading
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from inspect import iscoroutinefunction
from typing import TYPE_CHECKING, Final
from uuid import uuid4

from fairlane._starting import end_starting_child
from fairlane.application.own_order import Pick
from fairlane.application.wakeup import WakeSignal
from fairlane.application.worker import WorkerOptions, WorkerRunner
from fairlane.bootstrap.server import fit_to_server, watch_memory
from fairlane.configuration.settings import Settings, unknown_variables_warning
from fairlane.domain.events import Observer
from fairlane.domain.jobs.entities import MAX_KEY_LENGTH, Profile
from fairlane.domain.jobs.registration import JobRegistry
from fairlane.domain.scheduling.capacity import Capacity, Mode
from fairlane.domain.scheduling.ports import SchedulingPolicy
from fairlane.domain.scheduling.resources import least
from fairlane.errors import ConfigurationError
from fairlane.infrastructure.execution.async_executor import AsyncExecutor
from fairlane.infrastructure.execution.memory import peak_mib
from fairlane.infrastructure.execution.process_executor import ProcessExecutor
from fairlane.sdk.client import Client

if TYPE_CHECKING:
    from fairlane.application.execute import Executor

logger = logging.getLogger("fairlane.worker")

_WHOLE_SERVER: Final = threading.Lock()
"""Held by the running worker of this process that takes the size of the server."""


class Worker:
    """Takes jobs from a client's queue and runs their registered handlers.

    The worker uses the client's connections and leaves them open when it stops. ``settings``
    are its own numbers and lanes, so one process can run several workers that differ. Without
    them it uses those of the client.

    ``pick`` is your own rule for which job goes first. It gets some of the waiting jobs, the
    oldest first, and returns them in the order you want, for example
    ``pick=lambda jobs: reversed(jobs)`` for the newest first. Without it the mode decides. Room,
    lanes, limits and ordering keys are checked as always. It is called often and holds up the
    worker while it runs, so it must be quick and must not ask a database.

    ``name`` is what the list of workers and the metrics call it. Workers with the same name show up
    as one there, so give each its own, or leave it out.

    ``observers`` receive typed events, for example a ``Metrics`` object. They run in the
    background and can neither delay nor fail a job.
    """

    def __init__(
        self,
        client: Client,
        registry: JobRegistry,
        *,
        settings: Settings | None = None,
        policy: SchedulingPolicy | None = None,
        pick: Pick | None = None,
        name: str | None = None,
        observers: Sequence[Observer] = (),
    ) -> None:
        if iscoroutinefunction(pick):
            raise ConfigurationError(
                "The pick function must be a plain function, not an async one."
            )
        wanted = settings or client.settings
        self._takes_server = wanted.takes_server
        chosen = fit_to_server(wanted)
        self._capacity = chosen.capacity
        _require_known(registry, self._capacity)
        self._client = client
        self.name = name or f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"
        if len(self.name) > MAX_KEY_LENGTH:
            raise ConfigurationError(
                f"The name of a worker is {len(self.name)} characters long. "
                f"The limit is {MAX_KEY_LENGTH}."
            )
        self._processes = self._most_processes(registry)
        self._without_handler = [f"{o.kind} version {o.version}" for o in registry.without_handler]
        executors: dict[Profile, Executor] = {
            Profile.IO: AsyncExecutor(max_result_bytes=chosen.max_payload_bytes)
        }
        if self._processes:
            executors[Profile.COMPUTE] = ProcessExecutor(
                registry, slots=self._processes, max_message_bytes=chosen.max_payload_bytes
            )
        options = WorkerOptions(
            lease_seconds=chosen.lease_seconds,
            poll_seconds=chosen.poll_seconds,
            drain_seconds=chosen.drain_seconds,
            report_seconds=chosen.report_seconds,
            max_result_bytes=chosen.max_payload_bytes,
            keep_error_messages=chosen.keep_error_messages,
            jobs_ahead=chosen.jobs_ahead,
        )
        memory = watch_memory(chosen, worker=self.name)

        def new_runner(signal: WakeSignal) -> WorkerRunner:
            return WorkerRunner(
                store=client.store,
                registry=registry,
                capacity=self._capacity,
                policy=policy or SchedulingPolicy(),
                pick=pick,
                options=options,
                signal=signal,
                transport=client.transport,
                observers=observers,
                name=self.name,
                memory=memory,
                executors=executors,
                read_process=_process_use,
            )

        self._new_runner = new_runner
        self._runner = new_runner(WakeSignal())  # Refuses settings that do not fit.
        self._warn_of_jobs_too_large(registry)
        self._has_handlers = bool(registry.options)
        self._running = False

    @property
    def capacity(self) -> Capacity:
        """What it may run at once. With ``auto`` it holds the size that the worker found."""
        return self._capacity

    @property
    def stopping(self) -> bool:
        """Whether ``stop`` was called."""
        return self._runner.stopping

    async def run(self) -> None:
        """Run jobs until ``stop`` is called. Cancelling it returns unfinished jobs at once."""
        end_starting_child("run a worker")
        if self._running:
            raise ConfigurationError(
                f"Worker {self.name} runs already. Create another Worker to run a second one."
            )
        if self.stopping:
            logger.warning(
                "Worker %s was stopped, so it takes no jobs. Create a new Worker to run jobs.",
                self.name,
            )
        self._running = True
        try:
            with self._server_to_itself():
                await self._run()
        finally:
            self._running = False

    @contextmanager
    def _server_to_itself(self) -> Iterator[None]:
        """Refuse a second worker that takes the whole server, because both would fill it."""
        if not self._takes_server:
            yield
            return
        if not _WHOLE_SERVER.acquire(blocking=False):
            raise ConfigurationError(
                f"Worker {self.name} does not start, because another worker of this process has "
                "auto too, and each would take the whole server. Give them numbers instead."
            )
        try:
            yield
        finally:
            _WHOLE_SERVER.release()

    async def _run(self) -> None:
        if warning := unknown_variables_warning():
            logger.warning("%s", warning)
        if self._takes_server:
            logger.info(
                "Worker %s found the size of its server and may use %d millicores and %d MiB.",
                self.name,
                self._capacity.total.cpu_millicores,
                self._capacity.total.memory_mib,
            )
        logger.info("Worker %s serves the lanes %s.", self.name, ", ".join(self._capacity.served))
        if self._without_handler:
            logger.warning(
                "Worker %s has no handler for %s and leaves these jobs to other workers.",
                self.name,
                ", ".join(self._without_handler),
            )
        if not self._has_handlers:
            logger.warning(
                "Worker %s has no handler at all, so it runs no job. Import the modules of your "
                "handlers where the job registry is loaded.",
                self.name,
            )
        counts_jobs = self._capacity.mode is Mode.FIFO
        if self._processes and counts_jobs and self._capacity.compute_most is None:
            logger.info(
                "This worker may start %d processes at once. "
                "Set FAIRLANE_COMPUTE_MAX to limit them.",
                self._processes,
            )
        signal = WakeSignal()
        self._renew_runner(signal)
        self._client.signals.add(signal)
        try:
            await self._runner.run()
        finally:
            self._client.signals.discard(signal)

    def _renew_runner(self, signal: WakeSignal) -> None:
        """Begin each run with nothing left from the one before.

        Since then the client may have been closed and opened again, also in another event loop.
        """
        stopping = self.stopping
        self._runner = self._new_runner(signal)
        if stopping:
            self._runner.stop()

    def stop(self) -> None:
        """Take on no new jobs. ``run`` returns once running jobs end or the drain time is up."""
        self._runner.stop()

    def _most_processes(self, registry: JobRegistry) -> int:
        """Return how many calculation jobs could ever run at once here."""
        demands = [
            options.demand for options in registry.runnable(self._capacity, (Profile.COMPUTE,))
        ]
        return self._capacity.most_jobs(least(demands), compute=True) if demands else 0

    def _warn_of_jobs_too_large(self, registry: JobRegistry) -> None:
        for options in registry.options:
            lane = options.lane
            if lane in self._capacity.served and self._capacity.never(lane, options.demand):
                logger.warning(
                    "Worker %s can never run job %s: it is too large.", self.name, options.kind
                )


def _require_known(registry: JobRegistry, capacity: Capacity) -> None:
    """Refuse jobs that no worker with these settings could place, before anything runs."""
    lost = [f"{o.kind} ({o.lane})" for o in registry.options if o.lane not in capacity.lanes]
    if lost:
        raise ConfigurationError(
            f"These jobs name a lane that is not in the settings: {', '.join(lost)}. "
            "Add it to FAIRLANE_LANES, or change the lane of the job."
        )
    silent = [options.kind for options in registry.options if not options.states_resources]
    if capacity.mode is Mode.WEIGHTED and silent:
        raise ConfigurationError(
            f"These jobs do not say what they need: {', '.join(silent)}. "
            "A worker with CPU and memory needs cpu_millicores and memory_mib on every job."
        )


def _process_use() -> tuple[float, int]:
    """Return the worker process's CPU time and its peak memory."""
    return time.process_time(), peak_mib()
