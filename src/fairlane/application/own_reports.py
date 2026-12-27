"""What a worker tells operators about itself."""

import asyncio
import logging
from collections.abc import Callable, Mapping, Sized

from fairlane.application.claim import JobClaimer
from fairlane.application.memory import MemoryWatch
from fairlane.application.observe import EventStream
from fairlane.application.tenants import RuleBook
from fairlane.application.wakeup import WakeTransport
from fairlane.application.worker_peaks import WorkerPeaks
from fairlane.domain.events import WorkerSampled
from fairlane.domain.jobs.ports import JobStore
from fairlane.domain.scheduling.budget import ResourceLedger
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.workers import ConnectionUse, WorkerReport
from fairlane.errors import StoreError

logger = logging.getLogger("fairlane.worker")


class OwnReports:
    """Stores how a worker is doing and tells its observers the same."""

    def __init__(
        self,
        *,
        name: str,
        store: JobStore,
        events: EventStream,
        ledger: ResourceLedger,
        rules: RuleBook,
        claimer: JobClaimer,
        demands: Mapping[tuple[str, int], Resources],
        running: Sized,
        is_stopping: Callable[[], bool],
        report_seconds: float,
        memory: MemoryWatch | None,
        transport: WakeTransport | None,
        read_process: Callable[[], tuple[float, int]] | None,
    ) -> None:
        self.peaks = WorkerPeaks()
        self._name = name
        self._store = store
        self._events = events
        self._ledger = ledger
        self._rules = rules
        self._claimer = claimer
        self._demands = demands
        self._running = running
        self._is_stopping = is_stopping
        self._report_seconds = report_seconds
        self._memory = memory
        self._transport = transport
        self._read_process = read_process

    async def run(self) -> None:
        """Report at a steady pace until cancelled."""
        while True:
            await asyncio.sleep(self._report_seconds)
            await self.send()

    async def send(self) -> None:
        """Report once. A report that cannot be stored never stops work."""
        report = self._report()
        self._tell_observers(report)
        try:
            await self._store.report_worker(report, next_in_seconds=self._report_seconds)
        except StoreError:
            logger.warning("Worker %s could not report its state.", self._name, exc_info=True)

    async def sign_off(self) -> None:
        """Report a last time to observers, and leave the list of workers."""
        self._claimer.forget_waits()
        self._tell_observers(self._report())
        try:
            await self._store.remove_worker(self._name)
        except StoreError:
            logger.warning("Worker %s stays listed as lost.", self._name, exc_info=True)

    def _report(self) -> WorkerReport:
        used = self._ledger.used_by_lane
        held = Resources()
        for amount in used.values():
            held += amount
        self.peaks.note_held(held)
        cpu, memory_mib = self._process_use()
        pool = self._store.pool_usage()
        return WorkerReport(
            name=self._name,
            running=len(self._running),
            stopping=self._is_stopping(),
            capacity=self._ledger.capacity,
            used=used,
            used_by_compute=self._ledger.used_by_compute,
            tenant_rule=self._rules.fixed,
            tenant_rules=self._rules.limits,
            demands=self._demands,
            memory=None if self._memory is None else self._memory.look(),
            connections=ConnectionUse(
                size=pool.size,
                in_use=pool.in_use,
                waiting=pool.waiting,
                most_in_use=pool.most_in_use,
            ),
            process_cpu_seconds=cpu,
            process_memory_mib=memory_mib,
            peak_used=self.peaks.held,
            compute=dict(self.peaks.compute),
        )

    def _process_use(self) -> tuple[float | None, int | None]:
        if self._read_process is None:
            return None, None
        try:
            return self._read_process()
        except (OSError, ValueError):
            logger.warning(
                "Worker %s could not read its own CPU time or memory.", self._name, exc_info=True
            )
            return None, None

    def _tell_observers(self, report: WorkerReport) -> None:
        """Tell observers the same, and which jobs the last look passed over."""
        self._events.emit(
            WorkerSampled(
                worker=self._name,
                running=report.running,
                used=report.used,
                used_by_compute=report.used_by_compute,
                capacity=report.capacity,
                pool=self._store.pool_usage(),
                waiting=self._claimer.waiting,
                oldest_wait_seconds=self._claimer.oldest_wait_seconds,
                wakeups_degraded=self._transport is not None and self._transport.degraded,
                events_dropped=self._events.dropped,
            )
        )
