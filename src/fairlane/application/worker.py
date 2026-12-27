"""The worker: takes jobs on, runs them and reports how they ended."""

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import timedelta
from enum import Enum, auto
from typing import Any

from fairlane import _jitter
from fairlane.application.claim import Intake
from fairlane.application.execute import Executor, run_attempt, unconfirmed
from fairlane.application.memory import MemoryWatch
from fairlane.application.observe import EventStream
from fairlane.application.own_hold import OwnHold
from fairlane.application.own_order import OwnOrder, Pick
from fairlane.application.progress import ProgressKeeper
from fairlane.application.recover import RECLAIMED_PER_ROUND, LeaseKeeper
from fairlane.application.settle import OutcomeWriter
from fairlane.application.tenants import RuleBook
from fairlane.application.wakeup import WakeSignal, WakeTransport
from fairlane.domain.events import (
    AttemptEnded,
    AttemptStarted,
    JobLost,
    JobReference,
    Observer,
    WorkerSampled,
)
from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import Job, JobEvent, JobState, Profile, Progress
from fairlane.domain.jobs.operations import Operation, require_plain
from fairlane.domain.jobs.policies import EVENT_OF_STATE
from fairlane.domain.jobs.ports import JobStore, Settlement, Step, WorkFilter
from fairlane.domain.jobs.registration import JobOptions, JobRegistry
from fairlane.domain.scheduling.budget import ResourceLedger
from fairlane.domain.scheduling.capacity import Capacity, Mode
from fairlane.domain.scheduling.order import order_for
from fairlane.domain.scheduling.picker import Picker
from fairlane.domain.scheduling.ports import SchedulingPolicy
from fairlane.domain.scheduling.resources import Resources, least
from fairlane.domain.scheduling.sizing import KINDS_SHOWN, OTHER
from fairlane.domain.workers import ComputeUse, ConnectionUse, WorkerReport
from fairlane.errors import ConfigurationError, StoreError

logger = logging.getLogger("fairlane.worker")


OUTAGE_PAUSE_SECONDS = 0.5
LONGEST_OUTAGE_PAUSE_SECONDS = 5.0
SCHEDULES_PER_ROUND = 50
SCHEDULES_HEAD_START_SECONDS = 0.5
"""How long a look at the queue waits for due schedules, whose jobs it could then start."""
UPKEEP_PAUSE_SECONDS = 0.05
"""The shortest time between two upkeeps, however often something new is reported."""


class StopReason(Enum):
    """Why a running job is being stopped from outside its handler."""

    SHUTDOWN = auto()
    CANCELLED = auto()
    LEASE_LOST = auto()


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerOptions:
    """How often a worker looks around, how long it waits and what it keeps."""

    lease_seconds: float
    poll_seconds: float
    drain_seconds: float
    report_seconds: float
    max_result_bytes: int
    keep_error_messages: bool
    jobs_ahead: int


class WorkerRunner:
    """Runs jobs until it is stopped. Each run needs a new one."""

    def __init__(
        self,
        *,
        store: JobStore,
        registry: JobRegistry,
        capacity: Capacity,
        policy: SchedulingPolicy,
        options: WorkerOptions,
        signal: WakeSignal,
        name: str,
        executors: Mapping[Profile, Executor],
        memory: MemoryWatch | None = None,
        pick: Pick | None = None,
        transport: WakeTransport | None = None,
        observers: Sequence[Observer] = (),
        read_process: Callable[[], tuple[float, int]] | None = None,
    ) -> None:
        self.name = name
        self._store = store
        self._registry = registry
        self._options = options
        self._signal = signal
        self._executors = executors
        self._memory = memory
        self._read_process = read_process
        self._transport = transport
        self._peak_used = Resources()
        self._compute: dict[str, ComputeUse] = {}
        self._events = EventStream(observers)
        self._rules = RuleBook(policy.tenant_rule, mode=capacity.mode, worker=name)
        runnable = registry.runnable(capacity, executors)
        self._demands = {(each.kind, each.version): each.demand for each in registry.options}
        self._ledger = ResourceLedger(capacity, smallest=least(each.demand for each in runnable))
        self._capacity_freed = asyncio.Event()
        self.stopping = False
        self._ending = False
        """Whether the run is over, also when it was cancelled."""
        self._upkeep_at = 0.0
        self._last_upkeep = 0.0
        self._failed_rounds = 0
        self._scheduling: asyncio.Task[float | None] | None = None
        """Submits due schedules, for longer than one round when one of them has to wait."""
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._stop_reasons: dict[str, StopReason] = {}
        self._ended: set[str] = set()
        """Ids of the jobs whose outcome is being stored, which nothing may stop any more."""
        self._leaving: dict[str, Job] = {}
        """Jobs whose work has ended and whose outcome is being stored. Their places are free."""
        self._finished: set[str] = set()
        """Ids of the running jobs that their handlers have ended themselves, as succeeded."""
        self._leases = LeaseKeeper(
            store, lease_seconds=options.lease_seconds, on_lost=self._abandon
        )
        self._progress = ProgressKeeper(store)
        self._outcomes = OutcomeWriter(store)
        order = order_for(capacity, policy)
        if pick is not None:
            order = OwnOrder(pick, otherwise=order, worker=name)
        self._intake = Intake(
            store=store,
            scheduler=Picker(capacity, policy, order=order, hold=OwnHold(policy, worker=name)),
            ledger=self._ledger,
            rules=self._rules,
            work=WorkFilter(
                lanes=capacity.served,
                kinds=_groups(runnable, capacity),
                by_tenant=capacity.mode is Mode.WEIGHTED,
            ),
            demand_of=lambda kind, version: registry.resolve(kind, version).options.demand,
            owner=name,
            lease_seconds=options.lease_seconds,
            unfinished=self._tasks,
            leaving=self._leaving,
            jobs_ahead=options.jobs_ahead,
            memory=memory,
        )

    @property
    def running(self) -> Sequence[str]:
        """Ids of the jobs this worker is running."""
        return tuple(self._tasks)

    def stop(self) -> None:
        """Take on no more jobs and let ``run`` finish what is running."""
        self.stopping = True
        self._signal.wake()

    async def run(self) -> None:
        """Work until stopped, then drain. Nothing is touched when the schema does not fit.

        An error that nobody expected, also one in the background, ends the worker and is raised.
        """
        await self._store.check_schema()
        self._events.start()
        background: list[asyncio.Task[Any]] = []
        try:
            await self._report()
            needed = [
                asyncio.create_task(self._keep_reporting()),
                asyncio.create_task(self._leases.run()),
                asyncio.create_task(self._progress.run()),
            ]
            for task in needed:
                task.add_done_callback(lambda _: self._signal.wake())
            background += needed
            background.append(asyncio.create_task(self._hear(self._store.listen)))
            if self._transport is not None:
                background.append(asyncio.create_task(self._hear(self._transport.listen)))
            while not self.stopping:
                await self._signal.wait(await self._round())
                _raise_failure(needed)
            await self._drain()
            _raise_failure(needed)
        finally:
            self._ending = True  # A job that ends now lets no other start.
            if self._scheduling is not None:
                background.append(self._scheduling)
            for job_id in self._tasks.keys() - self._leaving.keys():
                self._stop_reasons.setdefault(job_id, StopReason.SHUTDOWN)
                _cancel(self._tasks[job_id])
            for task in background:
                _cancel(task)
            await asyncio.gather(*self._tasks.values(), *background, return_exceptions=True)
            await self._give_back_ahead()
            await self._outcomes.close()
            for executor in self._executors.values():
                await executor.close()
            await self._sign_off()
            await self._events.close()

    async def _hear(self, listen: Callable[[Callable[[], None]], Awaitable[None]]) -> None:
        """Listen for new work. A worker finds it without that too, only later."""
        try:
            await listen(self._signal.wake)
        except Exception:
            logger.exception(
                "Worker %s cannot listen for new work any more. Polling goes on.", self.name
            )

    async def _keep_reporting(self) -> None:
        while True:
            await asyncio.sleep(self._options.report_seconds)
            await self._report()

    async def _report(self) -> None:
        """Tell operators how this worker is doing. A failed report never stops work."""
        report = self._own_report()
        self._sample(report)
        try:
            await self._store.report_worker(report, next_in_seconds=self._options.report_seconds)
        except StoreError:
            logger.warning("Worker %s could not report its state.", self.name, exc_info=True)

    def _own_report(self) -> WorkerReport:
        used = self._ledger.used_by_lane
        held = Resources()
        for amount in used.values():
            held += amount
        self._peak_used = Resources(
            cpu_millicores=max(self._peak_used.cpu_millicores, held.cpu_millicores),
            memory_mib=max(self._peak_used.memory_mib, held.memory_mib),
            tasks=max(self._peak_used.tasks, held.tasks),
            processes=max(self._peak_used.processes, held.processes),
        )
        cpu, memory_mib = self._process_use()
        pool = self._store.pool_usage()
        return WorkerReport(
            name=self.name,
            running=len(self._tasks),
            stopping=self.stopping,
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
            peak_used=self._peak_used,
            compute=dict(self._compute),
        )

    def _process_use(self) -> tuple[float | None, int | None]:
        if self._read_process is None:
            return None, None
        try:
            return self._read_process()
        except (OSError, ValueError):
            logger.warning(
                "Worker %s could not read its own CPU time or memory.", self.name, exc_info=True
            )
            return None, None

    def _remember_child(self, job: Job, executor: Executor) -> None:
        seen = executor.take_child_use(job.id)
        if seen is None:
            return
        cpu_seconds, memory_mib = seen
        kind = job.submission.kind
        if kind not in self._compute and len(self._compute) >= KINDS_SHOWN:
            kind = OTHER
        previous = self._compute.get(kind)
        if previous is None:
            self._compute[kind] = ComputeUse(
                attempts=1,
                cpu_seconds=cpu_seconds,
                cpu_shortest_seconds=cpu_seconds,
                cpu_peak_seconds=cpu_seconds,
                memory_peak_mib=memory_mib,
            )
            return
        self._compute[kind] = ComputeUse(
            attempts=previous.attempts + 1,
            cpu_seconds=previous.cpu_seconds + cpu_seconds,
            cpu_shortest_seconds=min(previous.cpu_shortest_seconds, cpu_seconds),
            cpu_peak_seconds=max(previous.cpu_peak_seconds, cpu_seconds),
            memory_peak_mib=max(previous.memory_peak_mib, memory_mib),
        )

    def _sample(self, report: WorkerReport) -> None:
        """Tell observers the same, and which jobs the last look passed over."""
        self._events.emit(
            WorkerSampled(
                worker=self.name,
                running=report.running,
                used=report.used,
                used_by_compute=report.used_by_compute,
                capacity=report.capacity,
                pool=self._store.pool_usage(),
                waiting=self._intake.waiting,
                oldest_wait_seconds=self._intake.oldest_wait_seconds,
                wakeups_degraded=self._transport is not None and self._transport.degraded,
                events_dropped=self._events.dropped,
            )
        )

    async def _sign_off(self) -> None:
        self._intake.forget_waits()
        self._sample(self._own_report())
        try:
            await self._store.remove_worker(self.name)
        except StoreError:
            logger.warning("Worker %s stays listed as lost.", self.name, exc_info=True)

    async def _round(self) -> float:
        """Look at the queue once and return how long to wait before looking again.

        New jobs are started first. What else may be new, such as a cancellation, is looked at
        right after that.
        """
        try:
            overdue = time.monotonic() >= self._upkeep_at
            if overdue:
                await self._upkeep()
            news = self._signal.take_news()
            if news:
                soon = self._last_upkeep + UPKEEP_PAUSE_SECONDS
                self._upkeep_at = min(self._upkeep_at, soon)
            if not (overdue or news or self._ledger.places or self._intake.wanted_ahead):
                # Nothing could start. The next job to end asks for as many as fit by then.
                return self._upkeep_at - time.monotonic()
            due_in = await self._intake.fill(self._start, self._keep)
            self._start_ahead()  # A slot may have become free during the claim.
        except StoreError as exc:
            return self._wait_out_outage(exc)
        if self._failed_rounds:
            logger.info("Worker %s can read the queue again.", self.name)
            self._failed_rounds = 0
        until_upkeep = self._upkeep_at - time.monotonic()
        return until_upkeep if due_in is None else min(until_upkeep, due_in)

    def _wait_out_outage(self, error: StoreError) -> float:
        """Log an outage once, and look less often the longer it lasts."""
        if not self._failed_rounds:
            logger.error(
                "Worker %s cannot read the queue. It keeps trying.", self.name, exc_info=error
            )
        self._failed_rounds += 1
        poll = self._options.poll_seconds
        longest = max(poll, LONGEST_OUTAGE_PAUSE_SECONDS)
        grown = poll * 2.0 ** min(self._failed_rounds - 1, 16)
        return min(grown, longest) * _jitter.between(0.8, 1.2)

    async def _upkeep(self) -> None:
        """Do what must happen on time however many jobs keep the worker busy.

        It runs once per poll interval and soon after news arrives from outside, not whenever a
        job of this worker ends.
        """
        self._last_upkeep = time.monotonic()
        await self._store.reclaim(limit=RECLAIMED_PER_ROUND, report=self._report_lost)
        if self._tasks or self._intake.ahead:
            await self._stop_cancelled()
        run_in = await self._run_schedules()
        pause = self._poll_pause()
        self._upkeep_at = time.monotonic() + (pause if run_in is None else min(pause, run_in))

    async def _stop_cancelled(self) -> None:
        for job_id in await self._store.cancel_requests(self.name):
            if job := self._intake.drop_ahead(job_id):
                await self._end_unstarted([job], JobState.CANCELLED)
            self._stop_job(job_id, StopReason.CANCELLED)

    def _poll_pause(self) -> float:
        return self._options.poll_seconds * _jitter.between(0.8, 1.2)

    async def _run_schedules(self) -> float | None:
        """Submit the jobs of due schedules and return the seconds until the next one is due.

        A schedule may have to wait for a transaction of the application. This then goes on in the
        background, so that other jobs start in the meantime, and returns None.
        """
        if self._scheduling is None:
            self._scheduling = asyncio.create_task(
                self._store.run_schedules(limit=SCHEDULES_PER_ROUND), name="fairlane-schedules"
            )
            await asyncio.wait([self._scheduling], timeout=SCHEDULES_HEAD_START_SECONDS)
            if not self._scheduling.done():
                self._scheduling.add_done_callback(lambda _: self._signal.wake())
        if not self._scheduling.done():
            return None
        ended, self._scheduling = self._scheduling, None
        return ended.result()

    def _report_lost(self, job: Job, state: JobState) -> None:
        """Tell of a job that will not run again because the worker that ran it is gone."""
        if state is JobState.FAILED:
            text = "Job %s of kind %s failed for good because its worker is gone. Attempts: %d"
        elif state is JobState.UNCERTAIN:
            text = (
                "Job %s of kind %s is uncertain because its worker is gone and was in a step that"
                " must not repeat. Attempts: %d"
            )
        else:
            return
        logger.error(text, job.id, job.submission.kind, job.attempts)
        self._events.emit(JobLost(job=_reference(job), outcome=EVENT_OF_STATE[state]))

    def _start(self, job: Job, claimed_at: float) -> None:
        self._leases.hold(job, claimed_at=claimed_at)
        self._begin(job)

    def _keep(self, job: Job, claimed_at: float) -> None:
        """Own a job that was claimed ahead until a slot is free."""
        self._leases.hold(job, claimed_at=claimed_at)

    def _begin(self, job: Job, *, kept_seconds: float = 0.0) -> None:
        self._progress.hold(job)
        waited = job.started_at - job.due_at if job.started_at else timedelta()
        waited_seconds = max(0.0, waited.total_seconds()) + kept_seconds
        self._events.emit(AttemptStarted(job=_reference(job), waited_seconds=waited_seconds))
        self._tasks[job.id] = asyncio.create_task(self._run(job), name=f"fairlane-job-{job.id}")

    async def _run(self, job: Job) -> None:
        submission = job.submission
        context = JobContext(job, self)
        started = time.monotonic()
        outcome = JobEvent.LEASE_LOST
        settlement: Settlement | None = None
        executor: Executor | None = None
        try:
            definition = self._registry.resolve(submission.kind, submission.payload_version)
            executor = self._executors[definition.options.profile]
            settlement = await run_attempt(
                executor,
                job,
                definition,
                context,
                is_stopped=lambda: job.id in self._stop_reasons,
                keep_message=self._options.keep_error_messages,
            )
            self._make_room(job)
            if state := await self._settle(job, settlement):
                outcome = EVENT_OF_STATE[state]
        except asyncio.CancelledError:
            reason = self._stop_reasons.get(job.id, StopReason.SHUTDOWN)
            self._make_room(job)
            if reason is not StopReason.LEASE_LOST:
                # Work that had ended is not repeated because its outcome is still being stored.
                settlement = settlement or _settlement_when_stopped(reason, context)
                if state := await self._settle(job, settlement):
                    outcome = EVENT_OF_STATE[state]
            raise
        finally:
            if executor is not None:
                self._remember_child(job, executor)
            self._stop_reasons.pop(job.id, None)
            self._ended.discard(job.id)
            self._leaving.pop(job.id, None)
            self._leases.drop(job.id)
            self._progress.drop(job.id)
            self._ledger.release(job.id)  # For an attempt that could not begin.
            del self._tasks[job.id]
            duration = time.monotonic() - started
            self._events.emit(
                AttemptEnded(job=_reference(job), outcome=outcome, duration_seconds=duration)
            )
            self._announce_capacity()

    def _make_room(self, job: Job) -> None:
        """Let other jobs start while the outcome of an ended attempt is stored."""
        self._ended.add(job.id)
        self._leaving[job.id] = job
        self._ledger.release(job.id)
        self._start_ahead()
        self._announce_capacity()

    def _start_ahead(self) -> None:
        if not (self.stopping or self._ending):
            for job, kept_seconds in self._intake.start_ahead():
                self._begin(job, kept_seconds=kept_seconds)

    async def _give_back_ahead(self) -> None:
        """Return the jobs claimed ahead to the queue as if they had not been claimed."""
        jobs = [self._intake.drop_ahead(job_id) for job_id in tuple(self._intake.ahead)]
        await self._end_unstarted([job for job in jobs if job is not None], JobState.WAITING)

    async def _end_unstarted(self, jobs: Sequence[Job], state: JobState) -> None:
        if not jobs:
            return
        try:
            await self._store.settle([(job, Settlement(state=state)) for job in jobs])
        except StoreError:
            logger.exception(
                "%d jobs stay with worker %s until their lease ends.", len(jobs), self.name
            )
        finally:
            for job in jobs:
                self._leases.drop(job.id)

    async def _settle(self, job: Job, settlement: Settlement) -> JobState | None:
        """Store an outcome and return the job's state, or None when the job was lost before."""
        if job.id in self._finished:
            self._finished.remove(job.id)
            if settlement.state is not JobState.SUCCEEDED:
                logger.warning("Job %s stays succeeded: its handler had finished it.", job.id)
            return JobState.SUCCEEDED
        settlement = replace(settlement, progress=self._progress.newest(job.id))
        try:
            state = await self._write_outcome(job, settlement)
        except StoreError:
            logger.exception("The outcome of job %s could not be recorded.", job.id)
            return None
        if state is None:
            logger.warning("Job %s changed hands before its outcome was recorded.", job.id)
        return state

    async def _write_outcome(self, job: Job, settlement: Settlement) -> JobState | None:
        """Write an outcome with others, and alone when that failed because of one of them."""
        try:
            return await self._outcomes.write(job, settlement)
        except StoreError:
            if self._leases.seconds_left(job.id) <= 0:
                raise
        alone = [(job, settlement)]
        stored = await self._while_leased(job, lambda: self._store.settle(alone))
        return stored.get(job.id)

    async def _while_leased[T](self, job: Job, write: Callable[[], Awaitable[T]]) -> T:
        """Repeat a write through a short outage for as long as this worker owns the job.

        Each write checks the lease and leaves the same row behind, so repeating one whose
        answer was lost is safe.
        """
        while True:
            try:
                return await write()
            except StoreError:
                if self._leases.seconds_left(job.id) <= 0:
                    raise
            await asyncio.sleep(min(self._options.poll_seconds, OUTAGE_PAUSE_SECONDS))

    def _stop_job(self, job_id: str, reason: StopReason) -> bool:
        """Stop a running handler. Once it has ended, the database decides what its outcome is."""
        if job_id not in self._tasks or job_id in self._stop_reasons or job_id in self._ended:
            return False
        self._stop_reasons[job_id] = reason
        _cancel(self._tasks[job_id])
        return True

    def _abandon(self, job_id: str) -> None:
        """Stop a job whose lease is gone. Another worker may be running it by now."""
        if self._intake.drop_ahead(job_id) or self._stop_job(job_id, StopReason.LEASE_LOST):
            logger.warning("Worker %s lost the lease of job %s and stops it.", self.name, job_id)

    async def _drain(self) -> None:
        await self._give_back_ahead()
        if not self._tasks:
            return
        cancelling = asyncio.create_task(self._keep_stopping_cancelled())
        try:
            await asyncio.wait(self._tasks.values(), timeout=self._options.drain_seconds)
            _raise_failure([cancelling])
        finally:
            cancelling.cancel()
            await asyncio.gather(cancelling, return_exceptions=True)

    async def _keep_stopping_cancelled(self) -> None:
        while True:
            try:
                await self._stop_cancelled()
            except StoreError:
                logger.warning(
                    "Worker %s cannot read which jobs were cancelled. Trying again.",
                    self.name,
                    exc_info=True,
                )
            await asyncio.sleep(self._poll_pause())

    # What handlers may ask for, through their context.

    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT:
        return await self._store.operate(operation, arguments, keywords)

    async def finish[ResultT](
        self,
        job: Job,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT:
        if job.id in self._finished:
            raise ConfigurationError(
                f"Job {job.id} has ended with an earlier finish. A handler can call it once."
            )
        definition = self._registry.resolve(job.submission.kind, job.submission.payload_version)
        progress = self._progress.newest(job.id)

        def settlement(result: ResultT) -> Settlement:
            require_plain(operation.name, result)
            text = definition.results.encode(result, max_bytes=self._options.max_result_bytes)
            return Settlement(state=JobState.SUCCEEDED, result=text, progress=progress)

        # From here on the database decides. A renewal that no longer finds the lease is no loss.
        self._ended.add(job.id)
        try:
            result = await self._store.finish(
                job, operation, arguments, keywords, settlement=settlement
            )
        except BaseException:
            self._ended.discard(job.id)
            if self._leases.seconds_left(job.id) <= 0:
                self._abandon(job.id)  # The end of the lease stopped nothing during the write.
            raise
        self._leases.drop(job.id)
        self._finished.add(job.id)
        return result

    async def step(self, job: Job, name: str) -> Step | None:
        return await self._store.step(job, name)

    async def start_step(self, job: Job, name: str) -> None:
        # Not repeated: the marker must be known to be stored before the step acts.
        await self._store.start_step(job, name)

    async def finish_step(self, job: Job, name: str, result: str) -> None:
        await self._while_leased(job, lambda: self._store.finish_step(job, name, result))

    async def clear_step(self, job: Job, name: str) -> None:
        await self._while_leased(job, lambda: self._store.clear_step(job, name))

    def report_progress(self, job: Job, progress: Progress) -> None:
        self._progress.report(job, progress)

    @asynccontextmanager
    async def without_cpu(self, job: Job) -> AsyncIterator[None]:
        if self._progress.holds(job):
            self._ledger.pause_cpu(job.id)
            self._announce_capacity()
        try:
            yield
        except asyncio.CancelledError:
            self._retake_cpu(job)
            raise
        except BaseException:
            await self._regain_cpu(job)
            raise
        await self._regain_cpu(job)

    async def _regain_cpu(self, job: Job) -> None:
        try:
            while self._progress.holds(job) and not self._ledger.resume_cpu(job.id):
                await self._capacity_freed.wait()
        except asyncio.CancelledError:
            self._retake_cpu(job)
            raise

    def _retake_cpu(self, job: Job) -> None:
        if self._progress.holds(job):  # A task left by an attempt changes nothing for the next.
            self._ledger.retake_cpu(job.id)

    def _announce_capacity(self) -> None:
        self._capacity_freed.set()  # Wakes those who wait now. The next ones wait for a new event.
        self._capacity_freed = asyncio.Event()
        self._signal.wake_for_capacity()


def _groups(
    runnable: Sequence[JobOptions], capacity: Capacity
) -> Sequence[Sequence[tuple[str, int]]]:
    """Look calculation jobs up apart when they have a maximum of their own.

    Those that wait for it would otherwise hide the jobs behind them.
    """
    apart = capacity.compute_most is not None
    groups: dict[bool, list[tuple[str, int]]] = {}
    for options in runnable:
        compute = apart and options.profile is Profile.COMPUTE
        groups.setdefault(compute, []).append((options.kind, options.version))
    return list(groups.values())


def _settlement_when_stopped(reason: StopReason, context: JobContext) -> Settlement:
    if context.unconfirmed_effect is not None:
        return unconfirmed(context.unconfirmed_effect, "The attempt was stopped.")
    if reason is StopReason.CANCELLED:
        return Settlement(state=JobState.CANCELLED)
    return Settlement(state=JobState.WAITING)


def _raise_failure(endless: Sequence[asyncio.Task[None]]) -> None:
    """Raise the error that ended a task which only an error can end."""
    for task in endless:
        if task.done():
            task.result()


def _cancel(task: asyncio.Task[Any]) -> None:
    """Cancel a task once it has taken its first step. Before that it could not clean up."""
    asyncio.get_running_loop().call_soon(task.cancel)


def _reference(job: Job) -> JobReference:
    submission = job.submission
    return JobReference(
        job_id=job.id,
        tenant=submission.tenant,
        owner=submission.owner,
        correlation_id=submission.correlation_id,
        kind=submission.kind,
        lane=submission.lane,
        attempt=job.attempts,
    )
