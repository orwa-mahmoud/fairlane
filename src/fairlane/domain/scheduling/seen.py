"""What a capacity report saw: kinds, workers, waiting jobs and the window."""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from statistics import median
from typing import Final

from fairlane.domain.jobs.ports import DueJob, EndedAttempt
from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.resources import Resources, most
from fairlane.domain.workers import ComputeUse, ConnectionUse, StoredWorker, WorkerHealth

KINDS_SHOWN: Final = 100
"""The most kinds named on their own. The rest are counted together as ``other``."""
FEW_ATTEMPTS: Final = 20
"""Fewer attempts than this give a range, not a single typical time or a single size."""
HISTORY_ROWS: Final = 10_000
"""The most ended attempts one report reads."""
WAITING_ROWS: Final = 10_000
"""The most waiting jobs one report reads."""
OTHER: Final = "other"
WINDOW_SECONDS: Final = 3_600.0
"""The default window: the last hour."""
RECORD_VERSION: Final = 1


@dataclass(frozen=True, slots=True, kw_only=True)
class TimeSeen:
    """A time that was observed. ``typical`` is None when too few attempts were seen."""

    attempts: int
    """How many attempts were measured."""
    shortest: float
    """The shortest time in seconds."""
    longest: float
    """The longest time in seconds."""
    average: float | None
    """The average in seconds, or None without attempts."""
    typical: float | None
    """The middle one of all times in seconds, or None when fewer than 20 attempts were seen."""


@dataclass(frozen=True, slots=True, kw_only=True)
class KindSeen:
    """What one kind did in one lane during the window."""

    kind: str
    """The kind of job. The least seen kinds stand together as ``other``."""
    lane: str
    """The lane its jobs waited in."""
    attempts: int
    """How many attempts ended in the window."""
    per_minute: float
    """How many ended in one minute."""
    running: TimeSeen
    """How long an attempt ran."""
    waiting: TimeSeen | None
    """How long jobs were due before they started, or None when that was not seen."""
    reserved: Resources
    """The most that one of its jobs reserves."""
    compute: bool
    """Whether it is a calculation job, which runs in a child process."""
    child_cpu: TimeSeen | None
    """CPU time in the child process since the workers started, or None for other jobs."""
    child_memory_mib: int | None
    """The most memory a child process had needed by the end of such a job. A child runs one job
    after another, so an earlier job may have caused it."""
    too_few: bool
    """Whether fewer than 20 attempts were seen, too few for a typical time."""

    def places(self, window_seconds: float) -> float:
        """How many places this kind holds if its arrival rate and average run continue."""
        if self.running.average is None or window_seconds <= 0:
            return 0.0
        return (self.attempts / window_seconds) * self.running.average


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerSeen:
    """One worker as its latest report describes it, with what is left."""

    name: str
    """The name of the worker."""
    health: str
    """Whether it reports, is stopping or was lost."""
    mode: Mode
    """Whether it counts jobs, or CPU and memory."""
    running: int
    """How many jobs it runs."""
    used: Resources
    """What its running jobs reserve."""
    total: Resources
    """What its jobs may reserve together."""
    peak_used: Resources | None
    """The most that was reserved at once since it started."""
    process_cpu_seconds: float | None
    """CPU time of the worker's own process since it started."""
    process_memory_mib: int | None
    """The most memory the worker's own process has needed."""
    connections: ConnectionUse | None
    """How busy its database connections are."""
    paused: bool
    """Whether it starts nothing new because too much memory is really in use."""

    @property
    def left(self) -> Resources:
        """What this worker still has free."""
        return self.total - self.used


@dataclass(frozen=True, slots=True, kw_only=True)
class WaitingSeen:
    """Jobs of one kind and lane whose time has come and that no worker has started."""

    kind: str
    """The kind of job."""
    lane: str
    """The lane they wait in."""
    jobs: int
    """How many wait."""
    oldest_due_at: datetime
    """When the oldest of them could have started."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Demand:
    """The sums a report is made from. A record file holds the same, without tenants or ids."""

    window_starts_at: datetime
    """When the window starts. It is later than asked when the history had more attempts than
    were read."""
    window_ends_at: datetime
    """When the window ends: the time of the report."""
    history_rows: int
    """How many ended attempts were read, at most 10,000."""
    history_cut: bool
    """Whether there were more."""
    waiting_cut: bool
    """Whether more than 10,000 jobs wait, of which the first were read."""
    kinds: tuple[KindSeen, ...]
    """What each kind of job did."""
    workers: tuple[WorkerSeen, ...]
    """The workers and their load."""
    waiting: tuple[WaitingSeen, ...]
    """The jobs that could start and have not."""

    @property
    def attempts(self) -> int:
        """How many attempts ended in the window."""
        return sum(kind.attempts for kind in self.kinds)

    @property
    def waiting_jobs(self) -> int:
        """How many jobs could start and have not."""
        return sum(item.jobs for item in self.waiting)

    @property
    def window_seconds(self) -> float:
        """How long the window is."""
        return max((self.window_ends_at - self.window_starts_at).total_seconds(), 1.0)


def demand_of(
    *,
    window_starts_at: datetime,
    window_ends_at: datetime,
    attempts: Sequence[EndedAttempt],
    history_cut: bool,
    waiting: Sequence[DueJob],
    waiting_cut: bool,
    workers: Sequence[StoredWorker],
) -> Demand:
    """Reduce what was read to the sums a report and a record need."""
    starts = window_starts_at
    if history_cut and attempts:
        starts = min(attempt.ended_at for attempt in attempts)
    compute = _compute_of(workers)
    window = max((window_ends_at - starts).total_seconds(), 1.0)
    return Demand(
        window_starts_at=starts,
        window_ends_at=window_ends_at,
        history_rows=len(attempts),
        history_cut=history_cut,
        waiting_cut=waiting_cut,
        kinds=_kinds(attempts, compute, window),
        workers=tuple(_worker_seen(worker) for worker in workers),
        waiting=_waiting(waiting),
    )


def running(worker: WorkerSeen) -> bool:
    return worker.health == WorkerHealth.RUNNING.value


def oldest_wait(waiting: Sequence[WaitingSeen]) -> WaitingSeen | None:
    if not waiting:
        return None
    return min(waiting, key=lambda item: item.oldest_due_at)


def _kinds(
    attempts: Sequence[EndedAttempt], compute: Mapping[str, ComputeUse], window: float
) -> tuple[KindSeen, ...]:
    grouped: dict[tuple[str, str], list[EndedAttempt]] = defaultdict(list)
    for attempt in attempts:
        grouped[attempt.kind, attempt.lane].append(attempt)
    ranked = sorted(grouped.items(), key=lambda item: (-len(item[1]), item[0]))
    shown = ranked[:KINDS_SHOWN]
    rest = ranked[KINDS_SHOWN:]
    kinds = [_kind_seen(kind, lane, rows, compute, window) for (kind, lane), rows in shown]
    if rest:
        rows = [attempt for _, group in rest for attempt in group]
        kinds.append(_kind_seen(OTHER, OTHER, rows, compute, window))
    return tuple(kinds)


def _kind_seen(
    kind: str,
    lane: str,
    rows: Sequence[EndedAttempt],
    compute: Mapping[str, ComputeUse],
    window: float,
) -> KindSeen:
    running_times = _times([(row.ended_at - row.started_at).total_seconds() for row in rows])
    waits = [
        (row.started_at - row.due_at).total_seconds()
        for row in rows
        if row.started_at >= row.due_at
    ]
    child = compute.get(kind) if kind != OTHER else None
    reserved = most(row.demand for row in rows)
    return KindSeen(
        kind=kind,
        lane=lane,
        attempts=len(rows),
        per_minute=len(rows) * 60.0 / window,
        running=running_times,
        waiting=_times(waits) if waits else None,
        reserved=reserved,
        compute=reserved.processes > 0 or child is not None,
        child_cpu=_child_cpu(child),
        child_memory_mib=None if child is None else child.memory_peak_mib,
        too_few=len(rows) < FEW_ATTEMPTS,
    )


def _child_cpu(child: ComputeUse | None) -> TimeSeen | None:
    if child is None:
        return None
    average = child.cpu_seconds / child.attempts
    typical = None if child.attempts < FEW_ATTEMPTS else average
    return TimeSeen(
        attempts=child.attempts,
        shortest=child.cpu_shortest_seconds,
        longest=child.cpu_peak_seconds,
        average=average,
        typical=typical,
    )


def _times(values: Sequence[float]) -> TimeSeen:
    cleaned = [max(0.0, value) for value in values]
    if not cleaned:
        return TimeSeen(attempts=0, shortest=0.0, longest=0.0, average=None, typical=None)
    average = sum(cleaned) / len(cleaned)
    typical = None if len(cleaned) < FEW_ATTEMPTS else float(median(cleaned))
    return TimeSeen(
        attempts=len(cleaned),
        shortest=min(cleaned),
        longest=max(cleaned),
        average=average,
        typical=typical,
    )


def _worker_seen(stored: StoredWorker) -> WorkerSeen:
    report = stored.report
    used = report.total_used
    return WorkerSeen(
        name=report.name,
        health=stored.health.value,
        mode=report.capacity.mode,
        running=report.running,
        used=used,
        total=report.capacity.total,
        peak_used=report.peak_used,
        process_cpu_seconds=report.process_cpu_seconds,
        process_memory_mib=report.process_memory_mib,
        connections=report.connections,
        paused=report.memory is not None and report.memory.paused,
    )


def _waiting(jobs: Sequence[DueJob]) -> tuple[WaitingSeen, ...]:
    grouped: dict[tuple[str, str], list[DueJob]] = defaultdict(list)
    for job in jobs:
        grouped[job.kind, job.lane].append(job)
    found = [
        WaitingSeen(
            kind=kind,
            lane=lane,
            jobs=len(rows),
            oldest_due_at=min(job.due_at for job in rows),
        )
        for (kind, lane), rows in grouped.items()
    ]
    return tuple(sorted(found, key=lambda item: (item.oldest_due_at, item.kind, item.lane)))


def _compute_of(workers: Sequence[StoredWorker]) -> dict[str, ComputeUse]:
    found: dict[str, ComputeUse] = {}
    for worker in workers:
        for kind, used in worker.report.compute.items():
            previous = found.get(kind)
            found[kind] = used if previous is None else previous.joined(used)
    return found
