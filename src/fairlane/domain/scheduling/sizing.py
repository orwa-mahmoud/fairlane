"""Turns observed demand into a size for a worker, without changing any worker."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from math import ceil
from statistics import median
from typing import Final

from fairlane.domain.jobs.ports import DueJob, EndedAttempt
from fairlane.domain.scheduling.capacity import Capacity, Mode
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.workers import ComputeUse, ConnectionUse, StoredWorker, WorkerHealth
from fairlane.errors import ConfigurationError

KINDS_SHOWN: Final = 100
"""The most kinds named on their own. The rest are counted together as ``other``."""
FEW_ATTEMPTS: Final = 20
"""Fewer attempts than this give a range, not a single typical time or a single size."""
HISTORY_ROWS: Final = 10_000
"""The most ended attempts one report reads."""
WAITING_ROWS: Final = 10_000
"""The most waiting jobs one report reads."""
HEADROOM: Final = 0.2
"""The share of CPU and memory a suggestion leaves free."""
OTHER: Final = "other"
WINDOW_SECONDS: Final = 3_600.0
"""The default window: the last hour."""
RECORD_VERSION: Final = 1
LANES_FOR_SPLIT: Final = 2
"""A role split needs waits on at least this many lanes."""


@dataclass(frozen=True, slots=True, kw_only=True)
class TimeSeen:
    """A time that was observed. ``typical`` is None when too few attempts were seen."""

    attempts: int
    shortest: float
    longest: float
    typical: float | None


@dataclass(frozen=True, slots=True, kw_only=True)
class KindSeen:
    """What one kind did in one lane during the window."""

    kind: str
    lane: str
    attempts: int
    per_minute: float
    running: TimeSeen
    waiting: TimeSeen | None
    reserved: Resources
    compute: bool
    child_cpu: TimeSeen | None
    child_memory_mib: int | None
    too_few: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerSeen:
    """One worker as its latest report describes it, with what is left."""

    name: str
    health: str
    mode: Mode
    used: Resources
    total: Resources
    left: Resources
    peak_used: Resources | None
    process_cpu_seconds: float | None
    process_memory_mib: int | None
    connections: ConnectionUse | None
    paused: bool
    counted_as_asked: bool
    """False when the asked size counts a different resource than the worker does now."""


@dataclass(frozen=True, slots=True, kw_only=True)
class AskedSize:
    """A size an operator wants the report to try. None keeps the workers as they are."""

    jobs_at_once: int | None = None
    cpu_millicores: int | None = None
    memory_mib: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class Suggestion:
    """A size for each way to set up a worker, with the assumptions that produced it."""

    jobs_at_once: int | None
    cpu_millicores: int | None
    memory_mib: int | None
    role_split: str | None
    assumptions: tuple[str, ...]
    too_few: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class CapacityReport:
    """What an operator needs to choose the size of a worker."""

    window_starts_at: datetime
    window_ends_at: datetime
    attempts: int
    history_rows: int
    history_cut: bool
    waiting_cut: bool
    kinds: tuple[KindSeen, ...]
    workers: tuple[WorkerSeen, ...]
    waiting: int
    oldest_wait_seconds: float | None
    oldest_wait_lane: str | None
    oldest_wait_kind: str | None
    bottleneck: str
    refused: str | None
    suggestion: Suggestion
    asked: AskedSize = field(default_factory=AskedSize)


@dataclass(frozen=True, slots=True, kw_only=True)
class Observed:
    """The sums a report is made from. A record file holds the same, without tenants or ids."""

    window_starts_at: datetime
    window_ends_at: datetime
    attempts: tuple[EndedAttempt, ...]
    history_cut: bool
    waiting: tuple[DueJob, ...]
    waiting_cut: bool
    workers: tuple[StoredWorker, ...]
    compute: Mapping[str, ComputeUse]


def report_of(
    observed: Observed, *, asked: AskedSize | None = None, now: datetime | None = None
) -> CapacityReport:
    """Return the capacity report for these observations.

    ``asked`` is a size to try. A size in which a seen job can never fit is refused by name.
    """
    asked = asked or AskedSize()
    ends = now or observed.window_ends_at
    kinds = _kinds(observed)
    workers = tuple(_worker_seen(worker, asked) for worker in observed.workers)
    refused = _refused(kinds, workers, asked)
    oldest = _oldest(observed.waiting, ends)
    return CapacityReport(
        window_starts_at=observed.window_starts_at,
        window_ends_at=observed.window_ends_at,
        attempts=sum(kind.attempts for kind in kinds),
        history_rows=len(observed.attempts),
        history_cut=observed.history_cut,
        waiting_cut=observed.waiting_cut,
        kinds=kinds,
        workers=workers,
        waiting=len(observed.waiting),
        oldest_wait_seconds=None if oldest is None else oldest[0],
        oldest_wait_lane=None if oldest is None else oldest[1].lane,
        oldest_wait_kind=None if oldest is None else oldest[1].kind,
        bottleneck=_bottleneck(kinds, workers, observed.waiting, refused, asked),
        refused=refused,
        suggestion=_suggestion(kinds, observed, ends),
        asked=asked,
    )


def require_possible(report: CapacityReport) -> None:
    """Refuse a size in which a seen job can never run."""
    if report.refused is not None:
        raise ConfigurationError(report.refused)


def asked_fits(asked: AskedSize) -> bool:
    """Tell whether the operator named a size to try."""
    return (
        asked.jobs_at_once is not None
        or asked.cpu_millicores is not None
        or asked.memory_mib is not None
    )


def _kinds(observed: Observed) -> tuple[KindSeen, ...]:
    grouped: dict[tuple[str, str], list[EndedAttempt]] = {}
    for attempt in observed.attempts:
        grouped.setdefault((attempt.kind, attempt.lane), []).append(attempt)
    ranked = sorted(grouped.items(), key=lambda item: (-len(item[1]), item[0]))
    shown = ranked[:KINDS_SHOWN]
    rest = ranked[KINDS_SHOWN:]
    kinds = [_kind_seen(kind, lane, rows, observed) for (kind, lane), rows in shown]
    if rest:
        rows = [attempt for _, group in rest for attempt in group]
        kinds.append(_kind_seen(OTHER, OTHER, rows, observed))
    return tuple(kinds)


def _kind_seen(
    kind: str,
    lane: str,
    rows: Sequence[EndedAttempt],
    observed: Observed,
) -> KindSeen:
    window = max((observed.window_ends_at - observed.window_starts_at).total_seconds(), 1.0)
    running = _times([(row.ended_at - row.started_at).total_seconds() for row in rows])
    waits = [
        (row.started_at - row.due_at).total_seconds()
        for row in rows
        if row.started_at >= row.due_at
    ]
    reserved = _largest(row.demand for row in rows)
    child = observed.compute.get(kind) if kind != OTHER else None
    return KindSeen(
        kind=kind,
        lane=lane,
        attempts=len(rows),
        per_minute=len(rows) * 60.0 / window,
        running=running,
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
    typical = None if child.attempts < FEW_ATTEMPTS else child.cpu_seconds / child.attempts
    return TimeSeen(
        attempts=child.attempts,
        shortest=child.cpu_shortest_seconds,
        longest=child.cpu_peak_seconds,
        typical=typical,
    )


def _times(values: Sequence[float]) -> TimeSeen:
    cleaned = [max(0.0, value) for value in values]
    if not cleaned:
        return TimeSeen(attempts=0, shortest=0.0, longest=0.0, typical=None)
    typical = None if len(cleaned) < FEW_ATTEMPTS else float(median(cleaned))
    return TimeSeen(
        attempts=len(cleaned),
        shortest=min(cleaned),
        longest=max(cleaned),
        typical=typical,
    )


def _largest(amounts: Iterable[Resources]) -> Resources:
    found = list(amounts)
    if not found:
        return Resources()
    return Resources(
        cpu_millicores=max(amount.cpu_millicores for amount in found),
        memory_mib=max(amount.memory_mib for amount in found),
        tasks=max(amount.tasks for amount in found),
        processes=max(amount.processes for amount in found),
    )


def _worker_seen(stored: StoredWorker, asked: AskedSize) -> WorkerSeen:
    report = stored.report
    capacity = _capacity_for(report.capacity, asked)
    same_mode = capacity.mode is report.capacity.mode
    used = report.total_used if same_mode else _held_in(capacity.mode, stored)
    left = capacity.total - used
    return WorkerSeen(
        name=report.name,
        health=stored.health.value,
        mode=capacity.mode,
        used=used,
        total=capacity.total,
        left=left,
        peak_used=report.peak_used,
        process_cpu_seconds=report.process_cpu_seconds,
        process_memory_mib=report.process_memory_mib,
        connections=report.connections,
        paused=report.memory is not None and report.memory.paused,
        counted_as_asked=same_mode or not asked_fits(asked),
    )


def _held_in(mode: Mode, stored: StoredWorker) -> Resources:
    if mode is Mode.FIFO:
        return Resources(tasks=stored.report.running)
    return Resources()


def _running(worker: WorkerSeen) -> bool:
    return worker.health == WorkerHealth.RUNNING.value


def _capacity_for(capacity: Capacity, asked: AskedSize) -> Capacity:
    if not asked_fits(asked):
        return capacity
    if asked.jobs_at_once is not None:
        return Capacity(
            mode=Mode.FIFO,
            total=Resources(tasks=asked.jobs_at_once),
            lanes=capacity.lanes,
            compute_most=capacity.compute_most,
        )
    cpu = (
        asked.cpu_millicores if asked.cpu_millicores is not None else capacity.total.cpu_millicores
    )
    memory = asked.memory_mib if asked.memory_mib is not None else capacity.total.memory_mib
    return Capacity(
        mode=Mode.WEIGHTED,
        total=Resources(cpu_millicores=cpu, memory_mib=memory),
        lanes=capacity.lanes,
        compute_most=capacity.compute_most,
    )


def _refused(
    kinds: Sequence[KindSeen], workers: Sequence[WorkerSeen], asked: AskedSize
) -> str | None:
    if not asked_fits(asked):
        return None
    _require_asked(asked)
    live = [worker for worker in workers if _running(worker)]
    targets = live or list(workers)
    if not targets:
        return _never_fits_alone(kinds, asked)
    for kind in kinds:
        if kind.kind == OTHER:
            continue
        if all(_never(kind, worker, asked) for worker in targets):
            return (
                f"{kind.kind} can never fit in that size. Give the worker more room, "
                "or lower what the job reserves."
            )
    return None


def _require_asked(asked: AskedSize) -> None:
    if asked.jobs_at_once is not None and asked.jobs_at_once < 1:
        raise ConfigurationError("jobs_at_once must be a whole number from 1.")
    mixed = asked.cpu_millicores is not None or asked.memory_mib is not None
    if asked.jobs_at_once is not None and mixed:
        raise ConfigurationError("Give a number of jobs, or CPU and memory, not both.")
    if asked.jobs_at_once is None and (asked.cpu_millicores is None) != (asked.memory_mib is None):
        raise ConfigurationError("Give --cpu-millicores and --memory-mib together.")
    for name, value in (
        ("cpu_millicores", asked.cpu_millicores),
        ("memory_mib", asked.memory_mib),
    ):
        if value is not None and value < 1:
            raise ConfigurationError(f"{name} must be a whole number from 1.")


def _never(kind: KindSeen, worker: WorkerSeen, asked: AskedSize) -> bool:
    if asked.jobs_at_once is not None:
        return False
    need_cpu = max(kind.reserved.cpu_millicores, 0)
    need_memory = max(kind.reserved.memory_mib, kind.child_memory_mib or 0)
    cpu = asked.cpu_millicores if asked.cpu_millicores is not None else worker.total.cpu_millicores
    memory = asked.memory_mib if asked.memory_mib is not None else worker.total.memory_mib
    if worker.mode is Mode.FIFO and asked.cpu_millicores is None:
        return False
    return need_cpu > cpu or need_memory > memory


def _never_fits_alone(kinds: Sequence[KindSeen], asked: AskedSize) -> str | None:
    dummy = WorkerSeen(
        name="",
        health=WorkerHealth.RUNNING.value,
        mode=Mode.FIFO if asked.jobs_at_once is not None else Mode.WEIGHTED,
        used=Resources(),
        total=Resources(
            tasks=asked.jobs_at_once or 0,
            cpu_millicores=asked.cpu_millicores or 0,
            memory_mib=asked.memory_mib or 0,
        ),
        left=Resources(),
        peak_used=None,
        process_cpu_seconds=None,
        process_memory_mib=None,
        connections=None,
        paused=False,
        counted_as_asked=True,
    )
    for kind in kinds:
        if kind.kind != OTHER and _never(kind, dummy, asked):
            return (
                f"{kind.kind} can never fit in that size. Give the worker more room, "
                "or lower what the job reserves."
            )
    return None


def _oldest(waiting: Sequence[DueJob], now: datetime) -> tuple[float, DueJob] | None:
    if not waiting:
        return None
    oldest = min(waiting, key=lambda job: job.due_at)
    return max(0.0, (now - oldest.due_at).total_seconds()), oldest


def _bottleneck(
    kinds: Sequence[KindSeen],
    workers: Sequence[WorkerSeen],
    waiting: Sequence[DueJob],
    refused: str | None,
    asked: AskedSize,
) -> str:
    if refused is not None:
        return refused
    live = [worker for worker in workers if _running(worker)]
    blocked = _blocked(live)
    if blocked is not None:
        return blocked
    if asked_fits(asked) and any(not worker.counted_as_asked for worker in live):
        return _other_mode(asked, waiting)
    if not waiting:
        return "Nothing is waiting. The workers have room for the work that arrived."
    return _waiting_limit(live, waiting)


def _blocked(live: Sequence[WorkerSeen]) -> str | None:
    if not live:
        return "No worker is reporting. Start a worker."
    if any(worker.paused for worker in live):
        return "A worker starts nothing new because too much memory is really in use."
    busy_pool = [
        worker
        for worker in live
        if worker.connections is not None
        and (worker.connections.waiting > 0 or worker.connections.in_use >= worker.connections.size)
    ]
    if not busy_pool:
        return None
    names = ", ".join(worker.name for worker in busy_pool)
    return f"Database connections are the limit on {names}."


def _other_mode(asked: AskedSize, waiting: Sequence[DueJob]) -> str:
    size = (
        f"{asked.jobs_at_once} jobs at once"
        if asked.jobs_at_once is not None
        else f"{asked.cpu_millicores} millicores and {asked.memory_mib} MiB"
    )
    waits = "" if not waiting else f" {waiting[0].kind} waits."
    return (
        f"The workers now count a different resource than that size. "
        f"A worker of {size} would be a different setup.{waits}"
    )


def _waiting_limit(live: Sequence[WorkerSeen], waiting: Sequence[DueJob]) -> str:
    full = [worker for worker in live if not _has_room(worker)]
    if full and len(full) == len(live):
        return _full_text(full[0], waiting[0])
    tight = _tightest(live)
    oldest = min(waiting, key=lambda job: job.due_at)
    return f"{oldest.kind} waits on lane {oldest.lane}. {tight.name} has {_left_text(tight)} left."


def _has_room(worker: WorkerSeen) -> bool:
    if worker.mode is Mode.FIFO:
        return worker.left.tasks > 0
    return worker.left.cpu_millicores > 0 and worker.left.memory_mib > 0


def _full_text(worker: WorkerSeen, waiting: DueJob) -> str:
    if worker.mode is Mode.FIFO:
        return (
            f"Workers are full: {worker.used.tasks} of {worker.total.tasks} jobs run. "
            f"{waiting.kind} waits. Raise jobs_at_once, or add a worker."
        )
    return (
        f"Workers are full: {worker.used.cpu_millicores} of {worker.total.cpu_millicores} "
        f"millicores and {worker.used.memory_mib} of {worker.total.memory_mib} MiB are held. "
        f"{waiting.kind} waits. Raise CPU or memory, or add a worker."
    )


def _tightest(workers: Sequence[WorkerSeen]) -> WorkerSeen:
    def room(worker: WorkerSeen) -> float:
        if worker.mode is Mode.FIFO:
            return worker.left.tasks / max(worker.total.tasks, 1)
        cpu = worker.left.cpu_millicores / max(worker.total.cpu_millicores, 1)
        memory = worker.left.memory_mib / max(worker.total.memory_mib, 1)
        return min(cpu, memory)

    return min(workers, key=room)


def _left_text(worker: WorkerSeen) -> str:
    if worker.mode is Mode.FIFO:
        return f"{worker.left.tasks} jobs"
    tighter = (
        Dimension.CPU
        if worker.left.cpu_millicores / max(worker.total.cpu_millicores, 1)
        <= worker.left.memory_mib / max(worker.total.memory_mib, 1)
        else Dimension.MEMORY
    )
    if tighter is Dimension.CPU:
        return f"{worker.left.cpu_millicores} millicores"
    return f"{worker.left.memory_mib} MiB"


def _suggestion(kinds: Sequence[KindSeen], observed: Observed, now: datetime) -> Suggestion:
    assumptions = (
        "The arrival rate and the longest runs of the window continue.",
        "20% of CPU and memory stay free.",
        "Nothing on any worker is changed.",
        f"A kind with fewer than {FEW_ATTEMPTS} attempts is too little seen for a single size.",
        "CPU of an async job is not measured. A CPU size uses what jobs reserve.",
        "Child CPU and memory are since each worker started, not only this window.",
    )
    enough = [kind for kind in kinds if not kind.too_few and kind.kind != OTHER]
    too_few = not enough
    jobs = None if too_few else _jobs_at_once(enough)
    cpu, memory = (None, None) if too_few else _cpu_and_memory(enough, observed)
    return Suggestion(
        jobs_at_once=jobs,
        cpu_millicores=cpu,
        memory_mib=memory,
        role_split=_role_split(kinds, observed.waiting, now),
        assumptions=assumptions,
        too_few=too_few,
    )


def _jobs_at_once(kinds: Sequence[KindSeen]) -> int:
    rate = sum(kind.per_minute for kind in kinds) / 60.0
    longest = max((kind.running.longest for kind in kinds), default=0.0)
    needed = ceil(rate * longest * (1.0 + HEADROOM))
    return max(1, needed)


def _cpu_and_memory(kinds: Sequence[KindSeen], observed: Observed) -> tuple[int | None, int | None]:
    cpu = 0
    memory = 0
    for kind in kinds:
        cpu = max(cpu, kind.reserved.cpu_millicores)
        memory = max(memory, kind.reserved.memory_mib, kind.child_memory_mib or 0)
    jobs = _jobs_at_once(kinds)
    process = max((worker.report.process_memory_mib or 0 for worker in observed.workers), default=0)
    if cpu == 0:
        suggested_memory = memory + process
        return None, None if suggested_memory == 0 else max(suggested_memory, 1)
    cpu = ceil(cpu * jobs * (1.0 + HEADROOM))
    memory = ceil(memory * jobs * (1.0 + HEADROOM)) if memory else 0
    return max(cpu, 1), max(memory + process, 1)


def _role_split(kinds: Sequence[KindSeen], waiting: Sequence[DueJob], now: datetime) -> str | None:
    waits = {
        kind.lane: kind.waiting.longest
        for kind in kinds
        if kind.waiting is not None and kind.lane != OTHER
    }
    for job in waiting:
        waits[job.lane] = max(waits.get(job.lane, 0.0), (now - job.due_at).total_seconds())
    if len(waits) < LANES_FOR_SPLIT:
        return None
    slow = max(waits, key=lambda lane: waits[lane])
    fast = min(waits, key=lambda lane: waits[lane])
    if waits[slow] <= waits[fast]:
        return None
    return (
        f"Keep room for {fast}: {slow} waited longer. "
        "Give the faster lane a kept share in the lanes setting."
    )
