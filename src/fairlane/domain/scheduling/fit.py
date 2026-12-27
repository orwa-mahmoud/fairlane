"""Which size fits the demand that was seen, and whether an asked size can hold a job."""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from math import ceil
from typing import Final

from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import (
    FEW_ATTEMPTS,
    OTHER,
    Demand,
    KindSeen,
    WorkerSeen,
)
from fairlane.errors import ConfigurationError

HEADROOM: Final = 0.2
"""The share of places, CPU and memory a suggestion leaves free."""
SLOW_WAIT_SECONDS: Final = 1.0
"""A role split is said only when the slow lane waited at least this long."""
SLOW_WAIT_TIMES: Final = 5
"""And only when that wait is at least this many times the faster lane."""
LANES_FOR_SPLIT: Final = 2
"""A role split needs waits on at least this many lanes."""


@dataclass(frozen=True, slots=True, kw_only=True)
class AskedSize:
    """A size an operator wants the report to try. Empty keeps the workers as they are."""

    jobs_at_once: int | None = None
    """Jobs that run at once, for a worker that counts jobs."""
    cpu_millicores: int | None = None
    """Thousandths of a CPU core, together with ``memory_mib``."""
    memory_mib: int | None = None
    """Memory for the jobs in MiB."""

    def __post_init__(self) -> None:
        mixed = self.cpu_millicores is not None or self.memory_mib is not None
        if self.jobs_at_once is not None and mixed:
            raise ConfigurationError("Give a number of jobs, or CPU and memory, not both.")
        if self.jobs_at_once is None and (self.cpu_millicores is None) != (self.memory_mib is None):
            raise ConfigurationError("Give --cpu-millicores and --memory-mib together.")
        if self.jobs_at_once is not None:
            _whole("jobs_at_once", self.jobs_at_once)
        if self.cpu_millicores is not None:
            _whole("cpu_millicores", self.cpu_millicores)
        if self.memory_mib is not None:
            _whole("memory_mib", self.memory_mib)

    @property
    def given(self) -> bool:
        """Tell whether the operator named a size to try."""
        return self.jobs_at_once is not None or self.cpu_millicores is not None

    @property
    def mode(self) -> Mode | None:
        """The way that size sets up a worker, or None when none was named."""
        if not self.given:
            return None
        return Mode.FIFO if self.jobs_at_once is not None else Mode.WEIGHTED

    @property
    def total(self) -> Resources | None:
        """The room that size gives one worker, or None when none was named."""
        if self.jobs_at_once is not None:
            return Resources(tasks=self.jobs_at_once)
        if self.cpu_millicores is not None and self.memory_mib is not None:
            return Resources(cpu_millicores=self.cpu_millicores, memory_mib=self.memory_mib)
        return None


@dataclass(frozen=True, slots=True, kw_only=True)
class Suggestion:
    """A size for each way to set up a worker, with the assumptions that produced it."""

    jobs_at_once: int | None
    """Jobs at once for all workers together, or None when too little was seen."""
    cpu_millicores: int | None
    """CPU for all workers together, or None when the jobs reserve none."""
    memory_mib: int | None
    """Memory for all workers together, with that of a worker's own process."""
    role_split: str | None
    """Advice to keep room for a lane, when another one waited much longer."""
    assumptions: tuple[str, ...]
    """What the numbers rest on, in words."""
    too_few: bool
    """Whether too little was seen to suggest a size."""
    lower_limit: bool
    """True when jobs wait, so the size is the least that would have finished what ended."""


def never_fits(kind: KindSeen, size: Resources, *, mode: Mode) -> bool:
    """Tell whether one job of this kind can never fit in this size.

    The scheduler places a job by what it reserves. A reused child's memory peak is not that.
    """
    if kind.kind == OTHER or mode is Mode.FIFO:
        return False
    return (
        kind.reserved.cpu_millicores > size.cpu_millicores
        or kind.reserved.memory_mib > size.memory_mib
    )


def refuse_impossible(kinds: Sequence[KindSeen], asked: AskedSize) -> None:
    """Refuse a size in which a seen job can never run, and name the job."""
    size, mode = asked.total, asked.mode
    if size is None or mode is None:
        return
    for kind in kinds:
        if never_fits(kind, size, mode=mode):
            raise ConfigurationError(
                f"{kind.kind} can never fit in that size. Give the worker more room, "
                "or lower what the job reserves."
            )


def asked_worker(worker: WorkerSeen, asked: AskedSize) -> WorkerSeen:
    """Return the worker as it would look with the asked size."""
    mode, total = asked.mode, asked.total
    if mode is None or total is None:
        return worker
    if worker.mode is mode:
        used = worker.used
    elif mode is Mode.FIFO:
        used = Resources(tasks=worker.running)
    else:
        used = Resources()
    return replace(worker, mode=mode, used=used, total=total)


def suggestion_of(demand: Demand) -> Suggestion:
    """Suggest a size for all workers of the queue together."""
    assumptions = (
        "The size is for all workers of this queue together.",
        "Each kind needs attempts a second times its average running time.",
        "A few slow runs still take places, so the average is used, not the median.",
        "20% of the places, CPU and memory stay free. Headroom is given once.",
        "The result is never smaller than the largest single job.",
        "Nothing on any worker is changed.",
        f"A kind with fewer than {FEW_ATTEMPTS} attempts is too little seen for a typical time.",
        "CPU of an async job is not measured. A CPU size uses what jobs reserve.",
        "Child CPU is since each worker started, not only this window.",
        "Child memory is the highest a child process had needed so far. A reused child may "
        "still hold the peak of an earlier job of another kind. The suggested memory may "
        "keep the larger of that peak and what the job reserves.",
    )
    kinds = demand.kinds
    enough = any(not kind.too_few and kind.kind != OTHER for kind in kinds)
    too_few = not enough or not kinds
    jobs = None if too_few else jobs_at_once(kinds, demand.window_seconds)
    cpu, memory = (
        (None, None) if too_few else cpu_and_memory(kinds, demand.workers, demand.window_seconds)
    )
    return Suggestion(
        jobs_at_once=jobs,
        cpu_millicores=cpu,
        memory_mib=memory,
        role_split=role_split(demand),
        assumptions=assumptions,
        too_few=too_few,
        lower_limit=bool(demand.waiting) and not too_few,
    )


def jobs_at_once(kinds: Sequence[KindSeen], window_seconds: float) -> int:
    """Places needed: the sum over kinds of rate times average running time, then headroom."""
    needed = sum(kind.places(window_seconds) for kind in kinds)
    return max(1, ceil(needed * (1.0 + HEADROOM)))


def cpu_and_memory(
    kinds: Sequence[KindSeen], workers: Sequence[WorkerSeen], window_seconds: float
) -> tuple[int | None, int | None]:
    """CPU and memory from each kind's places times what that kind takes, headroom once."""
    cpu_places = 0.0
    memory_places = 0.0
    largest_cpu = 0
    largest_memory = 0
    for kind in kinds:
        places = kind.places(window_seconds)
        cpu = kind.reserved.cpu_millicores
        memory = max(kind.reserved.memory_mib, kind.child_memory_mib or 0)
        cpu_places += places * cpu
        memory_places += places * memory
        largest_cpu = max(largest_cpu, cpu)
        largest_memory = max(largest_memory, memory)
    process = max((worker.process_memory_mib or 0 for worker in workers), default=0)
    suggested_cpu = None
    if largest_cpu:
        suggested_cpu = max(ceil(cpu_places * (1.0 + HEADROOM)), largest_cpu)
    memory = max(ceil(memory_places * (1.0 + HEADROOM)), largest_memory) + process
    if suggested_cpu is None and memory == 0:
        return None, None
    if suggested_cpu is None:
        return None, max(memory, 1)
    return suggested_cpu, max(memory, 1)


def role_split(demand: Demand) -> str | None:
    """Say when one lane waited much longer and the faster lane should keep room."""
    waits: dict[str, float] = {}
    for kind in demand.kinds:
        if kind.waiting is None or kind.waiting.typical is None or kind.lane == OTHER:
            continue
        waits[kind.lane] = max(waits.get(kind.lane, 0.0), kind.waiting.typical)
    for job in demand.waiting:
        seconds = max(0.0, (demand.window_ends_at - job.oldest_due_at).total_seconds())
        waits[job.lane] = max(waits.get(job.lane, 0.0), seconds)
    if len(waits) < LANES_FOR_SPLIT:
        return None
    slow = max(waits, key=lambda lane: waits[lane])
    fast = min(waits, key=lambda lane: waits[lane])
    if waits[slow] < SLOW_WAIT_SECONDS or waits[slow] < SLOW_WAIT_TIMES * waits[fast]:
        return None
    return (
        f"Keep room for {fast}: {slow} waited longer. "
        "Give the faster lane a kept share in the lanes setting."
    )


def _whole(name: str, value: int) -> None:
    if type(value) is not int or value < 1:
        raise ConfigurationError(f"{name} must be a whole number from 1.")
