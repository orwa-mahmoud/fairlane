"""Which size fits the demand that was seen, and whether an asked size can hold a job."""

from collections.abc import Sequence
from dataclasses import dataclass
from math import ceil
from typing import Final

from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import FEW_ATTEMPTS, OTHER, KindSeen, WaitingSeen, WorkerSeen
from fairlane.errors import ConfigurationError

HEADROOM: Final = 0.2
"""The share of CPU and memory a suggestion leaves free."""
LANES_FOR_SPLIT: Final = 2
"""A role split needs waits on at least this many lanes."""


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
    lower_limit: bool
    """True when jobs wait, so the size is the least that would have finished what ended."""


def asked_fits(asked: AskedSize) -> bool:
    """Tell whether the operator named a size to try."""
    return (
        asked.jobs_at_once is not None
        or asked.cpu_millicores is not None
        or asked.memory_mib is not None
    )


def require_asked(asked: AskedSize) -> None:
    """Refuse a size that is not a whole number of jobs, or of CPU and memory together."""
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


def never_fits(kind: KindSeen, size: Resources, *, mode: Mode) -> bool:
    """Tell whether one job of this kind can never fit in this size."""
    if kind.kind == OTHER or mode is Mode.FIFO:
        return False
    need_cpu = kind.reserved.cpu_millicores
    need_memory = max(kind.reserved.memory_mib, kind.child_memory_mib or 0)
    return need_cpu > size.cpu_millicores or need_memory > size.memory_mib


def refused_size(
    kinds: Sequence[KindSeen], workers: Sequence[WorkerSeen], asked: AskedSize
) -> str | None:
    """Name a seen job that can never fit in the asked size, or None when every job can."""
    if not asked_fits(asked):
        return None
    require_asked(asked)
    mode, size = _asked_room(asked, workers)
    live = [worker for worker in workers if worker.health == "running"]
    targets = live or list(workers)
    rooms = [size] if not targets else [_room_of(worker, asked, size) for worker in targets]
    for kind in kinds:
        if all(never_fits(kind, room, mode=mode) for room in rooms):
            return (
                f"{kind.kind} can never fit in that size. Give the worker more room, "
                "or lower what the job reserves."
            )
    return None


def suggestion_of(
    kinds: Sequence[KindSeen],
    workers: Sequence[WorkerSeen],
    waiting: Sequence[WaitingSeen],
    *,
    window_seconds: float,
    now_waits: dict[str, float],
) -> Suggestion:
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
        "still hold the peak of an earlier job of another kind.",
    )
    enough = any(not kind.too_few and kind.kind != OTHER for kind in kinds)
    too_few = not enough or not kinds
    jobs = None if too_few else jobs_at_once(kinds, window_seconds)
    cpu, memory = (None, None) if too_few else cpu_and_memory(kinds, workers, window_seconds)
    return Suggestion(
        jobs_at_once=jobs,
        cpu_millicores=cpu,
        memory_mib=memory,
        role_split=role_split(kinds, waiting, now_waits),
        assumptions=assumptions,
        too_few=too_few,
        lower_limit=bool(waiting) and not too_few,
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


def role_split(
    kinds: Sequence[KindSeen], waiting: Sequence[WaitingSeen], extra_waits: dict[str, float]
) -> str | None:
    """Say when one lane waited longer and the faster lane should keep room."""
    waits = {
        kind.lane: kind.waiting.longest
        for kind in kinds
        if kind.waiting is not None and kind.lane != OTHER
    }
    for lane, seconds in extra_waits.items():
        waits[lane] = max(waits.get(lane, 0.0), seconds)
    for job in waiting:
        waits.setdefault(job.lane, 0.0)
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


def asked_room(asked: AskedSize, worker: WorkerSeen) -> tuple[Mode, Resources, bool]:
    """Return the mode and total of a worker under the asked size."""
    if not asked_fits(asked):
        return worker.mode, worker.total, True
    if asked.jobs_at_once is not None:
        return Mode.FIFO, Resources(tasks=asked.jobs_at_once), worker.mode is Mode.FIFO
    cpu = asked.cpu_millicores if asked.cpu_millicores is not None else worker.total.cpu_millicores
    memory = asked.memory_mib if asked.memory_mib is not None else worker.total.memory_mib
    same = worker.mode is Mode.WEIGHTED
    return Mode.WEIGHTED, Resources(cpu_millicores=cpu, memory_mib=memory), same


def _asked_room(asked: AskedSize, workers: Sequence[WorkerSeen]) -> tuple[Mode, Resources]:
    if asked.jobs_at_once is not None:
        return Mode.FIFO, Resources(tasks=asked.jobs_at_once)
    cpu = asked.cpu_millicores or 0
    memory = asked.memory_mib or 0
    if workers and asked.cpu_millicores is None:
        cpu = workers[0].total.cpu_millicores
    if workers and asked.memory_mib is None:
        memory = workers[0].total.memory_mib
    return Mode.WEIGHTED, Resources(cpu_millicores=cpu, memory_mib=memory)


def _room_of(worker: WorkerSeen, asked: AskedSize, fallback: Resources) -> Resources:
    _, size, _ = asked_room(asked, worker)
    return size if asked_fits(asked) else fallback
