"""What limits a queue now, as a reason a program can read and a sentence a person can read."""

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum

from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.seen import Demand, WaitingSeen, WorkerSeen, oldest_wait, running


class LimitReason(StrEnum):
    """Why the queue is held, or that nothing holds it."""

    REFUSED = "refused"
    NO_WORKER = "no_worker"
    MEMORY_PAUSE = "memory_pause"
    CONNECTIONS = "connections"
    OTHER_MODE = "other_mode"
    FULL_JOBS = "full_jobs"
    FULL_RESOURCES = "full_resources"
    WAITING = "waiting"
    IDLE = "idle"


@dataclass(frozen=True, slots=True, kw_only=True)
class QueueLimit:
    """What limits the queue, with the worker, kind and lane it is about."""

    reason: LimitReason
    worker: str | None = None
    kind: str | None = None
    lane: str | None = None
    refused: str | None = None
    asked_jobs_at_once: int | None = None
    asked_cpu_millicores: int | None = None
    asked_memory_mib: int | None = None


def limit_of(
    demand: Demand,
    workers: Sequence[WorkerSeen],
    *,
    refused: str | None,
    asked_fits: bool,
    asked_jobs_at_once: int | None,
    asked_cpu_millicores: int | None,
    asked_memory_mib: int | None,
) -> QueueLimit:
    """Name what limits the queue from the workers and the jobs that wait."""
    oldest = oldest_wait(demand.waiting)
    if refused is not None:
        return QueueLimit(
            reason=LimitReason.REFUSED,
            kind=None if oldest is None else oldest.kind,
            lane=None if oldest is None else oldest.lane,
            refused=refused,
        )
    live = [worker for worker in workers if running(worker)]
    blocked = _blocked(live)
    if blocked is not None:
        return blocked
    if asked_fits and any(not worker.counted_as_asked for worker in live):
        return QueueLimit(
            reason=LimitReason.OTHER_MODE,
            kind=None if oldest is None else oldest.kind,
            asked_jobs_at_once=asked_jobs_at_once,
            asked_cpu_millicores=asked_cpu_millicores,
            asked_memory_mib=asked_memory_mib,
        )
    if oldest is None:
        return QueueLimit(reason=LimitReason.IDLE)
    return _waiting_limit(live, oldest)


_TEXT: dict[LimitReason, str] = {
    LimitReason.NO_WORKER: "No worker is reporting. Start a worker.",
    LimitReason.MEMORY_PAUSE: (
        "A worker starts nothing new because too much memory is really in use."
    ),
    LimitReason.IDLE: "Nothing is waiting. The workers have room for the work that arrived.",
}


def limit_text(limit: QueueLimit) -> str:
    """Write the sentence for one limit."""
    if limit.reason is LimitReason.REFUSED:
        return limit.refused or "That size cannot hold a job that was seen."
    if limit.reason is LimitReason.CONNECTIONS:
        return f"Database connections are the limit on {limit.worker}."
    if limit.reason is LimitReason.OTHER_MODE:
        return _other_mode_text(limit)
    if limit.reason in (LimitReason.FULL_JOBS, LimitReason.FULL_RESOURCES):
        raise_what = "jobs_at_once" if limit.reason is LimitReason.FULL_JOBS else "CPU or memory"
        return f"Workers are full. {limit.kind} waits. Raise {raise_what}, or add a worker."
    if limit.reason is LimitReason.WAITING:
        return f"{limit.kind} waits on lane {limit.lane}."
    return _TEXT[limit.reason]


def _blocked(live: Sequence[WorkerSeen]) -> QueueLimit | None:
    if not live:
        return QueueLimit(reason=LimitReason.NO_WORKER)
    paused = next((worker for worker in live if worker.paused), None)
    if paused is not None:
        return QueueLimit(reason=LimitReason.MEMORY_PAUSE, worker=paused.name)
    busy = [worker.name for worker in live if _pool_full(worker)]
    if not busy:
        return None
    return QueueLimit(reason=LimitReason.CONNECTIONS, worker=", ".join(busy))


def _pool_full(worker: WorkerSeen) -> bool:
    connections = worker.connections
    if connections is None:
        return False
    return connections.waiting > 0 or connections.in_use >= connections.size


def _waiting_limit(live: Sequence[WorkerSeen], oldest: WaitingSeen) -> QueueLimit:
    full = [worker for worker in live if not _has_room(worker)]
    if full and len(full) == len(live):
        worker = full[0]
        reason = LimitReason.FULL_JOBS if worker.mode is Mode.FIFO else LimitReason.FULL_RESOURCES
        return QueueLimit(reason=reason, worker=worker.name, kind=oldest.kind, lane=oldest.lane)
    tight = _tightest(live)
    return QueueLimit(
        reason=LimitReason.WAITING,
        worker=tight.name,
        kind=oldest.kind,
        lane=oldest.lane,
    )


def _has_room(worker: WorkerSeen) -> bool:
    if worker.mode is Mode.FIFO:
        return worker.left.tasks > 0
    return worker.left.cpu_millicores > 0 and worker.left.memory_mib > 0


def _tightest(workers: Sequence[WorkerSeen]) -> WorkerSeen:
    def room(worker: WorkerSeen) -> float:
        if worker.mode is Mode.FIFO:
            return worker.left.tasks / max(worker.total.tasks, 1)
        cpu = worker.left.cpu_millicores / max(worker.total.cpu_millicores, 1)
        memory = worker.left.memory_mib / max(worker.total.memory_mib, 1)
        return min(cpu, memory)

    return min(workers, key=room)


def _other_mode_text(limit: QueueLimit) -> str:
    size = (
        f"{limit.asked_jobs_at_once} jobs at once"
        if limit.asked_jobs_at_once is not None
        else f"{limit.asked_cpu_millicores} millicores and {limit.asked_memory_mib} MiB"
    )
    waits = "" if limit.kind is None else f" {limit.kind} waits."
    return (
        "The workers now count a different resource than that size. "
        f"A worker of {size} would be a different setup.{waits}"
    )
