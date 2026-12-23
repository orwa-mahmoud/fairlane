"""How much a worker may use, and the ledger of what its jobs hold."""

from dataclasses import dataclass

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.errors import CapacityExceededError, ConfigurationError

PERCENT = 100
DEFAULT_OVERHEAD = Resources(cpu_millicores=100, memory_mib=128)


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkerBudget:
    """A worker's share of its host.

    ``limit`` is what the process may use in total. ``overhead`` is what the worker itself needs.
    ``headroom_percent`` of the remaining CPU and memory stays free as a safety margin. Task and
    process slots are hard caps, so idle async jobs cannot pile up without bound.
    """

    limit: Resources
    """What the process may use in total. Match it to the container."""
    overhead: Resources = DEFAULT_OVERHEAD
    """What the worker itself needs."""
    headroom_percent: int = 10
    """The part of the remaining CPU and memory that stays free."""

    def __post_init__(self) -> None:
        if not 0 <= self.headroom_percent < PERCENT:
            raise ConfigurationError("headroom_percent must be from 0 to 99.")
        usable = self.usable
        for dimension in (Dimension.CPU, Dimension.MEMORY, Dimension.TASKS):
            if usable.amount(dimension) == 0:
                raise ConfigurationError(
                    f"The worker has no {dimension} left for jobs after its overhead and headroom."
                )

    @property
    def usable(self) -> Resources:
        """What jobs may reserve."""
        remaining = self.limit - self.overhead
        keep = PERCENT - self.headroom_percent
        return Resources(
            cpu_millicores=remaining.cpu_millicores * keep // PERCENT,
            memory_mib=remaining.memory_mib * keep // PERCENT,
            tasks=remaining.tasks,
            processes=remaining.processes,
        )


@dataclass(slots=True)
class _Reservation:
    lane: Lane
    demand: Resources
    cpu_held: bool = True


class ResourceLedger:
    """Tracks what running jobs hold on one worker.

    Memory and slots stay reserved until a job has really ended. A job may hand back its CPU
    while it waits on something outside the process, and must get it back before computing again.
    """

    def __init__(self, usable: Resources) -> None:
        self.usable = usable
        self._reservations: dict[str, _Reservation] = {}
        self._used = dict.fromkeys(Lane, Resources())
        self._cpu_queue: list[str] = []

    @property
    def used(self) -> Resources:
        total = Resources()
        for amount in self._used.values():
            total += amount
        return total

    @property
    def used_by_lane(self) -> dict[Lane, Resources]:
        return dict(self._used)

    @property
    def free(self) -> Resources:
        """What a new job may reserve. CPU that paused jobs are waiting for is spoken for."""
        owed = sum(self._reservations[job].demand.cpu_millicores for job in self._cpu_queue)
        return self.usable - self.used - Resources(cpu_millicores=owed)

    def reserve(self, job_id: str, lane: Lane, demand: Resources) -> None:
        """Hold ``demand`` for a job, or refuse without changing anything."""
        shortage = demand.shortage(self.free)
        if shortage or job_id in self._reservations:
            raise CapacityExceededError(job_id, tuple(shortage))
        self._reservations[job_id] = _Reservation(lane, demand)
        self._used[lane] += demand

    def release(self, job_id: str) -> bool:
        """Free everything a job holds. Releasing it again changes nothing and returns False."""
        if job_id in self._cpu_queue:
            self._cpu_queue.remove(job_id)
        reservation = self._reservations.pop(job_id, None)
        if reservation is None:
            return False
        self._used[reservation.lane] -= _held(reservation)
        return True

    def pause_cpu(self, job_id: str) -> None:
        """Hand back a job's CPU at a point where it only waits."""
        reservation = self._reservations[job_id]
        if reservation.cpu_held:
            self._used[reservation.lane] -= _cpu(reservation)
            reservation.cpu_held = False

    def resume_cpu(self, job_id: str) -> bool:
        """Take a paused job's CPU back. Returns False while it has to wait for its turn."""
        reservation = self._reservations[job_id]
        if reservation.cpu_held:
            return True
        if job_id not in self._cpu_queue:
            self._cpu_queue.append(job_id)
        unheld = self.usable.cpu_millicores - self.used.cpu_millicores
        if self._cpu_queue[0] != job_id or reservation.demand.cpu_millicores > unheld:
            return False
        self._cpu_queue.remove(job_id)
        self._used[reservation.lane] += _cpu(reservation)
        reservation.cpu_held = True
        return True


def _held(reservation: _Reservation) -> Resources:
    if reservation.cpu_held:
        return reservation.demand
    return reservation.demand - _cpu(reservation)


def _cpu(reservation: _Reservation) -> Resources:
    return Resources(cpu_millicores=reservation.demand.cpu_millicores)
