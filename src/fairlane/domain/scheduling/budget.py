"""The ledger of what a worker's jobs hold."""

from collections.abc import Sequence
from dataclasses import dataclass

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import CapacityExceededError


@dataclass(slots=True)
class _Reservation:
    lane: str
    cost: Resources
    compute: bool
    cpu_held: bool = True


class ResourceLedger:
    """Tracks what running jobs hold on one worker, in what its mode counts.

    Memory and places stay reserved until a job has really ended. A job may hand back its CPU
    while it waits on something outside the process, and must get it back before computing again.
    """

    def __init__(self, capacity: Capacity, *, smallest: Resources | None = None) -> None:
        self.capacity = capacity
        self._smallest = smallest or Resources()
        """The least that any job of this worker needs."""
        self._reservations: dict[str, _Reservation] = {}
        self._used = dict.fromkeys(capacity.lanes, Resources())
        self._cpu_queue: list[str] = []

    @property
    def used(self) -> Resources:
        total = Resources()
        for amount in self._used.values():
            total += amount
        return total

    @property
    def used_by_lane(self) -> dict[str, Resources]:
        return dict(self._used)

    @property
    def used_by_compute(self) -> Resources:
        """What calculation jobs hold."""
        total = Resources()
        for reservation in self._reservations.values():
            if reservation.compute:
                total += _held(reservation)
        return total

    @property
    def places(self) -> int:
        """How many of its smallest jobs the worker could start now."""
        return self.capacity.places(self.free, self._smallest)

    def places_beside(self, starting: Sequence[Candidate]) -> int:
        """How many of its smallest jobs would still fit once these had started."""
        free = self.free
        for candidate in starting:
            free -= self.capacity.cost(candidate.demand)
        return self.capacity.places(free, self._smallest)

    @property
    def free(self) -> Resources:
        """What a new job may reserve. CPU that paused jobs are waiting for is spoken for."""
        owed = sum(self._reservations[job].cost.cpu_millicores for job in self._cpu_queue)
        return self.capacity.total - self.used - Resources(cpu_millicores=owed)

    def reserve(self, job_id: str, lane: str, demand: Resources) -> None:
        """Hold what a job costs, or refuse without changing anything."""
        cost = self.capacity.cost(demand)
        shortage = cost.shortage(self.free)
        if shortage or job_id in self._reservations:
            raise CapacityExceededError(job_id, tuple(shortage))
        self._reservations[job_id] = _Reservation(lane, cost, demand.processes > 0)
        self._used[lane] += cost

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
        """Hand back a job's CPU at a point where it only waits.

        Like the two below, this changes nothing for a job that has ended. A task that its handler
        started may still wait then.
        """
        reservation = self._reservations.get(job_id)
        if reservation is not None and reservation.cpu_held:
            self._used[reservation.lane] -= _cpu(reservation)
            reservation.cpu_held = False

    def resume_cpu(self, job_id: str) -> bool:
        """Take a paused job's CPU back. Returns False while it has to wait for its turn."""
        reservation = self._reservations.get(job_id)
        if reservation is None or reservation.cpu_held:
            return True
        if job_id not in self._cpu_queue:
            self._cpu_queue.append(job_id)
        unheld = self.capacity.total.cpu_millicores - self.used.cpu_millicores
        if self._cpu_queue[0] != job_id or reservation.cost.cpu_millicores > unheld:
            return False
        self.retake_cpu(job_id)
        return True

    def retake_cpu(self, job_id: str) -> None:
        """Count a paused job's CPU again at once, though others may hold it by now.

        A handler goes on without waiting for its turn when a time limit of its own ends the
        pause. Nothing new starts until the jobs fit the worker again.
        """
        if job_id in self._cpu_queue:
            self._cpu_queue.remove(job_id)
        reservation = self._reservations.get(job_id)
        if reservation is not None and not reservation.cpu_held:
            self._used[reservation.lane] += _cpu(reservation)
            reservation.cpu_held = True


def _held(reservation: _Reservation) -> Resources:
    if reservation.cpu_held:
        return reservation.cost
    return reservation.cost - _cpu(reservation)


def _cpu(reservation: _Reservation) -> Resources:
    return Resources(cpu_millicores=reservation.cost.cpu_millicores)
