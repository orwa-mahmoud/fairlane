"""Chooses the next jobs: the order proposes, limits and room decide whether each may start."""

from collections.abc import Sequence

from fairlane.domain.scheduling.capacity import Capacity, Mode
from fairlane.domain.scheduling.limits import Limits
from fairlane.domain.scheduling.order import OrderFactory, order_for
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    HoldRule,
    SchedulingPolicy,
    Wait,
    WorkerLoad,
)
from fairlane.domain.scheduling.room import Room


class Picker:
    """Chooses the next jobs for one worker."""

    def __init__(
        self,
        capacity: Capacity,
        policy: SchedulingPolicy,
        *,
        order: OrderFactory | None = None,
        hold: HoldRule | None = None,
    ) -> None:
        self._capacity = capacity
        self._policy = policy
        self._order = order or order_for(capacity, policy)
        self._hold = hold or policy.hold_seconds

    def pick(self, candidates: Sequence[Candidate], load: WorkerLoad) -> Decision:
        limits = Limits(self._capacity, load)
        room = Room(self._capacity, load)
        may_start, waits = limits.sort_out(candidates)
        order = self._order(may_start, load)
        starts: list[Candidate] = []
        collects: dict[str, bool] = {}  # Each job is asked about once, however often it is tried.
        waits_for_room: dict[str, Wait] = {}
        proposals = iter(order)
        while (candidate := next(proposals, None)) is not None:
            if (limited := limits.wait(candidate)) is not None:
                waits[candidate.job_id] = limited
                if self._collects(candidate, load):
                    limits.collect_for(candidate)
                order.drop(candidate)
                if order.changes:
                    proposals = iter(order)
                continue
            if (wait := room.wait(candidate)) is not None:
                waits_for_room[candidate.job_id] = wait
                if room.may_collect(candidate, wait):
                    if candidate.job_id not in collects:
                        collects[candidate.job_id] = self._collects(candidate, load)
                    if collects[candidate.job_id]:
                        room.collect_for(candidate, wait)
                continue
            starts.append(candidate)
            room.take(candidate)
            limits.take(candidate)
            order.start(candidate)
            if order.changes:
                waits_for_room.clear()
                room.collect_for_nobody()
                proposals = iter(order)
        return Decision(starts=starts, waits=waits | waits_for_room)

    def _collects(self, candidate: Candidate, load: WorkerLoad) -> bool:
        """Tell whether room is collected for a job that does not fit the worker or its tenant.

        In FIFO every job takes one place, so the next free one always fits the first in line.
        """
        if self._capacity.mode is Mode.FIFO:
            return False
        waited = (load.now - candidate.ready_at).total_seconds()
        return waited >= self._hold(candidate, load.now)
