"""Chooses the next jobs: the order proposes, limits and room decide whether each may start."""

from collections.abc import Sequence

from fairlane.domain.scheduling.capacity import Capacity, Mode
from fairlane.domain.scheduling.limits import Limits
from fairlane.domain.scheduling.order import OrderFactory, order_for
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    SchedulingPolicy,
    Wait,
    WorkerLoad,
)
from fairlane.domain.scheduling.room import Room


class Picker:
    """Chooses the next jobs for one worker."""

    def __init__(
        self, capacity: Capacity, policy: SchedulingPolicy, *, order: OrderFactory | None = None
    ) -> None:
        self._capacity = capacity
        self._policy = policy
        self._order = order or order_for(capacity, policy)

    def pick(self, candidates: Sequence[Candidate], load: WorkerLoad) -> Decision:
        limits = Limits(self._capacity, self._policy, load)
        room = Room(self._capacity, load)
        may_start, waits = limits.sort_out(candidates)
        order = self._order(may_start, load)
        starts: list[Candidate] = []
        waits_for_room: dict[str, Wait] = {}
        proposals = iter(order)
        while (candidate := next(proposals, None)) is not None:
            if (limited := limits.wait(candidate)) is not None:
                waits[candidate.job_id] = limited
                order.drop(candidate)
                if order.changes:
                    proposals = iter(order)
                continue
            if (wait := room.wait(candidate)) is not None:
                waits_for_room[candidate.job_id] = wait
                if self._collects(candidate, load):
                    room.collect_for(candidate)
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
        """Tell whether room is collected for a job that does not fit.

        In FIFO every job takes one place, so the next free one always fits the first in line.
        """
        if self._capacity.mode is Mode.FIFO:
            return False
        waited = (load.now - candidate.ready_at).total_seconds()
        return waited >= self._policy.hold_after_seconds
