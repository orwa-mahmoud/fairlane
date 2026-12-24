"""Chooses the next jobs: the order proposes, limits and room decide whether each may start."""

from collections.abc import Callable, Mapping, Sequence
from enum import Enum, auto
from functools import partial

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
        self._order = order or order_for(capacity, policy)
        self._hold = hold or policy.hold_seconds

    def pick(self, candidates: Sequence[Candidate], load: WorkerLoad) -> Decision:
        limits = Limits(self._capacity, load)
        may_start, waits = limits.sort_out(candidates)
        order = self._order(may_start, load)
        found = _Round(limits, Room(self._capacity, load), waits, partial(self._collects, load))
        proposals = iter(order)
        while (candidate := next(proposals, None)) is not None:
            verdict = found.judge(candidate)
            if verdict is _Verdict.WAITS:
                continue
            if verdict is _Verdict.STARTS:
                order.start(candidate)
            else:
                order.drop(candidate)
            if order.changes:
                if verdict is _Verdict.STARTS:
                    found.ask_again()
                proposals = iter(order)
        return found.decision

    def _collects(self, load: WorkerLoad, candidate: Candidate) -> bool:
        """Tell whether room is collected for a job that does not fit the worker or its tenant.

        In FIFO every job takes one place, so the next free one always fits the first in line.
        """
        if self._capacity.mode is Mode.FIFO:
            return False
        waited = (load.now - candidate.ready_at).total_seconds()
        return waited >= self._hold(candidate, load.now)


class _Verdict(Enum):
    """What becomes of a proposed job."""

    STARTS = auto()
    WAITS = auto()
    """It waits for room, and may be proposed again once others have started."""
    OUT = auto()
    """Its tenant's limit holds it back, so nothing that starts now can help it."""


class _Round:
    """The jobs of one decision: which start, and why the others wait."""

    def __init__(
        self,
        limits: Limits,
        room: Room,
        waits: Mapping[str, Wait],
        collects: Callable[[Candidate], bool],
    ) -> None:
        self._limits = limits
        self._room = room
        self._starts: list[Candidate] = []
        self._waits = dict(waits)
        self._waits_for_room: dict[str, Wait] = {}
        self._collects = collects
        self._may_collect: dict[str, bool] = {}

    @property
    def decision(self) -> Decision:
        return Decision(starts=self._starts, waits=self._waits | self._waits_for_room)

    def judge(self, candidate: Candidate) -> _Verdict:
        """Count a job as started, or note why it waits and collect room for it if it is due."""
        if (limited := self._limits.wait(candidate)) is not None:
            self._waits[candidate.job_id] = limited
            if self._due(candidate):
                self._limits.collect_for(candidate)
            return _Verdict.OUT
        if (wait := self._room.wait(candidate)) is not None:
            self._waits_for_room[candidate.job_id] = wait
            if self._room.may_collect(candidate, wait) and self._due(candidate):
                self._room.collect_for(candidate, wait)
            return _Verdict.WAITS
        self._starts.append(candidate)
        self._room.take(candidate)
        self._limits.take(candidate)
        return _Verdict.STARTS

    def ask_again(self) -> None:
        """Forget who waited for room, because the order of the jobs has changed."""
        self._waits_for_room.clear()
        self._room.collect_for_nobody()

    def _due(self, candidate: Candidate) -> bool:
        """Ask about each job once, however often it is proposed."""
        if candidate.job_id not in self._may_collect:
            self._may_collect[candidate.job_id] = self._collects(candidate)
        return self._may_collect[candidate.job_id]
