"""Which job goes first. An order never looks at room or limits."""

from collections.abc import Callable, Iterator, Sequence
from typing import ClassVar, Protocol

from fairlane.domain.scheduling.capacity import Capacity, Mode
from fairlane.domain.scheduling.fairness import Turns
from fairlane.domain.scheduling.ports import Candidate, SchedulingPolicy, WorkerLoad
from fairlane.domain.scheduling.priority import effective_priority


class Order(Protocol):
    """Proposes jobs, the first one first. The next is taken when one may not start."""

    changes: ClassVar[bool]
    """Whether a start changes who goes next, so that the order has to be asked again."""

    def __iter__(self) -> Iterator[Candidate]: ...

    def start(self, candidate: Candidate) -> None:
        """Count a candidate as running and propose it no more."""
        ...

    def drop(self, candidate: Candidate) -> None:
        """Propose a candidate no more."""
        ...


type OrderFactory = Callable[[Sequence[Candidate], WorkerLoad], Order]


class Fixed:
    """Jobs in an order that a start does not change."""

    changes: ClassVar[bool] = False

    def __init__(self, jobs: Sequence[Candidate]) -> None:
        self._jobs = jobs

    def __iter__(self) -> Iterator[Candidate]:
        return iter(self._jobs)

    def start(self, candidate: Candidate) -> None:
        """Nothing changes for the jobs behind it."""

    def drop(self, candidate: Candidate) -> None:
        """Each job is proposed once."""


class FirstIn(Fixed):
    """First in, first out, over all lanes and tenants.

    A higher priority goes before, and a waiting job moves up one step per ``aging_seconds``, so
    each one reaches the highest priority in the end and none waits for ever.
    """

    def __init__(
        self, candidates: Sequence[Candidate], load: WorkerLoad, policy: SchedulingPolicy
    ) -> None:
        super().__init__(
            sorted(
                candidates,
                key=lambda c: (-effective_priority(c, load.now, policy.aging_seconds), c.sequence),
            )
        )


class LanesAndTurns:
    """Lanes in their order, and inside a lane the tenants in turn.

    A lane with a job that waited ``hold_after_seconds``, and that started nothing for as long,
    goes before the others once. So a busy first lane cannot keep the last one waiting for ever.
    """

    changes: ClassVar[bool] = True

    def __init__(
        self,
        candidates: Sequence[Candidate],
        load: WorkerLoad,
        policy: SchedulingPolicy,
        capacity: Capacity,
    ) -> None:
        by_lane: dict[str, list[Candidate]] = {lane: [] for lane in capacity.lanes}
        for candidate in candidates:
            by_lane[candidate.lane].append(candidate)
        self._lanes = {
            lane: Turns(lane, found, load, policy) for lane, found in by_lane.items() if found
        }

    def __iter__(self) -> Iterator[Candidate]:
        overdue = [turns for turns in self._lanes.values() if turns.overdue_since is not None]
        first = min(overdue, key=lambda turns: turns.overdue_since or 0.0, default=None)
        if first is not None:
            yield from first
        for turns in self._lanes.values():
            if turns is not first:
                yield from turns

    def start(self, candidate: Candidate) -> None:
        self._lanes[candidate.lane].start(candidate)

    def drop(self, candidate: Candidate) -> None:
        self._lanes[candidate.lane].drop(candidate)


def order_for(capacity: Capacity, policy: SchedulingPolicy) -> OrderFactory:
    """Return the order that belongs to a worker's mode."""
    if capacity.mode is Mode.FIFO:
        return lambda candidates, load: FirstIn(candidates, load, policy)
    return lambda candidates, load: LanesAndTurns(candidates, load, policy, capacity)
