"""Whether one more job fits a worker. It never decides which job goes first."""

from collections.abc import Iterator
from dataclasses import dataclass

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.ports import Candidate, Wait, WaitReason, WorkerLoad
from fairlane.domain.scheduling.resources import Dimension, Resources


@dataclass(frozen=True, slots=True)
class _Claim:
    """What a job that collects room will take, and what it waits for."""

    job_id: str
    lane: str
    cost: Resources
    compute: bool
    waits_for: WaitReason

    def concerns(self, lane: str, *, compute: bool) -> bool:
        """Tell whether a job in ``lane`` could take what this one waits for.

        A job that a limit holds back needs what others under the same limit give up. Room of the
        whole worker would stay empty while it waits for them.
        """
        if self.waits_for is WaitReason.LANE_LIMIT:
            return lane == self.lane
        if self.waits_for is WaitReason.COMPUTE_LIMIT:
            return compute
        return True


class Room:
    """What is left of a worker while jobs are chosen.

    A job that does not fit may collect room. Nothing that comes after it then takes what it
    needs, so it starts once enough running jobs have ended.
    """

    def __init__(self, capacity: Capacity, load: WorkerLoad) -> None:
        self._capacity = capacity
        self._free = load.free
        self._used = {lane: load.used.get(lane, Resources()) for lane in capacity.lanes}
        self._compute = load.used_by_compute
        self._memory_paused = load.memory_paused
        self._claims: list[_Claim] = []
        self._divide()

    def wait(self, candidate: Candidate) -> Wait | None:
        """Return None when the job fits without touching what is kept for others."""
        cost = self._capacity.cost(candidate.demand)
        for reason, available in self._available(
            candidate.lane, candidate.demand, job_id=candidate.job_id
        ):
            if short := cost.shortage(available):
                return Wait(reason=reason, short_of=short)
        if self._memory_paused:
            return Wait(reason=WaitReason.MEMORY_IN_USE, short_of=(Dimension.MEMORY,))
        return None

    def fits(self, lane: str, demand: Resources) -> bool:
        """Tell whether a job of this size could start now."""
        cost = self._capacity.cost(demand)
        return not self._memory_paused and all(
            cost.fits(available) for _, available in self._available(lane, demand)
        )

    def _available(
        self, lane: str, demand: Resources, *, job_id: str | None = None
    ) -> Iterator[tuple[WaitReason, Resources]]:
        """Return what the job must fit into, with the reason it waits when it does not.

        A limit comes before a full worker, because it holds the job back on an empty one too.
        """
        compute = demand.processes > 0
        if (most := self._capacity.lanes[lane].most) is not None:
            yield WaitReason.LANE_LIMIT, most - self._used[lane]
        if compute and (most := self._capacity.compute_most) is not None:
            yield WaitReason.COMPUTE_LIMIT, most - self._compute
        yield WaitReason.BUSY, self._free
        yield WaitReason.PROTECTED, self._open_to(lane)
        for claim in self._claims:
            if claim.job_id != job_id and claim.concerns(lane, compute=compute):
                yield WaitReason.HELD, self._beside(claim, lane, compute=compute)

    def may_collect(self, candidate: Candidate, wait: Wait) -> bool:
        """Tell whether room can be collected for a job that waits for this reason.

        One job at a time collects under each limit and one in the whole worker, or two large
        jobs would each hold half of what the other needs. Nothing is kept while the memory in
        use stops every job.
        """
        if self._memory_paused or wait.reason is WaitReason.HELD:
            return False
        lane, compute = candidate.lane, candidate.demand.processes > 0
        same = _limit(wait.reason)
        return not any(
            _limit(claim.waits_for) is same and claim.concerns(lane, compute=compute)
            for claim in self._claims
        )

    def collect_for(self, candidate: Candidate, wait: Wait) -> None:
        """Keep what the job needs from every job that is asked about after it."""
        cost = self._capacity.cost(candidate.demand)
        compute = candidate.demand.processes > 0
        self._claims.append(
            _Claim(candidate.job_id, candidate.lane, cost, compute, waits_for=wait.reason)
        )

    def collect_for_nobody(self) -> None:
        self._claims.clear()

    def take(self, candidate: Candidate) -> None:
        cost = self._capacity.cost(candidate.demand)
        self._free -= cost
        self._used[candidate.lane] += cost
        if candidate.demand.processes:
            self._compute += cost
        self._divide()

    def _beside(self, claim: _Claim, lane: str, *, compute: bool) -> Resources:
        """What a job in ``lane`` may take without delaying the job that collects room."""
        if claim.waits_for is WaitReason.LANE_LIMIT:
            return self._limited(lane, self._open_to(lane), claimed=claim.cost)
        if claim.waits_for is WaitReason.COMPUTE_LIMIT:
            return self._compute_beside(claim)
        if claim.lane == lane:
            room = self._limited(lane, self._open_to(lane) - claim.cost, claimed=claim.cost)
        else:
            beyond_kept = claim.cost - self._unused[claim.lane]
            room = self._limited(lane, self._unused[lane] + (self._shared - beyond_kept))
        if compute and claim.compute and self._capacity.compute_most is not None:
            room = room.least(self._compute_beside(claim))
        return room

    def _compute_beside(self, claim: _Claim) -> Resources:
        most = self._capacity.compute_most or self._capacity.total
        return most - self._compute - claim.cost

    def _limited(
        self, lane: str, room: Resources, *, claimed: Resources | None = None
    ) -> Resources:
        most = self._capacity.lanes[lane].most
        if most is None:
            return room
        rest = most - self._used[lane]
        return room.least(rest if claimed is None else rest - claimed)

    def _open_to(self, lane: str) -> Resources:
        return self._unused[lane] + self._shared

    def _divide(self) -> None:
        """Set aside what each lane has not used of what is kept for it. The rest is shared."""
        self._unused = {
            lane: room.kept - self._used[lane] for lane, room in self._capacity.lanes.items()
        }
        self._shared = self._free
        for unused in self._unused.values():
            self._shared -= unused


def _limit(reason: WaitReason) -> WaitReason | None:
    """Return the limit that a reason names, or None for the room of the whole worker."""
    limits = WaitReason.LANE_LIMIT, WaitReason.COMPUTE_LIMIT
    return reason if reason in limits else None
