"""Whether one more job fits a worker. It never decides which job goes first."""

from collections.abc import Iterator
from dataclasses import dataclass

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.ports import Candidate, Wait, WaitReason, WorkerLoad
from fairlane.domain.scheduling.resources import Dimension, Resources


@dataclass(frozen=True, slots=True)
class _Claim:
    """What a job that collects room will take."""

    job_id: str
    lane: str
    cost: Resources
    compute: bool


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
        self._collecting: _Claim | None = None
        self._divide()

    def wait(self, candidate: Candidate) -> Wait | None:
        """Return None when the job fits without touching what is kept for others."""
        cost = self._capacity.cost(candidate.demand)
        for reason, available in self._available(candidate):
            if short := cost.shortage(available):
                return Wait(reason=reason, short_of=short)
        if self._memory_paused:
            return Wait(reason=WaitReason.MEMORY_IN_USE, short_of=(Dimension.MEMORY,))
        return None

    def _available(self, candidate: Candidate) -> Iterator[tuple[WaitReason, Resources]]:
        """Return what the job must fit into, with the reason it waits when it does not.

        A limit comes before a full worker, because it holds the job back on an empty one too.
        """
        lane, compute = candidate.lane, candidate.demand.processes > 0
        if (most := self._capacity.lanes[lane].most) is not None:
            yield WaitReason.LANE_LIMIT, most - self._used[lane]
        if compute and (most := self._capacity.compute_most) is not None:
            yield WaitReason.COMPUTE_LIMIT, most - self._compute
        yield WaitReason.BUSY, self._free
        yield WaitReason.PROTECTED, self._open_to(lane)
        claim = self._collecting
        if claim is not None and claim.job_id != candidate.job_id:
            yield WaitReason.HELD, self._beside(claim, lane, compute=compute)

    @property
    def collecting(self) -> bool:
        """Whether room is being collected for a job."""
        return self._collecting is not None

    def collect_for(self, candidate: Candidate) -> None:
        """Keep what the job needs from every job that is asked about after it.

        The first one asked for keeps its claim. One at a time, or two large jobs would each hold
        half of what the other needs. Nothing is kept while the memory in use stops every job.
        """
        if self._collecting is None and not self._memory_paused:
            cost = self._capacity.cost(candidate.demand)
            self._collecting = _Claim(
                candidate.job_id, candidate.lane, cost, candidate.demand.processes > 0
            )

    def collect_for_nobody(self) -> None:
        self._collecting = None

    def take(self, candidate: Candidate) -> None:
        cost = self._capacity.cost(candidate.demand)
        self._free -= cost
        self._used[candidate.lane] += cost
        if candidate.demand.processes:
            self._compute += cost
        self._divide()

    def _beside(self, claim: _Claim, lane: str, *, compute: bool) -> Resources:
        """What a job in ``lane`` may take without delaying the job that collects room."""
        if claim.lane == lane:
            room = self._limited(lane, self._open_to(lane) - claim.cost, claimed=claim.cost)
        else:
            beyond_kept = claim.cost - self._unused[claim.lane]
            room = self._limited(lane, self._unused[lane] + (self._shared - beyond_kept))
        most = self._capacity.compute_most
        if compute and claim.compute and most is not None:
            room = room.least(most - self._compute - claim.cost)
        return room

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
