"""The scheduling policy, in plain Python with no clock and no I/O.

Progress rests on one assumption: running jobs end. Then every schedulable job starts, because

* a lane's guaranteed minimum is never lent to another lane;
* tenants inside a lane take turns, and aging brings each job to the front of its tenant;
* a job at the front that still does not fit collects capacity as running work drains.
"""

from collections.abc import Mapping, Sequence

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.fairness import Turns
from fairlane.domain.scheduling.ports import (
    Candidate,
    Decision,
    SchedulingPolicy,
    Wait,
    WaitReason,
    WorkerLoad,
)
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.roles import WorkerRole


class WeightedPicker:
    """Chooses the next jobs for one worker."""

    def __init__(self, role: WorkerRole, policy: SchedulingPolicy) -> None:
        self._role = role
        self._policy = policy

    def pick(self, candidates: Sequence[Candidate], load: WorkerLoad) -> Decision:
        starts: list[Candidate] = []
        waits: dict[str, Wait] = {}
        lanes = self._lanes(candidates, load, waits)
        room = _Room(self._role.guarantees, load)
        while True:
            held = self._longest_held(lanes, load, room)
            capacity_waits: dict[str, Wait] = {}
            chosen = _next(lanes, room, held, capacity_waits)
            if chosen is None:
                return Decision(starts=starts, waits=waits | capacity_waits)
            starts.append(chosen)
            room.take(chosen)
            for stopped in lanes[chosen.lane].start(chosen):
                waits[stopped.job_id] = Wait(reason=WaitReason.TENANT_LIMIT)

    def _lanes(
        self, candidates: Sequence[Candidate], load: WorkerLoad, waits: dict[str, Wait]
    ) -> dict[Lane, Turns]:
        """Split eligible candidates by lane in fair order, recording why the rest are not.

        The first job of an ordering key stands in front of the others whether it may start or
        not, so starting it changes nothing for them.
        """
        eligible: dict[Lane, list[Candidate]] = {lane: [] for lane in Lane}
        taken_keys = set(load.active_keys)
        for candidate in sorted(candidates, key=lambda c: c.sequence):
            wait = self._rule_wait(candidate, load, taken_keys)
            if candidate.ordering_key is not None:
                taken_keys.add((candidate.tenant, candidate.ordering_key))
            if wait is None:
                eligible[candidate.lane].append(candidate)
            else:
                waits[candidate.job_id] = wait
        return {lane: Turns(lane, found, load, self._policy) for lane, found in eligible.items()}

    def _rule_wait(
        self, candidate: Candidate, load: WorkerLoad, taken_keys: set[tuple[str | None, str]]
    ) -> Wait | None:
        """Apply the rules that free capacity cannot change."""
        lane = candidate.lane
        if lane not in self._role.guarantees:
            return Wait(reason=WaitReason.UNSERVED_LANE)
        if never := candidate.demand.shortage(self._role.obtainable(lane)):
            return Wait(reason=WaitReason.UNSCHEDULABLE, short_of=never)
        if (candidate.tenant, candidate.ordering_key) in taken_keys:
            return Wait(reason=WaitReason.ORDERING)
        limit = self._policy.tenant_limits.get(lane)
        if limit is not None and load.running.get((candidate.tenant, lane), 0) >= limit:
            return Wait(reason=WaitReason.TENANT_LIMIT)
        return None

    def _longest_held(
        self, lanes: Mapping[Lane, Turns], load: WorkerLoad, room: "_Room"
    ) -> Candidate | None:
        """Find the job that capacity is collected for.

        Each lane nominates its first long-waiting job, unless a job ahead of it in turn can
        start. The nominee keeps its claim until it starts, including when it finally fits.

        The tenant that has gone longest without a start wins, so a deep backlog of old jobs
        cannot keep the hold to itself. One hold at a time keeps two large jobs from each
        keeping half of what the other needs.
        """
        nominees = []
        for turns in lanes.values():
            for candidate in turns:
                waited = (load.now - candidate.ready_at).total_seconds()
                if waited >= self._policy.hold_after_seconds:
                    nominees.append(candidate)
                    break
                if room.wait(candidate, None) is None:
                    break
        return min(
            nominees, key=lambda c: (lanes[c.lane].waiting_since(c), c.sequence), default=None
        )


class _Room:
    """The capacity that is left while jobs are chosen."""

    def __init__(self, guarantees: Mapping[Lane, Resources], load: WorkerLoad) -> None:
        self._guarantees = guarantees
        self._used = {lane: load.used.get(lane, Resources()) for lane in guarantees}
        self._free = load.free
        self._divide()

    def take(self, candidate: Candidate) -> None:
        self._free -= candidate.demand
        self._used[candidate.lane] += candidate.demand
        self._divide()

    def wait(self, candidate: Candidate, held: Candidate | None) -> Wait | None:
        """Return None when the candidate fits without touching what others are promised."""
        demand, lane = candidate.demand, candidate.lane
        if short := demand.shortage(self._free):
            return Wait(reason=WaitReason.BUSY, short_of=short)
        if short := demand.shortage(self._open_to[lane]):
            return Wait(reason=WaitReason.PROTECTED, short_of=short)
        if held is None or held is candidate:
            return None
        if held.lane is lane:
            room = self._open_to[lane] - held.demand
        else:
            room = self._unused[lane] + (self._shared - (held.demand - self._unused[held.lane]))
        if short := demand.shortage(room):
            return Wait(reason=WaitReason.HELD, short_of=short)
        return None

    def _divide(self) -> None:
        """Set aside what each lane has not used of its guarantee. The rest is shared."""
        self._unused = {
            lane: guarantee - self._used[lane] for lane, guarantee in self._guarantees.items()
        }
        self._shared = self._free
        for guarantee in self._unused.values():
            self._shared -= guarantee
        self._open_to = {lane: unused + self._shared for lane, unused in self._unused.items()}


def _next(
    lanes: Mapping[Lane, Turns], room: _Room, held: Candidate | None, waits: dict[str, Wait]
) -> Candidate | None:
    """Return the first candidate in turn that fits, recording why those before it do not."""
    if held is not None and room.wait(held, None) is None:
        return held
    for turns in lanes.values():
        for candidate in turns:
            wait = room.wait(candidate, held)
            if wait is None:
                return candidate
            waits[candidate.job_id] = wait
    return None
