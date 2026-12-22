"""The scheduling policy, in plain Python with no clock and no I/O.

Progress rests on one assumption: running jobs end. Then every schedulable job starts, because

* a lane's guaranteed minimum is never lent to another lane;
* tenants inside a lane take turns, and aging brings each job to the front of its tenant;
* a job at the front that still does not fit collects capacity as running work drains.
"""

from collections.abc import Iterable, Sequence

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.fairness import fair_order, turn_started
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
    """Chooses the next job for one worker."""

    def __init__(self, role: WorkerRole, policy: SchedulingPolicy) -> None:
        self._role = role
        self._policy = policy

    def pick(self, candidates: Sequence[Candidate], load: WorkerLoad) -> Decision:
        waits: dict[str, Wait] = {}
        queues = self._queues(candidates, load, waits)
        held = self._longest_held(queues.values(), load)
        if held is not None and self._capacity_wait(held, load, None) is None:
            return Decision(start=held, waits=waits)
        for queue in queues.values():
            for candidate in queue:
                wait = self._capacity_wait(candidate, load, held)
                if wait is None:
                    return Decision(start=candidate, waits=waits)
                waits[candidate.job_id] = wait
        return Decision(waits=waits)

    def _queues(
        self, candidates: Sequence[Candidate], load: WorkerLoad, waits: dict[str, Wait]
    ) -> dict[Lane, list[Candidate]]:
        """Split eligible candidates by lane in fair order, recording why the rest are not."""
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
        return {
            lane: fair_order(lane, queue, load, self._policy) for lane, queue in eligible.items()
        }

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
        self, queues: Iterable[Sequence[Candidate]], load: WorkerLoad
    ) -> Candidate | None:
        """Find the job that capacity is collected for.

        Each lane nominates its first long-waiting job, unless a job ahead of it in turn can
        start. The nominee keeps its claim until it starts, including when it finally fits.

        The tenant that has gone longest without a start wins, so a deep backlog of old jobs
        cannot keep the hold to itself. One hold at a time keeps two large jobs from each
        keeping half of what the other needs.
        """
        nominees = []
        for queue in queues:
            for candidate in queue:
                waited = (load.now - candidate.ready_at).total_seconds()
                if waited >= self._policy.hold_after_seconds:
                    nominees.append(candidate)
                    break
                if self._capacity_wait(candidate, load, None) is None:
                    break
        return min(nominees, key=lambda c: (turn_started(c, load), c.sequence), default=None)

    def _capacity_wait(
        self, candidate: Candidate, load: WorkerLoad, held: Candidate | None
    ) -> Wait | None:
        """Return None when the candidate fits without touching what others are promised."""
        demand, lane = candidate.demand, candidate.lane
        if short := demand.shortage(load.free):
            return Wait(reason=WaitReason.BUSY, short_of=short)
        unused = self._unused_guarantees(load)
        shared = load.free
        for guarantee in unused.values():
            shared -= guarantee
        if short := demand.shortage(unused[lane] + shared):
            return Wait(reason=WaitReason.PROTECTED, short_of=short)
        if held is None or held is candidate:
            return None
        if held.lane is lane:
            room = unused[lane] + shared - held.demand
        else:
            room = unused[lane] + (shared - (held.demand - unused[held.lane]))
        if short := demand.shortage(room):
            return Wait(reason=WaitReason.HELD, short_of=short)
        return None

    def _unused_guarantees(self, load: WorkerLoad) -> dict[Lane, Resources]:
        return {
            lane: guarantee - load.used.get(lane, Resources())
            for lane, guarantee in self._role.guarantees.items()
        }
