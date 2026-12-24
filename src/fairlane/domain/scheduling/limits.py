"""Whether a job may run now, whatever room there is and whoever goes first."""

from collections import Counter
from collections.abc import Sequence

from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.ports import (
    Candidate,
    SchedulingPolicy,
    Wait,
    WaitReason,
    WorkerLoad,
)


class Limits:
    """Applies what the application set for lanes, tenants and ordering keys."""

    def __init__(self, capacity: Capacity, policy: SchedulingPolicy, load: WorkerLoad) -> None:
        self._capacity = capacity
        self._policy = policy
        self._running = Counter(load.running)
        self._active_keys = load.active_keys

    def sort_out(self, candidates: Sequence[Candidate]) -> tuple[list[Candidate], dict[str, Wait]]:
        """Split candidates into those that may start in this round and the others.

        The first job of an ordering key stands in front of the others whether it may start or
        not, so starting it changes nothing for them.
        """
        open_to_start = []
        waits = {}
        taken_keys = set(self._active_keys)
        for candidate in sorted(candidates, key=lambda c: c.sequence):
            wait = self._never(candidate)
            if candidate.ordering_key is not None:
                key = candidate.tenant, candidate.ordering_key
                if wait is None and key in taken_keys:
                    wait = Wait(reason=WaitReason.ORDERING)
                taken_keys.add(key)
            if wait is None:
                open_to_start.append(candidate)
            else:
                waits[candidate.job_id] = wait
        return open_to_start, waits

    def wait(self, candidate: Candidate) -> Wait | None:
        """Return why a job may not start now. That stays so until a running job ends."""
        limit = self._policy.tenant_limits.get(candidate.lane)
        if limit is not None and self._running[candidate.tenant, candidate.lane] >= limit:
            return Wait(reason=WaitReason.TENANT_LIMIT)
        return None

    def take(self, candidate: Candidate) -> None:
        self._running[candidate.tenant, candidate.lane] += 1

    def _never(self, candidate: Candidate) -> Wait | None:
        if candidate.lane not in self._capacity.served:
            return Wait(reason=WaitReason.UNSERVED_LANE)
        if short := self._capacity.never(candidate.lane, candidate.demand):
            return Wait(reason=WaitReason.UNSCHEDULABLE, short_of=short)
        return None
