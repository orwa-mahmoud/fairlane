"""Turn-taking between tenants inside one lane."""

from collections.abc import Iterable, Iterator
from datetime import datetime

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.ports import Candidate, SchedulingPolicy, WorkerLoad
from fairlane.domain.scheduling.priority import effective_priority

type _Turn = tuple[float, float, int]
"""Sorts tenants: the share it runs, since when it has gone without a start, its first job."""


class Turns:
    """One lane's candidates in the order of whose turn it is, while jobs are started.

    The tenant with the fewest running jobs for its weight goes first. Tenants that are level
    take turns by how long each has gone without a start. Priority ranks jobs of the same tenant
    and never lifts one tenant over another.
    """

    def __init__(
        self,
        lane: Lane,
        candidates: Iterable[Candidate],
        load: WorkerLoad,
        policy: SchedulingPolicy,
    ) -> None:
        self._lane = lane
        self._now = load.now
        self._policy = policy
        by_urgency = sorted(
            candidates,
            key=lambda c: (-effective_priority(c, load.now, policy.aging_seconds), c.sequence),
        )
        self._queues: dict[str | None, dict[str, Candidate]] = {}
        for candidate in by_urgency:
            self._queues.setdefault(candidate.tenant, {})[candidate.job_id] = candidate
        self._running = {t: load.running.get((t, lane), 0) for t in self._queues}
        self._last_started = {t: load.last_started.get((t, lane)) for t in self._queues}
        self._turns = {tenant: self._turn(tenant) for tenant in self._queues}

    def __iter__(self) -> Iterator[Candidate]:
        for tenant in sorted(self._turns, key=self._turns.__getitem__):
            yield from self._queues[tenant].values()

    def waiting_since(self, candidate: Candidate) -> datetime:
        """Return since when the candidate's tenant has gone without a start in this lane."""
        last = self._last_started[candidate.tenant]
        return candidate.ready_at if last is None else max(candidate.ready_at, last)

    def start(self, candidate: Candidate) -> list[Candidate]:
        """Count a candidate as running, and return those that its tenant's limit now stops."""
        tenant = candidate.tenant
        queue = self._queues[tenant]
        del queue[candidate.job_id]
        self._running[tenant] += 1
        self._last_started[tenant] = self._now
        limit = self._policy.tenant_limits.get(self._lane)
        stopped = []
        if limit is not None and self._running[tenant] >= limit:
            stopped = list(queue.values())
            queue.clear()
        if queue:
            self._turns[tenant] = self._turn(tenant)
        else:
            del self._turns[tenant]
        return stopped

    def _turn(self, tenant: str | None) -> _Turn:
        queue = self._queues[tenant].values()
        share = self._running[tenant] / self._policy.weight(tenant)
        longest_waiting = min(queue, key=lambda c: c.ready_at)
        return share, self.waiting_since(longest_waiting).timestamp(), next(iter(queue)).sequence
