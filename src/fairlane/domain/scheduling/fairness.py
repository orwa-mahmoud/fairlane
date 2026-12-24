"""Turn-taking between tenants inside one lane."""

from collections.abc import Iterable, Iterator
from datetime import datetime

from fairlane.domain.scheduling.ports import Candidate, SchedulingPolicy, WorkerLoad
from fairlane.domain.scheduling.priority import effective_priority
from fairlane.domain.scheduling.resources import Resources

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
        lane: str,
        candidates: Iterable[Candidate],
        load: WorkerLoad,
        policy: SchedulingPolicy,
    ) -> None:
        self._now = load.now
        self._policy = policy
        by_urgency = sorted(
            candidates,
            key=lambda c: (-effective_priority(c, load.now, policy.aging_seconds), c.sequence),
        )
        self._queues: dict[str | None, dict[str, Candidate]] = {}
        for candidate in by_urgency:
            self._queues.setdefault(candidate.tenant, {})[candidate.job_id] = candidate
        self._running = {t: load.running.get((t, lane), Resources()).tasks for t in self._queues}
        rules = {tenant: load.rules.get(tenant) for tenant in self._queues}
        self._weights = {t: 1 if rule is None else rule.weight for t, rule in rules.items()}
        self._last_started = {t: load.last_started.get((t, lane)) for t in self._queues}
        self._lane_started = load.lane_started.get(lane)
        self._turns = {tenant: self._turn(tenant) for tenant in self._queues}

    def __iter__(self) -> Iterator[Candidate]:
        for tenant in sorted(self._turns, key=self._turns.__getitem__):
            yield from self._queues[tenant].values()

    @property
    def overdue_since(self) -> float | None:
        """Since when the lane is owed a start, or None while it is not."""
        ready = [job.ready_at for queue in self._queues.values() for job in queue.values()]
        if not ready:
            return None
        since = min(ready)
        if self._lane_started is not None:
            since = max(since, self._lane_started)
        waited = (self._now - since).total_seconds()
        return since.timestamp() if waited >= self._policy.lane_turn_seconds else None

    def start(self, candidate: Candidate) -> None:
        """Count a candidate as running."""
        self._running[candidate.tenant] += 1
        self._last_started[candidate.tenant] = self._lane_started = self._now
        self.drop(candidate)

    def drop(self, candidate: Candidate) -> None:
        """Leave a candidate out from now on."""
        tenant = candidate.tenant
        queue = self._queues[tenant]
        del queue[candidate.job_id]
        if queue:
            self._turns[tenant] = self._turn(tenant)
        else:
            del self._turns[tenant]

    def _waiting_since(self, candidate: Candidate) -> datetime:
        """Return since when the candidate's tenant has gone without a start in this lane."""
        last = self._last_started[candidate.tenant]
        return candidate.ready_at if last is None else max(candidate.ready_at, last)

    def _turn(self, tenant: str | None) -> _Turn:
        queue = self._queues[tenant].values()
        share = self._running[tenant] / self._weights[tenant]
        longest_waiting = min(queue, key=lambda c: c.ready_at)
        return share, self._waiting_since(longest_waiting).timestamp(), next(iter(queue)).sequence
