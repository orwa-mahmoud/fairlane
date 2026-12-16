"""Turn-taking between tenants inside one lane."""

from collections.abc import Sequence
from datetime import datetime
from itertools import groupby

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.ports import Candidate, SchedulingPolicy, WorkerLoad
from fairlane.domain.scheduling.priority import effective_priority


def turn_started(candidate: Candidate, load: WorkerLoad) -> datetime:
    """Return since when the candidate's tenant has gone without a start in this lane."""
    last = load.last_started.get((candidate.tenant, candidate.lane))
    return candidate.ready_at if last is None else max(candidate.ready_at, last)


def fair_order(
    lane: Lane, candidates: Sequence[Candidate], load: WorkerLoad, policy: SchedulingPolicy
) -> list[Candidate]:
    """Order one lane's candidates by whose turn it is.

    The tenant with the fewest running jobs for its weight goes first. Tenants that are level
    take turns by how long each has gone without a start. Priority ranks jobs of the same tenant
    and never lifts one tenant over another.
    """

    def by_tenant(candidate: Candidate) -> str:
        return candidate.tenant

    queues = [
        sorted(
            group,
            key=lambda c: (-effective_priority(c, load.now, policy.aging_seconds), c.sequence),
        )
        for _, group in groupby(sorted(candidates, key=by_tenant), key=by_tenant)
    ]

    def turn(queue: list[Candidate]) -> tuple[float, float, int]:
        tenant = queue[0].tenant
        share = load.running.get((tenant, lane), 0) / policy.weight(tenant)
        longest_waiting = min(queue, key=lambda c: c.ready_at)
        return share, turn_started(longest_waiting, load).timestamp(), queue[0].sequence

    return [candidate for queue in sorted(queues, key=turn) for candidate in queue]
