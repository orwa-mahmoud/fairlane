"""Priority within one tenant's share of a lane."""

from datetime import datetime

from fairlane.domain.jobs.entities import MAX_PRIORITY
from fairlane.domain.scheduling.ports import Candidate


def effective_priority(candidate: Candidate, now: datetime, aging_seconds: float) -> int:
    """Raise priority by one for every ``aging_seconds`` waited, up to the highest priority.

    Every job reaches the top in bounded time, where the oldest one wins. Urgent arrivals can
    delay a job but cannot pass it forever.
    """
    waited = max(0.0, (now - candidate.ready_at).total_seconds())
    return min(MAX_PRIORITY, candidate.priority + int(waited / aging_seconds))
