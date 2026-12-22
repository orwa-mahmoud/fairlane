"""Puts jobs together that failed for the same reason."""

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from fairlane.domain.jobs.entities import Job

TEXTS_OF_ONE_TYPE: Final = 3
"""A type of error with more texts than this holds names or numbers in them, and is one reason."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Reason:
    """Jobs of one kind whose latest errors start with the same text."""

    kind: str
    error: str
    jobs: int
    newest_at: datetime


def reasons(jobs: Iterable[Job]) -> list[Reason]:
    """Return the reasons with the most jobs first."""
    failed = [(job.submission.kind, job.outcome.error, job) for job in jobs if job.outcome.error]
    texts: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
    for kind, error, _ in failed:
        texts[kind, _type(error)].add(error)
    together: defaultdict[tuple[str, str], list[datetime]] = defaultdict(list)
    for kind, error, job in failed:
        many = len(texts[kind, _type(error)]) > TEXTS_OF_ONE_TYPE
        together[kind, _type(error) if many else error].append(job.finished_at or job.due_at)
    found = [
        Reason(kind=kind, error=error, jobs=len(times), newest_at=max(times))
        for (kind, error), times in together.items()
    ]
    return sorted(found, key=lambda reason: (-reason.jobs, reason.kind, reason.error))


def _type(error: str) -> str:
    return error.partition(":")[0]
