"""Compares what was submitted, what the database recorded and what happened outside."""

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from itertools import pairwise

from fairlane import HistoryEntry, Job, JobEvent, JobState
from support.fault_jobs import Trace

type Interruptions = Mapping[int, float]
"""When each worker process was killed or frozen, by process id."""


@dataclass
class Findings:
    """What went wrong, which must be nothing, and figures for the report."""

    missing: list[str] = field(default_factory=list)
    unfinished: list[str] = field(default_factory=list)
    overlapping: list[str] = field(default_factory=list)
    out_of_order: list[str] = field(default_factory=list)
    duplicate_effects: list[str] = field(default_factory=list)
    lost_effects: list[str] = field(default_factory=list)
    untraceable_attempts: list[str] = field(default_factory=list)
    lost_attempts: int = 0
    resolved_by_operator: int = 0
    acts_of_woken_workers: int = 0
    """Lines written by a worker after it was frozen past its lease and woke up."""
    slowest_recovery_seconds: float = 0.0

    @property
    def violations(self) -> dict[str, list[str]]:
        return {
            name: value for name, value in vars(self).items() if isinstance(value, list) and value
        }


class _Attempts:
    """Begin and end of every attempt, leaving out what a woken worker did too late."""

    def __init__(self, trace: Sequence[Trace], interruptions: Interruptions) -> None:
        self._stopped = interruptions
        self._ends = {
            (line.job_id, line.attempt, line.pid): line.at for line in trace if line.what == "end"
        }
        self.too_late = [line for line in trace if line.at > self._stopped_at(line)]
        self.by_job: dict[str, list[Trace]] = defaultdict(list)
        for line in trace:
            if line.what == "begin" and line.at <= self._stopped_at(line):
                self.by_job[line.job_id].append(line)

    def end_of(self, line: Trace) -> float:
        """An interrupted attempt ends with its process."""
        stopped = self._stopped_at(line)
        return min(self._ends.get((line.job_id, line.attempt, line.pid), stopped), stopped)

    def _stopped_at(self, line: Trace) -> float:
        return self._stopped.get(line.pid, float("inf"))


def reconcile(
    submitted: Sequence[str],
    jobs: Mapping[str, Job],
    histories: Mapping[str, Sequence[HistoryEntry]],
    trace: Sequence[Trace],
    interruptions: Interruptions,
) -> Findings:
    attempts = _Attempts(trace, interruptions)
    findings = Findings(
        missing=[job_id for job_id in submitted if job_id not in jobs],
        acts_of_woken_workers=len(attempts.too_late),
    )
    effects = Counter(line.job_id for line in trace if line.what == "effect")
    for job in jobs.values():
        events = Counter(entry.event for entry in histories[job.id])
        findings.lost_attempts += events[JobEvent.LEASE_LOST]
        findings.resolved_by_operator += events[JobEvent.RESOLVED]
        ended = [entry for entry in histories[job.id] if entry.started_at is not None]
        if len(ended) != job.attempts:
            findings.untraceable_attempts.append(job.id)
        _check_outcome(job, effects[job.id], findings)
        if job.submission.kind == "repeatable":
            for earlier, later in pairwise(attempts.by_job[job.id]):
                gap = later.at - attempts.end_of(earlier)
                findings.slowest_recovery_seconds = max(findings.slowest_recovery_seconds, gap)
    _check_order(jobs, attempts, findings)
    return findings


def _check_outcome(job: Job, effects: int, findings: Findings) -> None:
    if job.state is not JobState.SUCCEEDED:
        findings.unfinished.append(job.id)
    elif effects == 0 and job.submission.kind != "pay":  # This one acts in the database only.
        findings.lost_effects.append(job.id)
    if job.submission.kind == "send-once" and effects > 1:
        findings.duplicate_effects.append(job.id)


def _check_order(jobs: Mapping[str, Job], attempts: _Attempts, findings: Findings) -> None:
    by_key: dict[tuple[str | None, str], list[Trace]] = defaultdict(list)
    for job_id, begins in attempts.by_job.items():
        submission = jobs[job_id].submission
        if submission.ordering_key is not None:
            by_key[submission.tenant, submission.ordering_key] += begins
    for begins in by_key.values():
        for earlier, later in pairwise(sorted(begins, key=lambda line: line.at)):
            if later.at < attempts.end_of(earlier):
                findings.overlapping.append(later.job_id)
            if jobs[later.job_id].sequence < jobs[earlier.job_id].sequence:
                findings.out_of_order.append(later.job_id)
