"""Says why a job has not started, by asking the scheduler about every live worker."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from fairlane.domain.jobs.entities import Job, JobState
from fairlane.domain.jobs.policies import DELAYED
from fairlane.domain.scheduling.picker import Picker
from fairlane.domain.scheduling.ports import (
    Candidate,
    SchedulingPolicy,
    Wait,
    WaitReason,
    WorkerLoad,
)
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.workers import WorkerReport

_CLOSEST_FIRST: Final = (
    WaitReason.QUEUED,
    WaitReason.TENANT_LIMIT,
    WaitReason.MEMORY_IN_USE,
    WaitReason.LANE_LIMIT,
    WaitReason.COMPUTE_LIMIT,
    WaitReason.BUSY,
    WaitReason.PROTECTED,
    WaitReason.TENANT_RULE_FAILED,
    WaitReason.OVER_TENANT_LIMIT,
    WaitReason.UNSCHEDULABLE,
    WaitReason.NO_HANDLER,
    WaitReason.UNSERVED_LANE,
)
"""When workers differ, the one nearest to starting the job explains the wait."""

_MEANING: Final = {
    WaitReason.QUEUED: "Nothing prevents it. Work whose turn comes first starts before it.",
    WaitReason.TENANT_LIMIT: "The limit of {tenant} is reached.",
    WaitReason.OVER_TENANT_LIMIT: "It can never start, because it alone needs more than {tenant} "
    "may use. Raise that limit or cancel the job.",
    WaitReason.TENANT_RULE_FAILED: "The rule of {tenant} could not be read. "
    "The log of the worker has the error.",
    WaitReason.BUSY: "Every worker that could run it is full.",
    WaitReason.PROTECTED: "The room that is free is kept for other lanes than {lane}.",
    WaitReason.LANE_LIMIT: "The lane {lane} already uses the most it may.",
    WaitReason.COMPUTE_LIMIT: "Calculation jobs already use the most they may.",
    WaitReason.MEMORY_IN_USE: "It would fit, but more memory is really in use than the worker's "
    "pause_above_memory allows. It starts once memory is free again.",
    WaitReason.UNSCHEDULABLE: "It needs more than any running worker may give it, by its size, "
    "the most for the lane {lane} or the most for calculation jobs. "
    "Start a worker with more room or cancel the job.",
    WaitReason.NO_HANDLER: "No running worker that serves the lane {lane} has a handler "
    "for its kind and payload version.",
    WaitReason.UNSERVED_LANE: "No running worker serves the lane {lane}.",
    WaitReason.NO_WORKER: "No worker is running.",
    WaitReason.DELAYED: "Its time has not come.",
    WaitReason.WORKER_LOST: "Its worker stopped responding. "
    "The job waits until a running worker takes it over.",
    WaitReason.ORDERING: "An earlier job with the same ordering key has not finished.",
}


@dataclass(frozen=True, slots=True, kw_only=True)
class Explanation:
    """Why a job is where it is. It names nothing that belongs to another tenant."""

    state: JobState
    """Where the job is in its life."""
    reason: WaitReason | None
    """None when the job is not waiting to start."""
    summary: str
    """The reason as a sentence."""
    short_of: tuple[Dimension, ...] = ()
    """The resources that are missing, when capacity is the reason."""
    starts_after: datetime | None = None
    """The earliest start, when the job waits for its time."""
    blocked_by: str | None = None
    """The earlier job with the same ordering key that has to finish first."""


def explain(
    job: Job,
    *,
    is_due: bool,
    blocker: Job | None,
    workers: Sequence[WorkerReport],
    tenant_running: Mapping[str, Resources],
) -> Explanation:
    """Explain a job from the stored facts and the latest reports of live workers.

    A job whose time has come waits like any other, also before a worker has seen that it is due.
    ``tenant_running`` is what the running jobs of its tenant count, by lane.
    """
    if job.state in DELAYED and not is_due:
        return _because(job, WaitReason.DELAYED, starts_after=job.due_at)
    if job.worker_lost_at is not None:
        return _because(job, WaitReason.WORKER_LOST)
    if job.state not in (JobState.WAITING, *DELAYED):
        summary = f"The job is {job.state}."
        return Explanation(state=job.state, reason=None, summary=summary)
    if blocker is not None:
        return _because(job, WaitReason.ORDERING, blocked_by=blocker.id)
    if not workers:
        return _because(job, WaitReason.NO_WORKER)
    waits = [_ask(job, worker, tenant_running) for worker in workers]
    closest = min(waits, key=lambda wait: _CLOSEST_FIRST.index(wait.reason))
    return _because(job, closest.reason, short_of=closest.short_of)


def _ask(job: Job, worker: WorkerReport, tenant_running: Mapping[str, Resources]) -> Wait:
    """Ask one worker's scheduler about this job alone, with the size its handler states."""
    submission = job.submission
    if submission.lane not in worker.capacity.served:
        return Wait(reason=WaitReason.UNSERVED_LANE)
    demand = worker.demands.get((submission.kind, submission.payload_version))
    if demand is None:
        return Wait(reason=WaitReason.NO_HANDLER)
    candidate = Candidate(
        job_id=job.id,
        sequence=job.sequence,
        tenant=submission.tenant,
        kind=submission.kind,
        payload_version=submission.payload_version,
        lane=submission.lane,
        demand=demand,
        ready_at=job.due_at,
    )
    load = WorkerLoad(
        now=job.due_at,
        free=worker.capacity.total - worker.total_used,
        used=worker.used,
        used_by_compute=worker.used_by_compute,
        rules={submission.tenant: worker.rule_of(submission.tenant)},
        running={(submission.tenant, lane): held for lane, held in tenant_running.items()},
        memory_paused=worker.memory is not None and worker.memory.paused,
    )
    waits = Picker(worker.capacity, SchedulingPolicy()).pick([candidate], load).waits
    return waits.get(job.id) or Wait(reason=WaitReason.QUEUED)


def _because(
    job: Job,
    reason: WaitReason,
    *,
    short_of: tuple[Dimension, ...] = (),
    starts_after: datetime | None = None,
    blocked_by: str | None = None,
) -> Explanation:
    tenant = "the work without a tenant" if job.submission.tenant is None else "its tenant"
    return Explanation(
        state=job.state,
        reason=reason,
        summary=_MEANING[reason].format(lane=job.submission.lane, tenant=tenant),
        short_of=short_of,
        starts_after=starts_after,
        blocked_by=blocked_by,
    )
