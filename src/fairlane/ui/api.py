"""What each address of the API does, through the same client an application uses."""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import asdict, dataclass, fields, replace
from http import HTTPMethod, HTTPStatus
from typing import Final

from fairlane.domain.jobs.entities import ALL, Job, JobState, Resolution
from fairlane.domain.jobs.policies import SETTLED
from fairlane.domain.jobs.retention import Retention
from fairlane.domain.schedules.entities import StoredSchedule
from fairlane.errors import JobNotFoundError, ScheduleNotFoundError, StaleJobError
from fairlane.sdk.client import Client, audit_logger, whose_work
from fairlane.sdk.documents import (
    Document,
    data_document,
    explanation_document,
    history_document,
    job_document,
    schedule_document,
    worker_document,
)
from fairlane.ui.access import EVERYONE, Access, Action, Whose
from fairlane.ui.fields import Body, Query
from fairlane.ui.live import Live, Stream
from fairlane.ui.web import RequestError

JOB_ACTIONS: Final = (Action.VIEW_DATA, Action.RETRY, Action.CANCEL, Action.RESOLVE)
SCHEDULE_ACTIONS: Final = (Action.PAUSE_SCHEDULE, Action.DELETE_SCHEDULE)
JOBS_ON_A_PAGE: Final = 50
NOT_VISIBLE: Final = "It does not exist, or you are not allowed to see it."


@dataclass(frozen=True, slots=True, kw_only=True)
class Call:
    """One request with its fields, and the user's access."""

    client: Client
    access: Access
    query: Query
    body: Body
    live: Live


@dataclass(frozen=True, slots=True)
class Route:
    """What answers an address, and the fields it takes."""

    answer: Callable[[Call], Awaitable[Document | Stream]]
    query: tuple[str, ...] = ()
    body: tuple[str, ...] = ()


async def show_actions(call: Call) -> Document:
    """Say who the user is, what they may do with some work, and how the page stays up to date."""
    whose = call.query.whose()
    user = await call.access.require(Action.VIEW, whose)
    allowed = await call.access.allowed(Action, whose)
    return {"user": user, "actions": allowed, "live": call.live}


async def follow_changes(call: Call) -> Stream:
    """Keep telling a page that shows the work of a tenant and an owner when to load it again."""
    whose = call.query.whose()
    await call.access.require(Action.VIEW, whose)
    if call.live is not Live.SSE:
        raise RequestError(HTTPStatus.NOT_FOUND, 'This needs live="sse" where the API is mounted.')
    return Stream(call.client.watch, whose)


async def list_jobs(call: Call) -> Document:
    whose, limit = call.query.whose(), call.query.number("limit") or JOBS_ON_A_PAGE
    states, kind = call.query.members("state", JobState), call.query.text("kind")
    job_id = call.query.text("id")
    before = call.query.number("before")
    await call.access.require(Action.VIEW, whose)
    jobs = await call.client.jobs(
        tenant=whose.tenant,
        owner=call.query.owner(),
        states=states,
        kind=kind,
        job_id=job_id,
        before=before,
        limit=limit,
    )
    more = jobs[-1].sequence if len(jobs) == limit else None
    return {"jobs": [job_document(job) for job in jobs], "next_before": more}


async def count_jobs(call: Call) -> Document:
    whose, stop_at = call.query.whose(), call.query.number("stop_at")
    await call.access.require(Action.VIEW, whose)
    return {
        "counts": await call.client.counts(
            tenant=whose.tenant, owner=call.query.owner(), stop_at=stop_at
        )
    }


async def show_job(call: Call) -> Document:
    """Describe a job without its data, and say why it waits and what the user may do with it."""
    job = await _visible_job(call)
    tenant = job.submission.tenant
    history = await call.client.history(job.id, tenant=tenant)
    return {
        "job": job_document(job),
        "history": [history_document(entry) for entry in history],
        "explanation": await _explanation(call, job),
        "actions": await call.access.allowed(JOB_ACTIONS, Whose.stored(job.submission)),
    }


async def show_data(call: Call) -> Document:
    """Send what a job was given and what it returned. No other address does."""
    job = await _visible_job(call)
    await call.access.require(Action.VIEW_DATA, Whose.stored(job.submission))
    return data_document(job)


async def retry_job(call: Call) -> Document:
    reason, generation = call.body.text("reason"), call.body.number("generation")
    job = await _visible_job(call)
    user = await call.access.require(Action.RETRY, Whose.stored(job.submission))
    _require_unchanged(job, generation)
    return {"job": job_document(await call.client.retry(job, actor=user, reason=reason))}


async def cancel_job(call: Call) -> Document:
    reason = call.body.text("reason")
    job = await _visible_job(call)
    user = await call.access.require(Action.CANCEL, Whose.stored(job.submission))
    cancelled = await call.client.cancel(
        job.id, tenant=job.submission.tenant, actor=user, reason=reason
    )
    return {"job": job_document(cancelled)}


async def resolve_job(call: Call) -> Document:
    reason, generation = call.body.text("reason"), call.body.number("generation")
    outcome = call.body.member("outcome", Resolution)
    job = await _visible_job(call)
    user = await call.access.require(Action.RESOLVE, Whose.stored(job.submission))
    _require_unchanged(job, generation)
    resolved = await call.client.resolve(job, outcome, actor=user, reason=reason)
    return {"job": job_document(resolved)}


async def list_schedules(call: Call) -> Document:
    whose = call.query.whose()
    await call.access.require(Action.VIEW, whose)
    stored = await call.client.schedules(tenant=whose.tenant, owner=call.query.owner())
    return {"schedules": [schedule_document(schedule) for schedule in stored]}


async def show_schedule(call: Call) -> Document:
    stored = await _visible_schedule(call)
    whose = Whose.stored(stored.schedule.submission)
    return {
        "schedule": schedule_document(stored),
        "actions": await call.access.allowed(SCHEDULE_ACTIONS, whose),
    }


async def pause_schedule(call: Call) -> Document:
    name, tenant, user = await _changeable_schedule(call, Action.PAUSE_SCHEDULE)
    paused = await call.client.pause_schedule(name, tenant=tenant)
    _audit_schedule("pause", name, tenant, user)
    return {"schedule": schedule_document(paused)}


async def resume_schedule(call: Call) -> Document:
    name, tenant, user = await _changeable_schedule(call, Action.PAUSE_SCHEDULE)
    resumed = await call.client.resume_schedule(name, tenant=tenant)
    _audit_schedule("resume", name, tenant, user)
    return {"schedule": schedule_document(resumed)}


async def delete_schedule(call: Call) -> Document:
    name, tenant, user = await _changeable_schedule(call, Action.DELETE_SCHEDULE)
    await call.client.delete_schedule(name, tenant=tenant)
    _audit_schedule("delete", name, tenant, user)
    return {"deleted": name}


async def list_workers(call: Call) -> Document:
    """List every worker. They serve all tenants, so the user must be allowed to see all."""
    await call.access.require(Action.VIEW, EVERYONE)
    return {"workers": [worker_document(worker) for worker in await call.client.workers()]}


async def preview_cleanup(call: Call) -> Document:
    tenant, retention = call.query.tenants(), Retention(**call.body.ages())
    await call.access.require(Action.CLEAN_UP, Whose(tenant, ALL))
    return asdict(await call.client.preview_cleanup(retention, tenant=tenant))


async def clean_up(call: Call) -> Document:
    tenant, retention = call.query.tenants(), Retention(**call.body.ages())
    user = await call.access.require(Action.CLEAN_UP, Whose(tenant, ALL))
    audit_logger.info("clean up started by %s: finished work %s", user, whose_work(tenant))
    return asdict(await call.client.clean_up(retention, tenant=tenant))


async def _visible_job(call: Call) -> Job:
    """Read the job and let the guard judge its stored tenant and owner.

    Somebody who may not see all work of the tenant gets the same answer for a job that does not
    exist as for one that belongs to somebody else.
    """
    job_id, tenant = call.query.required("id"), call.query.tenant()
    job = await call.client.get(job_id, tenant=tenant)
    whose = Whose(tenant, ALL) if job is None else Whose.stored(job.submission)
    await call.access.require(Action.VIEW, whose, refusal=NOT_VISIBLE)
    if job is None:
        raise JobNotFoundError(job_id, tenant=tenant)
    return job


async def _visible_schedule(call: Call) -> StoredSchedule:
    """Read a schedule under the same rule as a job."""
    name, tenant = call.query.required("name"), call.query.tenant()
    listed = await call.client.schedules(tenant=tenant)
    stored = next((found for found in listed if found.schedule.name == name), None)
    whose = Whose(tenant, ALL) if stored is None else Whose.stored(stored.schedule.submission)
    await call.access.require(Action.VIEW, whose, refusal=NOT_VISIBLE)
    if stored is None:
        raise ScheduleNotFoundError(name, tenant=tenant)
    return stored


async def _changeable_schedule(call: Call, action: Action) -> tuple[str, str | None, str]:
    """Return a schedule's name and tenant, and the name of the user who may change it."""
    stored = await _visible_schedule(call)
    name, submission = stored.schedule.name, stored.schedule.submission
    user = await call.access.require(action, Whose.stored(submission))
    return name, submission.tenant, user


def _audit_schedule(what: str, name: str, tenant: str | None, user: str) -> None:
    audit_logger.info("%s by %s: schedule %s %s", what, user, name, whose_work(tenant))


async def _explanation(call: Call, job: Job) -> Document | None:
    """Say why a job waits. An earlier job is named only to somebody who may see that one too."""
    if job.state in SETTLED or job.state is JobState.RUNNING:
        return None
    tenant = job.submission.tenant
    explanation = await call.client.explain(job.id, tenant=tenant)
    if explanation.blocked_by is not None:
        blocker = await call.client.get(explanation.blocked_by, tenant=tenant)
        if blocker is None or not await call.access.allowed(
            [Action.VIEW], Whose.stored(blocker.submission)
        ):
            explanation = replace(explanation, blocked_by=None)
    return explanation_document(explanation)


def _require_unchanged(job: Job, generation: int) -> None:
    """Refuse to act on a job that is not the one the user looked at."""
    if job.generation != generation:
        raise StaleJobError(job.id)


_WHOSE: Final = ("tenant", "all_tenants", "owner")
_JOB: Final = ("id", "tenant")
_SCHEDULE: Final = ("name", "tenant")
_CLEANUP: Final = ("tenant", "all_tenants")
_AGES: Final = tuple(field.name for field in fields(Retention))

ROUTES: Final[Mapping[str, Mapping[str, Route]]] = {
    "/api/actions": {HTTPMethod.GET: Route(show_actions, _WHOSE)},
    "/api/changes": {HTTPMethod.GET: Route(follow_changes, _WHOSE)},
    "/api/jobs": {
        HTTPMethod.GET: Route(list_jobs, (*_WHOSE, "state", "kind", "id", "before", "limit"))
    },
    "/api/counts": {HTTPMethod.GET: Route(count_jobs, (*_WHOSE, "stop_at"))},
    "/api/job": {HTTPMethod.GET: Route(show_job, _JOB)},
    "/api/job/data": {HTTPMethod.GET: Route(show_data, _JOB)},
    "/api/job/retry": {HTTPMethod.POST: Route(retry_job, _JOB, ("generation", "reason"))},
    "/api/job/cancel": {HTTPMethod.POST: Route(cancel_job, _JOB, ("reason",))},
    "/api/job/resolve": {
        HTTPMethod.POST: Route(resolve_job, _JOB, ("generation", "outcome", "reason"))
    },
    "/api/schedules": {HTTPMethod.GET: Route(list_schedules, _WHOSE)},
    "/api/schedule": {
        HTTPMethod.GET: Route(show_schedule, _SCHEDULE),
        HTTPMethod.DELETE: Route(delete_schedule, _SCHEDULE),
    },
    "/api/schedule/pause": {HTTPMethod.POST: Route(pause_schedule, _SCHEDULE)},
    "/api/schedule/resume": {HTTPMethod.POST: Route(resume_schedule, _SCHEDULE)},
    "/api/workers": {HTTPMethod.GET: Route(list_workers)},
    "/api/clean-up": {HTTPMethod.POST: Route(clean_up, _CLEANUP, _AGES)},
    "/api/clean-up/preview": {HTTPMethod.POST: Route(preview_cleanup, _CLEANUP, _AGES)},
}
"""Every address and method. Names travel as fields, because a schedule's may hold a slash."""
