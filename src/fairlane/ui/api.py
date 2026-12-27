"""What each address of the API does, through the same client an application uses."""

import logging
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, fields, replace
from datetime import UTC, datetime
from enum import StrEnum
from functools import partial
from http import HTTPMethod, HTTPStatus
from typing import Final

from fairlane.domain.jobs.entities import ALL, Job, JobState, Resolution
from fairlane.domain.jobs.policies import SETTLED
from fairlane.domain.jobs.ports import JOBS_ORDERED, LARGEST_PAGE, JobSort
from fairlane.domain.jobs.retention import Retention
from fairlane.domain.schedules.entities import StoredSchedule
from fairlane.domain.schedules.recurrence import Recurrence, preview
from fairlane.errors import (
    ConfigurationError,
    FairlaneError,
    InvalidJobError,
    InvalidTransitionError,
    JobNotFoundError,
    ScheduleConflictError,
    ScheduleNotFoundError,
    StaleJobError,
    StoreError,
)
from fairlane.sdk.audit import audit_logger, whose_work
from fairlane.sdk.client import Client
from fairlane.sdk.documents import (
    Document,
    data_document,
    explanation_document,
    history_document,
    job_document,
    schedule_document,
    shown_error,
    worker_document,
)
from fairlane.ui.access import EVERYONE, Access, Action, Whose
from fairlane.ui.fields import Body, ChosenJob, Query
from fairlane.ui.live import Live, Stream
from fairlane.ui.reasons import reasons
from fairlane.ui.web import RequestError

logger = logging.getLogger("fairlane.ui")

JOB_ACTIONS: Final = (
    Action.VIEW_DATA,
    Action.RETRY,
    Action.RUN_NOW,
    Action.CANCEL,
    Action.RESOLVE,
)
SCHEDULE_ACTIONS: Final = (
    Action.RUN_SCHEDULE,
    Action.CHANGE_SCHEDULE,
    Action.ADD_SCHEDULE,
    Action.PAUSE_SCHEDULE,
    Action.DELETE_SCHEDULE,
)
RUNS_PREVIEWED: Final = 3
JOBS_ON_A_PAGE: Final = 50
JOBS_SEARCHED_AT_ONCE: Final = 50_000
SEARCH_SECONDS: Final = 0.1
"""How long one request looks for jobs that no index finds. The next request goes on."""
JOBS_WITH_REASONS: Final = 500
REASONS: Final = 8
JOBS_COUNTED: Final = 10_000
"""Of one state in one period of the last hour. The number then means at least that many."""


class Direction(StrEnum):
    """Which way a list is ordered."""

    ASC = "asc"
    DESC = "desc"


STATUS_OF: Final[dict[type[FairlaneError], HTTPStatus]] = {
    InvalidJobError: HTTPStatus.BAD_REQUEST,
    JobNotFoundError: HTTPStatus.NOT_FOUND,
    ScheduleNotFoundError: HTTPStatus.NOT_FOUND,
    ScheduleConflictError: HTTPStatus.CONFLICT,
    StaleJobError: HTTPStatus.CONFLICT,
    InvalidTransitionError: HTTPStatus.CONFLICT,
}
"""Errors whose own message tells the user what to do."""
REFUSALS: Final[dict[type[FairlaneError], str]] = {
    JobNotFoundError: "They are no longer there.",
    StaleJobError: "They changed after the list was loaded.",
    InvalidTransitionError: "Their state does not allow it.",
}
"""Why some of many jobs were left as they are."""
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
    limit = call.query.number("limit") or JOBS_ON_A_PAGE
    jobs, more = await _wanted_jobs(call, limit)
    return {"jobs": await _shown_jobs(call, jobs), "next_before": more}


async def show_page(call: Call) -> Document:
    """Send one numbered page of the list, in the order that the user chose."""
    whose, query = call.query.whose(), call.query
    await call.access.require(Action.VIEW, whose)
    error = query.text("error")
    page = await call.client.page(
        query.number("page") or 1,
        tenant=whose.tenant,
        owner=query.owner(),
        states=query.members("state", JobState),
        kind=query.text("kind"),
        error=error,
        error_code=query.text("error_code"),
        job_id=query.text("id"),
        since=query.moment("since"),
        until=query.moment("until"),
        sort=query.member("sort", JobSort.SUBMITTED),
        descending=query.member("order", Direction.DESC) is Direction.DESC,
        limit=query.number("limit") or JOBS_ON_A_PAGE,
    )
    jobs = list(page.jobs)
    total, more = page.total, page.more
    if error is not None:
        shown = [job for job in jobs if await _shown_error_starts(call, job, error)]
        if len(shown) != len(jobs) or await call.access.user(Action.VIEW_DATA, whose) is None:
            total, more = await _count_shown_errors(call, error)
        jobs = shown
    return {
        "jobs": await _shown_jobs(call, jobs),
        "total": total,
        "more": more,
        "searched_to": page.searched_to and page.searched_to.isoformat(),
    }


async def show_reasons(call: Call) -> Document:
    """Put the newest jobs of a list together by the reason why they failed."""
    jobs, more = await _wanted_jobs(call, JOBS_WITH_REASONS)
    visible = [await _job_as_shown(call, job) for job in jobs]
    found = [
        {**asdict(reason), "newest_at": reason.newest_at.isoformat()} for reason in reasons(visible)
    ]
    return {"reasons": found[:REASONS], "looked_at": len(jobs), "more": more is not None}


async def show_activity(call: Call) -> Document:
    whose, stop_at = call.query.whose(), call.query.number("stop_at")
    await call.access.require(Action.VIEW, whose)
    periods = await call.client.activity(
        tenant=whose.tenant, owner=call.query.owner(), stop_at=stop_at or JOBS_COUNTED
    )
    return {
        "periods": [{**asdict(each), "starts_at": each.starts_at.isoformat()} for each in periods]
    }


async def count_jobs(call: Call) -> Document:
    whose, stop_at = call.query.whose(), call.query.number("stop_at")
    await call.access.require(Action.VIEW, whose)
    return {
        "counts": await call.client.counts(
            tenant=whose.tenant,
            owner=call.query.owner(),
            since=call.query.moment("since"),
            until=call.query.moment("until"),
            stop_at=stop_at,
        )
    }


async def show_job(call: Call) -> Document:
    """Describe a job without its data, and say why it waits and what the user may do with it."""
    job = await _visible_job(call)
    tenant = job.submission.tenant
    history = await call.client.history(job.id, tenant=tenant)
    texts = await _shows_texts(call, job)
    return {
        "job": job_document(job, texts=texts),
        "history": [history_document(entry, texts=texts) for entry in history],
        "explanation": await _explanation(call, job),
        "actions": await call.access.allowed(JOB_ACTIONS, Whose.stored(job.submission)),
    }


async def show_data(call: Call) -> Document:
    """Send what a job was given, what it returned and what its errors said. No other does."""
    job = await _visible_job(call)
    await call.access.require(Action.VIEW_DATA, Whose.stored(job.submission))
    return data_document(job, await call.client.history(job.id, tenant=job.submission.tenant))


async def retry_job(call: Call) -> Document:
    reason, generation = call.body.text("reason"), call.body.number("generation")
    job = await _visible_job(call)
    user = await call.access.require(Action.RETRY, Whose.stored(job.submission))
    _require_unchanged(job, generation)
    retried = await call.client.retry(job, actor=user, reason=reason)
    return {"job": await _shown_job(call, retried)}


async def retry_jobs(call: Call) -> Document:
    """Retry each job that is still as it was listed, and say how each one ended."""
    reason = call.body.text("reason")

    async def retry(chosen: ChosenJob) -> Job:
        job = await _readable_job(call, chosen.id, chosen.tenant)
        user = await call.access.require(Action.RETRY, Whose.stored(job.submission))
        _require_unchanged(job, chosen.generation)
        return await call.client.retry(job, actor=user, reason=reason)

    return await _each(call.body.jobs(), retry)


async def cancel_jobs(call: Call) -> Document:
    """Cancel each job, and say how each one ended."""
    reason = call.body.text("reason")

    async def cancel(chosen: ChosenJob) -> Job:
        job = await _readable_job(call, chosen.id, chosen.tenant)
        user = await call.access.require(Action.CANCEL, Whose.stored(job.submission))
        return await call.client.cancel(job.id, tenant=chosen.tenant, actor=user, reason=reason)

    return await _each(call.body.jobs(), cancel)


async def _each(
    chosen: Sequence[ChosenJob], change: Callable[[ChosenJob], Awaitable[Job]]
) -> Document:
    """Change one job after the other. One that is refused does not keep the others from it.

    When the database fails half way, the answer has the jobs up to there, so that the caller can go
    on with the next one.
    """
    ended: list[Document] = []
    for each in chosen:
        state, error = None, None
        try:
            state = (await change(each)).state.value
        except RequestError as exc:
            error = str(exc)
        except tuple(REFUSALS) as exc:
            error = next(text for kind, text in REFUSALS.items() if isinstance(exc, kind))
        except StoreError:
            if not ended:
                raise
            logger.exception("Only %d of %d chosen jobs were changed", len(ended), len(chosen))
            break
        ended.append({"id": each.id, "state": state, "error": error})
    return {"jobs": ended}


async def cancel_job(call: Call) -> Document:
    reason = call.body.text("reason")
    job = await _visible_job(call)
    user = await call.access.require(Action.CANCEL, Whose.stored(job.submission))
    cancelled = await call.client.cancel(
        job.id, tenant=job.submission.tenant, actor=user, reason=reason
    )
    return {"job": await _shown_job(call, cancelled)}


async def run_job_now(call: Call) -> Document:
    """Run a delayed job now, or say why there was nothing to do."""
    reason = call.body.text("reason")
    job = await _visible_job(call)
    user = await call.access.require(Action.RUN_NOW, Whose.stored(job.submission))
    answer = await call.client.run_now(
        job.id, tenant=job.submission.tenant, actor=user, reason=reason
    )
    return {
        "job": await _shown_job(call, answer.job),
        "changed": answer.changed,
        "summary": answer.summary,
    }


async def resolve_job(call: Call) -> Document:
    reason, generation = call.body.text("reason"), call.body.number("generation")
    outcome = call.body.member("outcome", Resolution)
    job = await _visible_job(call)
    user = await call.access.require(Action.RESOLVE, Whose.stored(job.submission))
    _require_unchanged(job, generation)
    resolved = await call.client.resolve(job, outcome, actor=user, reason=reason)
    return {"job": await _shown_job(call, resolved)}


async def list_schedules(call: Call) -> Document:
    whose = call.query.whose()
    await call.access.require(Action.VIEW, whose)
    stored = await _schedules(call, whose, owner=call.query.owner())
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


async def preview_schedule(call: Call) -> Document:
    """Show the coming runs of a rule before it is saved."""
    await _visible_schedule(call)
    times = _times(call.query.required("rule"), call.query.required("zone"))
    runs = preview(times, datetime.now(UTC), RUNS_PREVIEWED)
    return {"runs": [run.isoformat() for run in runs]}


async def change_schedule(call: Call) -> Document:
    name, tenant, user = await _changeable_schedule(call, Action.CHANGE_SCHEDULE)
    times = _times(call.body.required("rule"), call.body.required("zone"))
    changed = await call.client.change_schedule(
        name, tenant=tenant, rule=times.rule, zone=times.zone
    )
    _audit_schedule(f"change to {times.rule} {times.zone}", name, tenant, user)
    return {"schedule": schedule_document(changed)}


async def restore_schedule(call: Call) -> Document:
    name, tenant, user = await _changeable_schedule(call, Action.CHANGE_SCHEDULE)
    restored = await call.client.restore_schedule(name, tenant=tenant)
    _audit_schedule("restore", name, tenant, user)
    return {"schedule": schedule_document(restored)}


async def add_schedule(call: Call) -> Document:
    """Add times for the job of the schedule in the address, under the name in the body."""
    copy_of, tenant, user = await _changeable_schedule(call, Action.ADD_SCHEDULE)
    times, name = (
        _times(call.body.required("rule"), call.body.required("zone")),
        call.body.required("name"),
    )
    added = await call.client.add_schedule(
        name, copy_of=copy_of, tenant=tenant, rule=times.rule, zone=times.zone
    )
    _audit_schedule(f"add {times.rule} {times.zone}", name, tenant, user)
    return {"schedule": schedule_document(added)}


async def run_schedule(call: Call) -> Document:
    name, tenant, user = await _changeable_schedule(call, Action.RUN_SCHEDULE)
    submitted = await call.client.run_schedule(
        name, tenant=tenant, actor=user, reason=call.body.text("reason")
    )
    _audit_schedule("run", name, tenant, user)
    return {"job_id": submitted.job_id}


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


async def _wanted_jobs(call: Call, limit: int) -> tuple[Sequence[Job], int | None]:
    """Read the newest jobs that fit the filters, and where to go on.

    No index finds a kind, an error or its code. The queue is searched in steps, so that a
    rare one among millions of jobs neither keeps the user waiting nor the database busy for long.
    """
    whose, before = call.query.whose(), call.query.number("before")
    texts = ("kind", "error", "error_code", "id")
    kind, error, error_code, job_id = (call.query.text(name) for name in texts)
    since, until = call.query.moment("since"), call.query.moment("until")
    search = partial(
        call.client.jobs,
        tenant=whose.tenant,
        owner=call.query.owner(),
        states=call.query.members("state", JobState),
        kind=kind,
        error=error,
        error_code=error_code,
        job_id=job_id,
        since=since,
        until=until,
    )
    await call.access.require(Action.VIEW, whose)
    if job_id is not None or (kind is None and error is None and error_code is None):
        jobs = await search(before=before, limit=limit)
        return jobs, jobs[-1].sequence if len(jobs) == limit else None
    first, end = await call.client.store.span(since, until, tenant=whose.tenant)
    before = end if before is None else min(before, end)
    ends_at = time.monotonic() + SEARCH_SECONDS
    found: list[Job] = []
    while before - 1 > first:
        after = max(first, before - 1 - JOBS_SEARCHED_AT_ONCE)
        batch = await search(before=before, after=after, limit=limit - len(found))
        if error is not None:
            batch = [job for job in batch if await _shown_error_starts(call, job, error)]
        found += batch
        if len(found) == limit:
            return found, found[-1].sequence
        before = after + 1
        if time.monotonic() >= ends_at:
            break
    return found, before if before - 1 > first else None


async def _shows_texts(call: Call, job: Job) -> bool:
    """Whether this user may see the texts a handler wrote on this job."""
    return await call.access.user(Action.VIEW_DATA, Whose.stored(job.submission)) is not None


async def _shown_job(call: Call, job: Job) -> Document:
    return job_document(job, texts=await _shows_texts(call, job))


async def _shown_jobs(call: Call, jobs: Sequence[Job]) -> list[Document]:
    return [await _shown_job(call, job) for job in jobs]


async def _job_as_shown(call: Call, job: Job) -> Job:
    """The job with the error a reader may see, so that reasons group by that text."""
    error = shown_error(job.outcome.error, texts=await _shows_texts(call, job))
    if error == job.outcome.error:
        return job
    return replace(job, outcome=replace(job.outcome, error=error))


async def _shown_error_starts(call: Call, job: Job, wanted: str) -> bool:
    error = shown_error(job.outcome.error, texts=await _shows_texts(call, job))
    return error is not None and error.startswith(wanted)


async def _count_shown_errors(call: Call, error: str) -> tuple[int, bool]:
    """Count the jobs whose visible error starts with this text, up to the list's limit."""
    whose, query = call.query.whose(), call.query
    counted = 0
    before: int | None = None
    while counted <= JOBS_ORDERED:
        wanted = min(LARGEST_PAGE, JOBS_ORDERED + 1 - counted)
        batch = await call.client.jobs(
            tenant=whose.tenant,
            owner=query.owner(),
            states=query.members("state", JobState),
            kind=query.text("kind"),
            error=error,
            error_code=query.text("error_code"),
            job_id=query.text("id"),
            since=query.moment("since"),
            until=query.moment("until"),
            before=before,
            limit=wanted,
        )
        if not batch:
            break
        for job in batch:
            if await _shown_error_starts(call, job, error):
                counted += 1
                if counted > JOBS_ORDERED:
                    return JOBS_ORDERED, True
        before = batch[-1].sequence
        if len(batch) < wanted:
            break
    return counted, False


async def _visible_job(call: Call) -> Job:
    return await _readable_job(call, call.query.required("id"), call.query.tenant())


async def _readable_job(call: Call, job_id: str, tenant: str | None) -> Job:
    """Read the job and let the guard judge its stored tenant and owner.

    Somebody who may not see all work of the tenant gets the same answer for a job that does not
    exist as for one that belongs to somebody else.
    """
    job = await call.client.get(job_id, tenant=tenant)
    whose = Whose(tenant, ALL) if job is None else Whose.stored(job.submission)
    await call.access.require(Action.VIEW, whose, refusal=NOT_VISIBLE)
    if job is None:
        raise JobNotFoundError(job_id, tenant=tenant)
    return job


async def _schedules(
    call: Call, whose: Whose, *, owner: str | None = None
) -> Sequence[StoredSchedule]:
    """Read schedules. When this server cannot read one, tell a user who may see all of them."""
    try:
        return await call.client.schedules(tenant=whose.tenant, owner=owner)
    except ConfigurationError as exc:
        logger.exception("The schedules cannot be read")
        await call.access.require(Action.VIEW, whose, refusal=NOT_VISIBLE)
        raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE, str(exc)) from exc


async def _visible_schedule(call: Call) -> StoredSchedule:
    """Read a schedule under the same rule as a job."""
    name, tenant = call.query.required("name"), call.query.tenant()
    listed = await _schedules(call, Whose(tenant, ALL))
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


def _times(rule: str, zone: str) -> Recurrence:
    try:
        return Recurrence.parse(rule, zone)
    except ConfigurationError as exc:
        raise RequestError(HTTPStatus.BAD_REQUEST, str(exc)) from exc


def _audit_schedule(what: str, name: str, tenant: str | None, user: str) -> None:
    audit_logger.info("%s by %s: schedule %s %s", what, user, name, whose_work(tenant))


async def _explanation(call: Call, job: Job) -> Document | None:
    """Say why a job waits. An earlier job is named only to somebody who may see that one too."""
    if job.state in SETTLED or (job.state is JobState.RUNNING and job.worker_lost_at is None):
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
_TIME: Final = ("since", "until")
_FILTERS: Final = (*_WHOSE, *_TIME, "state", "kind", "error", "error_code", "id")
_JOB: Final = ("id", "tenant")
_SCHEDULE: Final = ("name", "tenant")
_RULE: Final = ("rule", "zone")
_CLEANUP: Final = ("tenant", "all_tenants")
_AGES: Final = tuple(field.name for field in fields(Retention))

ROUTES: Final[Mapping[str, Mapping[str, Route]]] = {
    "/api/actions": {HTTPMethod.GET: Route(show_actions, _WHOSE)},
    "/api/changes": {HTTPMethod.GET: Route(follow_changes, _WHOSE)},
    "/api/jobs": {HTTPMethod.GET: Route(list_jobs, (*_FILTERS, "before", "limit"))},
    "/api/jobs/page": {
        HTTPMethod.GET: Route(show_page, (*_FILTERS, "sort", "order", "page", "limit"))
    },
    "/api/jobs/retry": {HTTPMethod.POST: Route(retry_jobs, (), ("jobs", "reason"))},
    "/api/jobs/cancel": {HTTPMethod.POST: Route(cancel_jobs, (), ("jobs", "reason"))},
    "/api/reasons": {HTTPMethod.GET: Route(show_reasons, _FILTERS)},
    "/api/activity": {HTTPMethod.GET: Route(show_activity, (*_WHOSE, "stop_at"))},
    "/api/counts": {HTTPMethod.GET: Route(count_jobs, (*_WHOSE, *_TIME, "stop_at"))},
    "/api/job": {HTTPMethod.GET: Route(show_job, _JOB)},
    "/api/job/data": {HTTPMethod.GET: Route(show_data, _JOB)},
    "/api/job/retry": {HTTPMethod.POST: Route(retry_job, _JOB, ("generation", "reason"))},
    "/api/job/run-now": {HTTPMethod.POST: Route(run_job_now, _JOB, ("reason",))},
    "/api/job/cancel": {HTTPMethod.POST: Route(cancel_job, _JOB, ("reason",))},
    "/api/job/resolve": {
        HTTPMethod.POST: Route(resolve_job, _JOB, ("generation", "outcome", "reason"))
    },
    "/api/schedules": {HTTPMethod.GET: Route(list_schedules, _WHOSE)},
    "/api/schedule": {
        HTTPMethod.GET: Route(show_schedule, _SCHEDULE),
        HTTPMethod.DELETE: Route(delete_schedule, _SCHEDULE),
    },
    "/api/schedule/preview": {HTTPMethod.GET: Route(preview_schedule, (*_SCHEDULE, *_RULE))},
    "/api/schedule/change": {HTTPMethod.POST: Route(change_schedule, _SCHEDULE, _RULE)},
    "/api/schedule/restore": {HTTPMethod.POST: Route(restore_schedule, _SCHEDULE)},
    "/api/schedule/add": {HTTPMethod.POST: Route(add_schedule, _SCHEDULE, ("name", *_RULE))},
    "/api/schedule/run": {HTTPMethod.POST: Route(run_schedule, _SCHEDULE, ("reason",))},
    "/api/schedule/pause": {HTTPMethod.POST: Route(pause_schedule, _SCHEDULE)},
    "/api/schedule/resume": {HTTPMethod.POST: Route(resume_schedule, _SCHEDULE)},
    "/api/workers": {HTTPMethod.GET: Route(list_workers)},
    "/api/clean-up": {HTTPMethod.POST: Route(clean_up, _CLEANUP, _AGES)},
    "/api/clean-up/preview": {HTTPMethod.POST: Route(preview_cleanup, _CLEANUP, _AGES)},
}
"""Every address and method. Names travel as fields, because a schedule's may hold a slash."""
