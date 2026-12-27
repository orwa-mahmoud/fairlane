"""Describes jobs, schedules and workers as JSON documents, the same everywhere they are shown."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import datetime
from typing import Any, Final

from fairlane.domain.bridges.events import StoredEvent
from fairlane.domain.bridges.refusals import RefusedMessage
from fairlane.domain.jobs.entities import HistoryEntry, Job, JobEvent
from fairlane.domain.schedules.entities import StoredSchedule
from fairlane.domain.scheduling.capacity import Capacity
from fairlane.domain.scheduling.explain import Explanation
from fairlane.domain.scheduling.queue_limit import limit_text
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import oldest_wait
from fairlane.domain.scheduling.sizing import CapacityReport
from fairlane.domain.workers import StoredWorker
from fairlane.sdk.capacity import plain

type Document = Mapping[str, Any]

_ENDED_ATTEMPT: Final = frozenset(
    {JobEvent.RETRYING, JobEvent.FAILED, JobEvent.UNCERTAIN, JobEvent.RELEASED}
)
"""History events whose note is the error of the attempt, which a handler may have written."""


def job_document(job: Job, *, texts: bool = True) -> Document:
    """Describe a job. ``data_document`` holds what can be private.

    ``texts`` is false when the reader may see the job and not its data. The percent, the type of
    the error and its code stay. The text of the progress and of the error is left out, and the
    document says that they are hidden.
    """
    submission = job.submission
    document: dict[str, Any] = {
        "id": job.id,
        "sequence": job.sequence,
        "tenant": submission.tenant,
        "owner": submission.owner,
        "kind": submission.kind,
        "payload_version": submission.payload_version,
        "state": job.state.value,
        "lane": submission.lane,
        "priority": submission.priority,
        "attempts": job.attempts,
        "attempt_limit": job.attempt_limit,
        "generation": job.generation,
        "worker": job.lease.owner if job.lease else None,
        "worker_lost_at": _time(job.worker_lost_at),
        "cancel_requested": job.cancel_requested,
        "ordering_key": submission.ordering_key,
        "idempotency_key": submission.idempotency_key,
        "correlation_id": submission.correlation_id,
        "created_at": _time(job.created_at),
        "due_at": _time(job.due_at),
        "started_at": _time(job.started_at),
        "finished_at": _time(job.finished_at),
        "progress": _progress(job, texts=texts),
        "error": shown_error(job.outcome.error, texts=texts),
        "error_code": job.outcome.error_code,
    }
    if not texts and _has_text(job.outcome.error):
        document["error_hidden"] = True
    return document


def shown_error(error: str | None, *, texts: bool) -> str | None:
    """Return the error as a reader may see it: the whole text, or only its type."""
    if error is None or texts or not _has_text(error):
        return error
    return error.partition(":")[0]


def _progress(job: Job, *, texts: bool) -> dict[str, Any] | None:
    if job.progress is None:
        return None
    document = asdict(job.progress)
    if texts or not document["text"]:
        return document
    return {"percent": document["percent"], "text": None, "text_hidden": True}


def _has_text(error: str | None) -> bool:
    """Whether a stored error holds a message after its type."""
    return error is not None and bool(error.partition(":")[2])


def data_document(job: Job, history: Sequence[HistoryEntry]) -> Document:
    """What a job was given, what it returned and what its errors said. All can be private."""
    return {
        "payload": json.loads(job.submission.payload),
        "result": json.loads(job.outcome.result or "null"),
        "error_messages": [
            {"attempt": entry.attempt, "at": _time(entry.at), "message": entry.message}
            for entry in history
            if entry.message is not None
        ],
    }


def explanation_document(explanation: Explanation) -> Document:
    return {
        "state": explanation.state.value,
        "reason": explanation.reason.value if explanation.reason else None,
        "summary": explanation.summary,
        "short_of": [dimension.value for dimension in explanation.short_of],
        "starts_after": _time(explanation.starts_after),
        "blocked_by": explanation.blocked_by,
    }


def history_document(entry: HistoryEntry, *, texts: bool = True) -> Document:
    """Describe an entry without the message of its error, which ``data_document`` holds."""
    note = entry.note
    hidden = False
    if not texts and entry.event in _ENDED_ATTEMPT and _has_text(note):
        note = shown_error(note, texts=False)
        hidden = True
    document: dict[str, Any] = {
        "at": _time(entry.at),
        "event": entry.event.value,
        "attempt": entry.attempt,
        "generation": entry.generation,
        "actor": entry.actor,
        "note": note,
        "started_at": _time(entry.started_at),
    }
    if hidden:
        document["note_hidden"] = True
    return document


def schedule_document(stored: StoredSchedule) -> Document:
    schedule, app = stored.schedule, stored.app_recurrence
    return {
        "name": schedule.name,
        "tenant": schedule.submission.tenant,
        "owner": schedule.submission.owner,
        "kind": schedule.submission.kind,
        "rule": schedule.recurrence.rule,
        "zone": schedule.recurrence.zone,
        "app_rule": app and app.rule,
        "app_zone": app and app.zone,
        "copy_of": stored.copy_of,
        "missed": schedule.missed.value,
        "paused": schedule.paused,
        "next_run_at": _time(stored.next_run_at),
    }


def capacity_document(report: CapacityReport) -> Document:
    """Describe a capacity report. Observed times and reserved amounts stay apart."""
    demand = report.demand
    oldest = oldest_wait(demand.waiting)
    wait = (
        None
        if oldest is None
        else max(0.0, (demand.window_ends_at - oldest.oldest_due_at).total_seconds())
    )
    document: dict[str, Any] = plain(asdict(demand))
    document["attempts"] = demand.attempts
    document["waiting"] = demand.waiting_jobs
    document["workers"] = [
        {**plain(asdict(worker)), "left": plain(asdict(worker.left))} for worker in report.workers
    ]
    document["oldest_wait_seconds"] = wait
    document["oldest_wait_lane"] = None if oldest is None else oldest.lane
    document["oldest_wait_kind"] = None if oldest is None else oldest.kind
    document["bottleneck"] = limit_text(report.limit)
    document["limit"] = {
        "reason": report.limit.reason.value,
        "worker": report.limit.worker,
        "kind": report.limit.kind,
        "lane": report.limit.lane,
    }
    document["suggestion"] = plain(asdict(report.suggestion))
    document["asked"] = plain(asdict(report.asked))
    return document


def worker_document(worker: StoredWorker) -> Document:
    """Describe a worker. Amounts hold only what its mode counts: jobs, or CPU and memory."""
    report, capacity = worker.report, worker.report.capacity
    return {
        "name": report.name,
        "mode": capacity.mode.value,
        "health": worker.health.value,
        "running": report.running,
        "used": _amounts(report.total_used, capacity),
        "usable": _amounts(capacity.total, capacity),
        "lanes": [
            {
                "name": lane,
                "used": _amounts(report.used.get(lane, Resources()), capacity),
                "kept": _amounts(capacity.lanes[lane].kept, capacity),
                "most": _most(capacity.lanes[lane].most, capacity),
            }
            for lane in capacity.served
        ],
        "compute": {
            "used": _amounts(report.used_by_compute, capacity),
            "most": _most(capacity.compute_most, capacity),
        },
        "memory_in_use": None
        if report.memory is None
        else asdict(report.memory) | {"paused": report.memory.paused},
        "started_at": _time(worker.started_at),
        "seen_at": _time(worker.seen_at),
    }


def event_document(event: StoredEvent) -> Document:
    return {
        "id": event.id,
        "sequence": event.sequence,
        "tenant": event.tenant,
        "name": event.name,
        "job_id": event.job_id,
        "state": event.state.value,
        "created_at": _time(event.created_at),
        "settled_at": _time(event.settled_at),
        "tries": event.tries,
        "detail": event.detail,
    }


def message_document(message: RefusedMessage, *, content: bool) -> Document:
    """Describe a refused message, with ``content`` also what was in it."""
    document: dict[str, Any] = {
        "id": message.id,
        "sequence": message.sequence,
        "tenant": message.tenant,
        "intake": message.intake,
        "position": message.position,
        "reason": message.reason.value,
        "detail": message.detail,
        "refused_at": _time(message.refused_at),
        "try_again": message.try_again,
        "kept": message.body is not None,
    }
    if content and message.body is not None:
        document["headers"] = dict(message.headers)
        document["body"] = message.body.decode(errors="backslashreplace")
    return document


def _amounts(amount: Resources, capacity: Capacity) -> Document:
    return {dimension.value: amount.amount(dimension) for dimension in capacity.counted}


def _most(amount: Resources | None, capacity: Capacity) -> Document | None:
    return None if amount is None else _amounts(amount, capacity)


def _time(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()
