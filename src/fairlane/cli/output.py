"""Turns results into stable JSON documents and short text."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import datetime
from typing import Any

from fairlane.domain.jobs.entities import HistoryEntry, Job
from fairlane.domain.schedules.entities import StoredSchedule
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.workers import StoredWorker

type Document = Mapping[str, Any]


def job_document(job: Job, *, content: bool = False) -> Document:
    """Describe a job. Its payload and result are private and appear only on request."""
    submission = job.submission
    document: dict[str, Any] = {
        "id": job.id,
        "sequence": job.sequence,
        "tenant": submission.tenant,
        "owner": submission.owner,
        "kind": submission.kind,
        "payload_version": submission.payload_version,
        "state": job.state.value,
        "lane": submission.lane.value,
        "priority": submission.priority,
        "attempts": job.attempts,
        "attempt_limit": job.attempt_limit,
        "generation": job.generation,
        "worker": job.lease.owner if job.lease else None,
        "cancel_requested": job.cancel_requested,
        "ordering_key": submission.ordering_key,
        "idempotency_key": submission.idempotency_key,
        "correlation_id": submission.correlation_id,
        "created_at": _time(job.created_at),
        "due_at": _time(job.due_at),
        "started_at": _time(job.started_at),
        "finished_at": _time(job.finished_at),
        "progress": None if job.progress is None else asdict(job.progress),
        "error": job.outcome.error,
    }
    if content:
        document["payload"] = json.loads(submission.payload)
        document["result"] = json.loads(job.outcome.result or "null")
    return document


def history_document(entry: HistoryEntry) -> Document:
    return {
        "at": _time(entry.at),
        "event": entry.event.value,
        "attempt": entry.attempt,
        "generation": entry.generation,
        "actor": entry.actor,
        "note": entry.note,
        "started_at": _time(entry.started_at),
    }


def schedule_document(stored: StoredSchedule) -> Document:
    schedule = stored.schedule
    return {
        "name": schedule.name,
        "tenant": schedule.submission.tenant,
        "owner": schedule.submission.owner,
        "kind": schedule.submission.kind,
        "rule": schedule.recurrence.rule,
        "zone": schedule.recurrence.zone,
        "missed": schedule.missed.value,
        "paused": schedule.paused,
        "next_run_at": _time(stored.next_run_at),
    }


def worker_document(worker: StoredWorker) -> Document:
    report = worker.report
    return {
        "name": report.name,
        "role": report.role,
        "lanes": [lane.value for lane in report.guarantees],
        "health": worker.health.value,
        "running": report.running,
        "used": asdict(report.total_used),
        "usable": asdict(report.usable),
        "started_at": _time(worker.started_at),
        "seen_at": _time(worker.seen_at),
    }


def as_json(value: object) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False)


def details(document: Document) -> str:
    """One line per field that has a value."""
    shown = {name: value for name, value in document.items() if value not in (None, "", [])}
    width = max(map(len, shown), default=0)
    return "\n".join(f"{name:<{width}}  {_text(value)}" for name, value in shown.items())


def table(documents: Sequence[Document], columns: Sequence[str]) -> str:
    """Aligned columns under their names, or a plain sentence when there is nothing."""
    if not documents:
        return "Nothing found."
    rows = [list(columns), *([_text(doc[name]) for name in columns] for doc in documents)]
    widths = [max(len(row[index]) for row in rows) for index in range(len(columns))]
    return "\n".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in rows
    )


def load_text(used: Resources, usable: Resources) -> str:
    return ", ".join(
        f"{used.amount(d)}/{usable.amount(d)} {d.value}" for d in Dimension if usable.amount(d)
    )


def _text(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, list):
        return ",".join(map(str, value))
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def _time(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()
