"""Turns a row of the table of jobs into a job, and a job into what identifies its attempt."""

import json

from fairlane.domain.jobs.entities import (
    Job,
    JobState,
    JobSubmission,
    Lease,
    Outcome,
    Progress,
    Publish,
)
from fairlane.errors import LeaseLostError
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import (
    MissingTablesError,
    Row,
    demand,
    instant,
    tenant_name,
)


def stored_job(row: Row, *, now: int) -> Job:
    """Describe a row as it is at ``now``, a time of the database's clock."""
    try:
        return _job(row, now)
    except KeyError as exc:  # The row is of an older release, without all of its columns.
        raise MissingTablesError from exc


def _job(row: Row, now: int) -> Job:
    submission = JobSubmission(
        tenant=tenant_name(row["tenant"]),
        owner=row["owner"],
        kind=row["kind"],
        payload=row["payload"],
        payload_version=row["payload_version"],
        lane=row["lane"],
        priority=row["priority"],
        demand=demand(row),
        max_attempts=row["max_attempts"],
        due_at=instant(row["scheduled_for"]),
        ordering_key=row["ordering_key"],
        idempotency_key=row["idempotency_key"],
        correlation_id=row["correlation_id"],
        publish=None if row["publish"] is None else Publish(row["publish"]),
    )
    lease = None
    if row["lease_owner"] is not None:
        lease = Lease(
            owner=row["lease_owner"],
            generation=row["generation"],
            expires_at=from_micros(row["lease_expires_at"]),
            expired=row["lease_expires_at"] <= now,
        )
    return Job(
        id=row["id"],
        sequence=row["sequence"],
        submission=submission,
        state=JobState(row["state"]),
        created_at=from_micros(row["created_at"]),
        due_at=from_micros(row["due_at"]),
        attempts=row["attempts"],
        attempt_limit=row["attempt_limit"],
        generation=row["generation"],
        lease=lease,
        cancel_requested=bool(row["cancel_requested"]),
        started_at=instant(row["started_at"]),
        finished_at=instant(row["finished_at"]),
        progress=None if row["progress"] is None else Progress(**json.loads(row["progress"])),
        outcome=Outcome(result=row["result"], error=row["error"], error_code=row["error_code"]),
    )


def fence(job: Job) -> tuple[str, str, int]:
    """Identify one attempt: the job, its owner and the generation of its lease."""
    if job.lease is None:
        raise LeaseLostError(job.id)
    return job.id, job.lease.owner, job.lease.generation
