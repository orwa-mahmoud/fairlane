"""Runs one attempt and turns whatever happens into a settlement."""

import logging
from typing import Any, cast

from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import Job, JobState
from fairlane.domain.jobs.ports import Settlement
from fairlane.domain.jobs.registration import AsyncHandler, JobDefinition
from fairlane.errors import JobFailedError

logger = logging.getLogger("fairlane.worker")


async def run_attempt(
    job: Job, definition: JobDefinition[Any, Any], context: JobContext, *, max_result_bytes: int
) -> Settlement:
    """Decode the payload, run the handler and encode its result."""
    handler = cast("AsyncHandler[Any, Any]", definition.handler)
    try:
        payload = definition.payloads.decode(job.submission.payload)
        value = await handler(context, payload)
        result = definition.results.encode(value, max_bytes=max_result_bytes)
    except Exception as exc:
        logger.exception(
            "Job %s of kind %s failed on attempt %d", job.id, job.submission.kind, job.attempts
        )
        return Settlement(state=JobState.FAILED, error=safe_error(exc))
    return Settlement(state=JobState.SUCCEEDED, result=result)


def safe_error(error: BaseException) -> str:
    """Describe an error without repeating text that may hold private data."""
    name = type(error).__name__
    return f"{name}: {error}" if isinstance(error, JobFailedError) else name
