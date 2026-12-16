"""Runs one attempt and turns whatever happens into a settlement."""

import asyncio
import logging
from typing import Any, cast

from fairlane import _jitter
from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import Job, JobState
from fairlane.domain.jobs.ports import Settlement
from fairlane.domain.jobs.registration import AsyncHandler, JobDefinition
from fairlane.errors import (
    AttemptTimeoutError,
    ConfigurationError,
    InvalidJobError,
    JobFailedError,
    OperationResultError,
    UncertainOutcomeError,
)

logger = logging.getLogger("fairlane.worker")

PERMANENT = (ConfigurationError, InvalidJobError, OperationResultError)
"""Errors in the job or its handler that another attempt would only repeat."""


async def run_attempt(
    job: Job, definition: JobDefinition[Any, Any], context: JobContext, *, max_result_bytes: int
) -> Settlement:
    """Decode the payload, run the handler and encode its result."""
    handler = cast("AsyncHandler[Any, Any]", definition.handler)
    try:
        payload = definition.payloads.decode(job.submission.payload)
        value = await _limited(handler(context, payload), definition.options.timeout_seconds)
        result = definition.results.encode(value, max_bytes=max_result_bytes)
    except Exception as exc:
        logger.exception(
            "Job %s of kind %s failed on attempt %d", job.id, job.submission.kind, job.attempts
        )
        return settlement_for_error(job, definition, exc, effect=context.unconfirmed_effect)
    return Settlement(state=JobState.SUCCEEDED, result=result)


def settlement_for_error(
    job: Job, definition: JobDefinition[Any, Any], error: Exception, *, effect: str | None
) -> Settlement:
    """Choose between an operator, another attempt and giving up."""
    note = safe_error(error)
    if effect is not None or isinstance(error, UncertainOutcomeError):
        return unconfirmed(effect, note)
    final = isinstance(error, PERMANENT) or job.attempts >= job.attempt_limit
    if final or (isinstance(error, JobFailedError) and not error.retry):
        return Settlement(state=JobState.FAILED, error=note)
    wait = error.retry_after_seconds if isinstance(error, JobFailedError) else None
    if wait is None:
        wait = definition.options.retry.delay(job.attempts, spread=_jitter.between(0, 1))
    return Settlement(state=JobState.RETRYING, error=note, retry_after_seconds=wait)


def unconfirmed(effect: str | None, note: str) -> Settlement:
    """Hand the job to an operator, naming the step whose effect is unknown."""
    step = f" during step {effect!r}" if effect is not None else ""
    return Settlement(state=JobState.UNCERTAIN, error=f"Outcome unknown{step}. {note}")


def safe_error(error: BaseException) -> str:
    """Describe an error without repeating text that may hold private data."""
    name = type(error).__name__
    safe = isinstance(error, JobFailedError | AttemptTimeoutError | UncertainOutcomeError)
    return f"{name}: {error}" if safe else name


async def _limited(attempt: Any, seconds: float | None) -> Any:
    """Await a handler, telling its own timeouts apart from the attempt's limit."""
    limit = asyncio.timeout(seconds)
    try:
        async with limit:
            return await attempt
    except TimeoutError as exc:
        if seconds is not None and limit.expired():
            raise AttemptTimeoutError(seconds) from exc
        raise
