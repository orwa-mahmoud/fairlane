"""Runs one attempt and turns whatever happens into a settlement."""

import asyncio
import logging
from collections.abc import Awaitable
from typing import Any, Protocol

from fairlane import _jitter
from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import Job, JobState
from fairlane.domain.jobs.failures import describe
from fairlane.domain.jobs.ports import Settlement
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import AttemptTimeoutError

logger = logging.getLogger("fairlane.worker")


class Executor(Protocol):
    """Runs handlers of one profile and returns their encoded results."""

    async def run(self, job: Job, definition: JobDefinition[Any, Any], context: JobContext) -> str:
        """Run the handler. Cancelling it returns only after the handler has stopped."""
        ...

    async def close(self) -> None: ...


async def run_attempt(
    executor: Executor, job: Job, definition: JobDefinition[Any, Any], context: JobContext
) -> Settlement:
    """Run a handler within its time limit and decide what its ending means."""
    try:
        attempt = executor.run(job, definition, context)
        result = await _limited(attempt, definition.options.timeout_seconds)
    except Exception as exc:
        logger.exception(
            "Job %s of kind %s failed on attempt %d", job.id, job.submission.kind, job.attempts
        )
        return _settlement_for_error(job, definition, exc, effect=context.unconfirmed_effect)
    return Settlement(state=JobState.SUCCEEDED, result=result)


def unconfirmed(effect: str | None, note: str) -> Settlement:
    """Hand the job to an operator, naming the step whose effect is unknown."""
    step = f" during step {effect!r}" if effect is not None else ""
    return Settlement(state=JobState.UNCERTAIN, error=f"Outcome unknown{step}. {note}")


def _settlement_for_error(
    job: Job, definition: JobDefinition[Any, Any], error: Exception, *, effect: str | None
) -> Settlement:
    """Choose between an operator, another attempt and giving up."""
    failure = describe(error)
    if effect is not None or failure.uncertain:
        return unconfirmed(effect, failure.note)
    if failure.final or job.attempts >= job.attempt_limit:
        return Settlement(state=JobState.FAILED, error=failure.note)
    wait = failure.retry_after_seconds
    if wait is None:
        wait = definition.options.retry.delay(job.attempts, spread=_jitter.between(0, 1))
    return Settlement(state=JobState.RETRYING, error=failure.note, retry_after_seconds=wait)


async def _limited(attempt: Awaitable[str], seconds: float | None) -> str:
    """Await a handler, telling its own timeouts apart from the attempt's limit."""
    limit = asyncio.timeout(seconds)
    try:
        async with limit:
            return await attempt
    except TimeoutError as exc:
        if seconds is not None and limit.expired():
            raise AttemptTimeoutError(seconds) from exc
        raise
