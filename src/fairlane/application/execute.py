"""Runs one attempt and turns whatever happens into a settlement."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import replace
from functools import partial
from typing import Any, Final, Protocol

from fairlane import _jitter
from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import ErrorCode, Job, JobState
from fairlane.domain.jobs.failures import Failure, describe
from fairlane.domain.jobs.ports import Settlement
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import AttemptTimeoutError, JobFailedError, UncertainOutcomeError

logger = logging.getLogger("fairlane.worker")

_VERDICTS: Final = (JobFailedError, UncertainOutcomeError)
"""Errors with which a handler says what becomes of its job, also while it is being stopped."""

LONGEST_START_SECONDS: Final = 60.0
"""How long a child process may take to start before the time limit of its job counts anyway."""


class Executor(Protocol):
    """Runs handlers of one profile and returns their encoded results."""

    async def run(
        self,
        job: Job,
        definition: JobDefinition[Any, Any],
        context: JobContext,
        *,
        begun: Callable[[], None],
        child_used: Callable[[float, int], None] | None = None,
    ) -> str:
        """Run the handler, and call ``begun`` first, once nothing else has to start for it.

        ``child_used`` is called with the child's CPU seconds and memory peak when a child ran
        the job. Cancelling it returns only after the handler has stopped.
        """
        ...

    async def close(self) -> None: ...


async def run_attempt(
    executor: Executor,
    job: Job,
    definition: JobDefinition[Any, Any],
    context: JobContext,
    *,
    is_stopped: Callable[[], bool],
    keep_message: bool = False,
    child_used: Callable[[float, int], None] | None = None,
) -> Settlement:
    """Run a handler within its time limit and decide what its ending means.

    ``is_stopped`` tells whether the worker stops this attempt, which then raises
    ``CancelledError``. The task cannot tell: a task group that fails cancels it too, and Python
    3.12 leaves it like that. With ``keep_message`` the text of an error is part of the settlement.
    """
    try:
        attempt = partial(executor.run, job, definition, context, child_used=child_used)
        result = await _limited(attempt, definition.options.timeout_seconds)
    except (KeyboardInterrupt, GeneratorExit):
        raise  # Python itself ends the worker or the attempt.
    except BaseException as exc:
        # Also what is no Exception, as a library in another language raises when it crashes.
        if is_stopped() and not isinstance(exc, _VERDICTS):
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.exception("Job %s failed to clean up when it was stopped.", job.id)
            raise asyncio.CancelledError from exc
        logger.exception(
            "Job %s of kind %s failed on attempt %d", job.id, job.submission.kind, job.attempts
        )
        failure = describe(exc)
        settlement = _settlement_for_failure(
            job, definition, failure, effect=context.unconfirmed_effect
        )
        return replace(settlement, message=failure.message) if keep_message else settlement
    return Settlement(state=JobState.SUCCEEDED, result=result)


def unconfirmed(effect: str | None, note: str) -> Settlement:
    """Hand the job to an operator, naming the step whose effect is unknown."""
    step = f" during step {effect!r}" if effect is not None else ""
    return Settlement(
        state=JobState.UNCERTAIN,
        error=f"Outcome unknown{step}. {note}",
        error_code=ErrorCode.UNKNOWN_OUTCOME.value,
    )


def _settlement_for_failure(
    job: Job, definition: JobDefinition[Any, Any], failure: Failure, *, effect: str | None
) -> Settlement:
    """Choose between an operator, another attempt and giving up."""
    if effect is not None or failure.uncertain:
        return unconfirmed(effect, failure.note)
    if failure.final or job.attempts >= job.attempt_limit:
        return Settlement(state=JobState.FAILED, error=failure.note, error_code=failure.code)
    wait = failure.retry_after_seconds
    if wait is None:
        wait = definition.options.retry.delay(job.attempts, spread=_jitter.between(0, 1))
    return Settlement(
        state=JobState.RETRYING,
        error=failure.note,
        error_code=failure.code,
        retry_after_seconds=wait,
    )


async def _limited(attempt: Callable[..., Awaitable[str]], seconds: float | None) -> str:
    """Await a handler, telling its own timeouts apart from the attempt's limit.

    The limit counts from the moment the handler begins. A child process that imports a large
    application would otherwise use it up before the work starts, in every attempt.
    """
    allowed = None if seconds is None else LONGEST_START_SECONDS + seconds
    limit = asyncio.timeout(allowed)

    def begun() -> None:
        nonlocal allowed
        if seconds is not None:
            allowed = seconds
            limit.reschedule(asyncio.get_running_loop().time() + seconds)

    try:
        async with limit:
            return await attempt(begun=begun)
    except _VERDICTS:
        raise
    except (Exception, asyncio.CancelledError) as exc:
        # Also an error in cleaning up, which hides why the handler had to.
        if allowed is not None and limit.expired():
            raise AttemptTimeoutError(allowed) from exc
        raise
