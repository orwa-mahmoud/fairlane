"""What a running handler knows about its job and may ask of its worker."""

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any, Protocol, cast

from fairlane.domain.jobs.codec import JsonInput
from fairlane.domain.jobs.entities import Job, Progress, validate_name
from fairlane.domain.jobs.operations import Access, Operation, require_plain, require_registered
from fairlane.domain.jobs.ports import Step
from fairlane.errors import (
    ConfigurationError,
    EffectNotAppliedError,
    FairlaneError,
    OperationError,
    OperationResultError,
    UncertainOutcomeError,
)


class WorkerServices(Protocol):
    """The worker's side of a handler's requests."""

    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT: ...

    async def finish[ResultT](
        self,
        job: Job,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT: ...

    def without_cpu(self, job: Job) -> AbstractAsyncContextManager[None]: ...

    async def step(self, job: Job, name: str) -> Step | None: ...

    async def start_step(self, job: Job, name: str) -> None: ...

    async def finish_step(self, job: Job, name: str, result: str) -> None: ...

    async def clear_step(self, job: Job, name: str) -> None: ...

    def report_progress(self, job: Job, progress: Progress) -> None: ...


class JobContext:
    """Identifies the attempt and gives a handler short, bounded access to the database."""

    def __init__(self, job: Job, services: WorkerServices) -> None:
        self.job_id = job.id
        """The job's id."""
        self.tenant = job.submission.tenant
        """The company or workspace the job belongs to, or None."""
        self.owner = job.submission.owner
        """The user the job was started for, or None."""
        self.attempt = job.attempts
        """This attempt's number, counted from 1."""
        self.idempotency_key = job.submission.idempotency_key
        """The key the job was submitted with, or None. A schedule gives one to each run."""
        self.correlation_id = job.submission.correlation_id
        """What the submission passed as ``correlation_id``."""
        self.scheduled_for = job.submission.due_at
        """The due time that was asked for. For a recurring job, the run this job stands for."""
        self._unconfirmed: list[str] = []
        self._step_names_used: set[str] = set()
        self._job = job
        self._services = services

    @property
    def unconfirmed_effect(self) -> str | None:
        """The first unrepeatable step that has started and is not known to have ended."""
        return self._unconfirmed[0] if self._unconfirmed else None

    async def read[**P, ResultT](
        self, operation: Operation[P, ResultT], *arguments: P.args, **keywords: P.kwargs
    ) -> ResultT:
        """Run a read operation. Its connection is back in the pool when this returns."""
        return await self._operate(operation, Access.READ, arguments, keywords)

    async def write[**P, ResultT](
        self, operation: Operation[P, ResultT], *arguments: P.args, **keywords: P.kwargs
    ) -> ResultT:
        """Run a write operation in its own transaction, committed when this returns."""
        return await self._operate(operation, Access.WRITE, arguments, keywords)

    async def finish[**P, ResultT](
        self, operation: Operation[P, ResultT], *arguments: P.args, **keywords: P.kwargs
    ) -> ResultT:
        """Run a write operation and end the job as succeeded, in one transaction.

        Either both are stored or neither is, so the change is never made twice, even if the
        worker dies. What the operation returns becomes the job's result. Make this the last
        thing the handler does: what it returns or raises afterwards changes nothing.
        """
        return await self._operate(operation, Access.WRITE, arguments, keywords, ends=True)

    def progress(self, percent: float | None = None, text: str | None = None) -> None:
        """Say how far the job is: a percent from 0 to 100, a short text, or both.

        Call it as often as you like, from the handler or from a thread it uses. The worker saves
        the newest value about once a second. Everyone who may see the job can read the text.
        """
        self._services.report_progress(self._job, Progress.reported(percent, text))

    def waiting(self) -> AbstractAsyncContextManager[None]:
        """Hand this job's CPU to others for a block that only waits.

        Memory stays reserved. Leaving the block waits until the CPU is available again.
        """
        return self._services.without_cpu(self._job)

    def operation_key(self, name: str) -> str:
        """Return a key that stays the same in every attempt of this job.

        Send it as the idempotency key of a downstream call, and a repeated attempt is
        recognised there.
        """
        return f"{self.job_id}:{name}"

    async def step[ResultT: JsonInput](
        self, name: str, action: Callable[[], Awaitable[ResultT]], *, repeatable: bool = True
    ) -> ResultT:
        """Run ``action`` and remember its result, so later attempts skip it.

        Each name is used once in an attempt. A second call with the same name raises
        ``ConfigurationError``. Give each step its own name, for example ``f"mail-{number}"``
        in a loop. A later attempt still receives the stored result of a finished step.

        With ``repeatable=False`` the step is recorded before it acts. If it stops half way, by
        an error, a timeout or a crash, nobody knows whether the effect happened: the job
        becomes uncertain and is not run again until an operator resolves it. Raise
        ``EffectNotAppliedError`` in the action when the effect certainly did not happen.
        """
        validate_name("step name", name)
        if name in self._step_names_used:
            raise ConfigurationError(
                f"Step {name!r} was already used in this attempt. "
                'Give each step its own name, for example f"mail-{number}" in a loop.'
            )
        # Taken before the first await, so two calls at once cannot share a name.
        self._step_names_used.add(name)
        completed = False
        try:
            result = await self._run_step(name, action, repeatable=repeatable)
            completed = True
            return result
        finally:
            if not completed:
                # A step that did not finish may be tried again in this attempt.
                self._step_names_used.discard(name)

    async def _run_step[ResultT: JsonInput](
        self, name: str, action: Callable[[], Awaitable[ResultT]], *, repeatable: bool
    ) -> ResultT:
        saved = await self._services.step(self._job, name)
        if saved is not None and saved.done:
            return cast("ResultT", json.loads(saved.result or "null"))
        if saved is not None:
            self._unconfirmed.append(name)
            raise UncertainOutcomeError(f"An earlier attempt stopped during step {name!r}.")
        if not repeatable:
            await self._services.start_step(self._job, name)
            self._unconfirmed.append(name)
        try:
            value = await action()
        except EffectNotAppliedError:
            if not repeatable:
                await self._services.clear_step(self._job, name)
                self._unconfirmed.remove(name)
            raise
        await self._services.finish_step(self._job, name, _json(name, value))
        if not repeatable:
            self._unconfirmed.remove(name)
        return value

    async def _operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        access: Access,
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        *,
        ends: bool = False,
    ) -> ResultT:
        require_registered(operation)
        if operation.access is not access:
            raise ConfigurationError(
                f"{operation.name!r} is a {operation.access} operation. "
                f"Call it with context.{operation.access}()."
            )
        try:
            if ends:
                return await self._services.finish(self._job, operation, arguments, keywords)
            result = await self._services.operate(operation, arguments, keywords)
        except FairlaneError:
            raise
        except Exception as exc:
            raise OperationError(operation.name) from exc
        require_plain(operation.name, result)
        return result


class ComputeContext:
    """What a compute handler gets: the job's identity and synchronous database operations.

    The handler runs in its own process. Each operation is sent to the worker, which runs it in
    one short transaction and sends the plain result back.
    """

    def __init__(
        self,
        *,
        job_id: str,
        tenant: str | None,
        owner: str | None,
        attempt: int,
        idempotency_key: str | None,
        operate: Callable[[Operation[..., Any], Sequence[object], Mapping[str, object], bool], Any],
        report: Callable[[Progress], None],
    ) -> None:
        self.job_id = job_id
        """The job's id."""
        self.tenant = tenant
        """The company or workspace the job belongs to, or None."""
        self.owner = owner
        """The user the job was started for, or None."""
        self.attempt = attempt
        """This attempt's number, counted from 1."""
        self.idempotency_key = idempotency_key
        """The key the job was submitted with, or None. A schedule gives one to each run."""
        self._operate = operate
        self._report = report
        self._reported: Progress | None = None

    def progress(self, percent: float | None = None, text: str | None = None) -> None:
        """Say how far the job is: a percent from 0 to 100, a short text, or both.

        Call it as often as you like. The worker saves the newest value about once a second.
        Everyone who may see the job can read the text.
        """
        progress = Progress.reported(percent, text)
        if progress != self._reported:
            self._report(progress)
            self._reported = progress

    def operation_key(self, name: str) -> str:
        """Return a key that stays the same in every attempt of this job."""
        return f"{self.job_id}:{name}"

    def read[**P, ResultT](
        self, operation: Operation[P, ResultT], *arguments: P.args, **keywords: P.kwargs
    ) -> ResultT:
        """Ask the worker to run a read operation."""
        return cast("ResultT", self._operate(operation, arguments, keywords, False))

    def write[**P, ResultT](
        self, operation: Operation[P, ResultT], *arguments: P.args, **keywords: P.kwargs
    ) -> ResultT:
        """Ask the worker to run a write operation in its own transaction."""
        return cast("ResultT", self._operate(operation, arguments, keywords, False))

    def finish[**P, ResultT](
        self, operation: Operation[P, ResultT], *arguments: P.args, **keywords: P.kwargs
    ) -> ResultT:
        """Ask the worker to run a write operation and end the job in the same transaction.

        Either both are stored or neither is. What the operation returns becomes the job's
        result. Make this the last thing the handler does.
        """
        return cast("ResultT", self._operate(operation, arguments, keywords, True))


def _json(name: str, value: JsonInput) -> str:
    """Encode a step's result, refusing values that would read back differently."""
    kind = type(value).__qualname__
    refused = OperationResultError(
        name,
        kind,
        explanation=f"Step {name!r} returned a {kind} that cannot be stored for later attempts. "
        "Return text, numbers, booleans, lists, dictionaries with text keys, or None.",
    )
    try:
        text = json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise refused from exc
    if json.loads(text) != value:
        raise refused
    return text
