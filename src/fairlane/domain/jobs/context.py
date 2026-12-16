"""What a running handler knows about its job and may ask of its worker."""

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Protocol

from fairlane.domain.jobs.entities import Job
from fairlane.domain.jobs.operations import Access, Operation, require_plain
from fairlane.errors import ConfigurationError, FairlaneError, OperationError


class WorkerServices(Protocol):
    """The worker's side of a handler's requests."""

    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT: ...

    def without_cpu(self, job_id: str) -> AbstractAsyncContextManager[None]: ...


class JobContext:
    """Identifies the attempt and gives a handler short, bounded access to the database."""

    def __init__(self, job: Job, services: WorkerServices) -> None:
        self.job_id = job.id
        self.tenant = job.submission.tenant
        self.attempt = job.attempts
        self._services = services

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

    def waiting(self) -> AbstractAsyncContextManager[None]:
        """Hand this job's CPU to others for a block that only waits.

        Memory stays reserved. Leaving the block waits until the CPU is available again.
        """
        return self._services.without_cpu(self.job_id)

    async def _operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        access: Access,
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT:
        if operation.access is not access:
            raise ConfigurationError(
                f"{operation.name!r} is a {operation.access} operation. "
                f"Call it with context.{operation.access}()."
            )
        try:
            result = await self._services.operate(operation, arguments, keywords)
        except FairlaneError:
            raise
        except Exception as exc:
            raise OperationError(operation.name) from exc
        require_plain(operation.name, result)
        return result
