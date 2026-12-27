"""Runs I/O handlers on the worker's event loop."""

from collections.abc import Callable
from typing import Any, cast

from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import Job
from fairlane.domain.jobs.registration import AsyncHandler, JobDefinition


class AsyncExecutor:
    def __init__(self, *, max_result_bytes: int) -> None:
        self._max_result_bytes = max_result_bytes

    async def run(
        self,
        job: Job,
        definition: JobDefinition[Any, Any],
        context: JobContext,
        *,
        begun: Callable[[], None],
    ) -> str:
        begun()
        handler = cast("AsyncHandler[Any, Any]", definition.handler)
        payload = definition.payloads.decode(job.submission.payload)
        value = await handler(context, payload)
        return definition.results.encode(value, max_bytes=self._max_result_bytes)

    def take_child_use(self, job_id: str) -> tuple[float, int] | None:
        """Async jobs are not measured one by one."""
        return None

    async def close(self) -> None:
        """Nothing to close: the handlers belong to the worker's tasks."""
