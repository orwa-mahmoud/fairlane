"""Chooses where the jobs of a worker run."""

import time

from fairlane.application.execute import Executor
from fairlane.domain.jobs.entities import Profile
from fairlane.domain.jobs.registration import JobRegistry
from fairlane.infrastructure.execution.async_executor import AsyncExecutor
from fairlane.infrastructure.execution.memory import peak_mib
from fairlane.infrastructure.execution.process_executor import ProcessExecutor


def open_executors(
    registry: JobRegistry, *, processes: int, max_payload_bytes: int
) -> dict[Profile, Executor]:
    """Run async jobs in this process and, if there may be any, calculations in child processes."""
    executors: dict[Profile, Executor] = {
        Profile.IO: AsyncExecutor(max_result_bytes=max_payload_bytes)
    }
    if processes:
        executors[Profile.COMPUTE] = ProcessExecutor(
            registry, slots=processes, max_message_bytes=max_payload_bytes
        )
    return executors


def process_use() -> tuple[float, int]:
    """Return the CPU time of this process and the most memory it has needed, in MiB."""
    return time.process_time(), peak_mib()
