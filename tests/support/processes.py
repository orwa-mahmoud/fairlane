"""Starting and watching operating system processes."""

import asyncio
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

TESTS = Path(__file__).parents[1]


@asynccontextmanager
async def worker_process(
    url: str, *, registry: str = "support.worker_process"
) -> AsyncIterator[asyncio.subprocess.Process]:
    """Run a worker for the ``jobs`` of a test module and kill it at the end of the block."""
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "support.worker_process", url, registry, cwd=TESTS
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


def is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True
