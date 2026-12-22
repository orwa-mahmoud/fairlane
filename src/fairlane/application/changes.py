"""Looks for changed jobs once for everybody in this process who wants to know."""

import asyncio
import logging
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import Final

from fairlane import _jitter
from fairlane.domain.jobs.changes import ChangeFinder, JobChange
from fairlane.domain.jobs.ports import JobStore

logger = logging.getLogger("fairlane.changes")

SECONDS_BETWEEN_LOOKS: Final = 1.0
LONGEST_OUTAGE_PAUSE_SECONDS: Final = 30.0

type Listener = Callable[[Sequence[JobChange] | None], None]
"""Is told the jobs that changed. None means that any job may have changed."""


class ChangeWatch:
    """Looks at the queue once a second while anybody listens, and not at all otherwise.

    The number of listeners changes neither the queries nor the connections it needs.
    """

    def __init__(self, store: JobStore) -> None:
        self._store = store
        self._listeners: list[Listener] = []
        self._task: asyncio.Task[None] | None = None
        self._watching = False

    @contextmanager
    def listen(self, listener: Listener) -> Iterator[None]:
        """Call ``listener`` on every change until the block ends. It must not block.

        Its first call says that anything may have changed. What the caller reads after that call
        and is told later leaves no gap.
        """
        self._listeners.append(listener)
        if self._watching:
            listener(None)
        elif self._task is None:
            self._task = asyncio.create_task(self._watch(), name="fairlane-changes")
        try:
            yield
        finally:
            self._listeners.remove(listener)
            if not self._listeners:
                self._stop()

    async def close(self) -> None:
        """Stop looking and wait until the last look has given its connection back."""
        task = self._stop()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)

    def _stop(self) -> asyncio.Task[None] | None:
        task, self._task, self._watching = self._task, None, False
        if task is not None:
            task.cancel()
        return task

    async def _watch(self) -> None:
        failures = 0
        while True:
            try:
                await self._follow(self._store.change_finder())
            except Exception:
                if self._watching or not failures:  # One record per outage, not one per look.
                    logger.exception("Changes cannot be read. Trying again.")
                    failures = 0
                self._watching = False
            failures += 1
            longest = min(LONGEST_OUTAGE_PAUSE_SECONDS, 2.0 ** min(failures, 10))
            await asyncio.sleep(_jitter.between(SECONDS_BETWEEN_LOOKS, longest))

    async def _follow(self, finder: ChangeFinder) -> None:
        """Report changes until a look fails. Nobody knows what happened before the first one."""
        await finder.find()
        self._watching = True
        self._tell(None)
        while True:
            await asyncio.sleep(SECONDS_BETWEEN_LOOKS)
            if changes := await finder.find():
                self._tell(changes)

    def _tell(self, changes: Sequence[JobChange] | None) -> None:
        for listener in tuple(self._listeners):
            listener(changes)
