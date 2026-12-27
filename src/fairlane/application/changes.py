"""Looks for changed jobs once for everybody in this process who wants to know."""

import asyncio
import logging
from collections.abc import AsyncGenerator, Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import Final

from fairlane import _jitter
from fairlane.domain.jobs.changes import JobChange
from fairlane.domain.jobs.ports import JobStore

logger = logging.getLogger("fairlane.changes")

SECONDS_BETWEEN_LOOKS: Final = 1.0
LONGEST_OUTAGE_PAUSE_SECONDS: Final = 30.0

type Listener = Callable[[Sequence[JobChange] | None], None]
"""Is told the jobs that changed. None means that any job may have changed.

An empty sequence means that the watch has ended.
"""


class ChangeWatch:
    """Looks at the queue once a second while anybody listens, and not at all otherwise.

    The number of listeners changes neither the queries nor the connections it needs.
    """

    def __init__(self, store: JobStore) -> None:
        self._store = store
        self._listeners: list[Listener] = []
        self._task: asyncio.Task[None] | None = None
        self._watching = False
        self.ended = False
        """Nothing more will be told."""

    @contextmanager
    def listen(self, listener: Listener) -> Iterator[None]:
        """Call ``listener`` on every change until the block ends. It must not block.

        Its first call says that anything may have changed. What the caller reads after that call
        and is told later leaves no gap.
        """
        self._listeners.append(listener)
        if self.ended:
            listener(())
        elif self._watching:
            listener(None)
        elif self._task is None:
            self._task = asyncio.create_task(self._watch(), name="fairlane-changes")
        try:
            yield
        finally:
            self._listeners.remove(listener)
            if not self._listeners:
                self._stop()

    async def changes(self) -> AsyncGenerator[JobChange]:
        """Yield each job that changes from now on, until the watch ends.

        A job that changes again before its last change was read appears once, with its newest
        state. A slow reader therefore holds up nobody and misses no job.
        """
        waiting: dict[str, JobChange] = {}
        news = asyncio.Event()

        def hear(changes: Sequence[JobChange] | None) -> None:
            waiting.update((change.job_id, change) for change in changes or ())
            news.set()

        with self.listen(hear):
            while True:
                await news.wait()
                news.clear()
                while waiting:
                    yield waiting.pop(next(iter(waiting)))
                if self.ended:
                    return

    def end(self) -> None:
        """Tell every listener that nothing more comes, and stop looking."""
        self.ended = True
        self._tell(())
        self._stop()

    async def close(self) -> None:
        """End, and wait until the last look has given its connection back."""
        task = self._task
        self.end()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)

    def _stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
        self._task, self._watching = None, False

    async def _watch(self) -> None:
        """Look until nobody listens. Nobody knows what happened before the first look."""
        finder = self._store.change_finder()
        failures = 0
        while True:
            try:
                changes = await finder.find()
            except Exception:
                began = failures == 0 or self._watching
                if began:  # One record per outage, not one per look.
                    logger.exception("Changes cannot be read. Trying again.")
                    failures = 0
                self._watching = False
                failures += 1
                longest = min(LONGEST_OUTAGE_PAUSE_SECONDS, 2.0 ** min(failures, 10))
                await asyncio.sleep(_jitter.between(SECONDS_BETWEEN_LOOKS, longest))
                continue
            if not self._watching:
                self._watching = True
                self._tell(None)
            if changes:
                self._tell(changes)
            await asyncio.sleep(SECONDS_BETWEEN_LOOKS)

    def _tell(self, changes: Sequence[JobChange] | None) -> None:
        for listener in tuple(self._listeners):
            listener(changes)
