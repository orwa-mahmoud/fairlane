"""Passes events to observers without letting them slow down jobs."""

import asyncio
import logging
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from inspect import isawaitable, iscoroutinefunction

from fairlane.domain.events import EVENT_QUEUE_LENGTH, Observer, WorkerEvent

logger = logging.getLogger("fairlane.events")

QUEUE_LENGTH = EVENT_QUEUE_LENGTH
CLOSING_SECONDS = 2.0


class _Outlet:
    """One observer with its own bounded queue, so a slow one affects no other."""

    def __init__(self, observer: Observer) -> None:
        self._observer = observer
        self._events: asyncio.Queue[WorkerEvent] = asyncio.Queue(QUEUE_LENGTH)
        self._thread: ThreadPoolExecutor | None = None
        self._failing = False
        self.dropped = 0

    def offer(self, event: WorkerEvent) -> None:
        try:
            self._events.put_nowait(event)
        except asyncio.QueueFull:
            if self.dropped == 0:
                logger.warning("An observer is too slow. Events are being dropped.")
            self.dropped += 1

    async def run(self) -> None:
        if not _is_async(self._observer):
            # A plain function may block, so it never runs on the event loop.
            self._thread = ThreadPoolExecutor(1, "fairlane-observer")
        while True:
            event = await self._events.get()
            try:
                await self._deliver(event)
                self._failing = False
            except Exception:
                if not self._failing:  # One record per streak, not one per event.
                    logger.exception("An observer failed. Later events are still delivered.")
                self._failing = True
            finally:
                self._events.task_done()

    async def finish(self) -> None:
        """Deliver what is queued, within a short limit."""
        try:
            async with asyncio.timeout(CLOSING_SECONDS):
                await self._events.join()
        except TimeoutError:
            logger.warning("An observer missed the last %d events.", self._events.qsize())
        if self._thread is not None:
            self._thread.shutdown(wait=False, cancel_futures=True)

    async def _deliver(self, event: WorkerEvent) -> None:
        if self._thread is None:
            result = self._observer(event)
        else:
            loop = asyncio.get_running_loop()
            result = await loop.run_in_executor(self._thread, self._observer, event)
        if isawaitable(result):  # A plain function may return one too.
            await result


class EventStream:
    """Sends each event to every observer in the background."""

    def __init__(self, observers: Sequence[Observer]) -> None:
        self._outlets = [_Outlet(observer) for observer in observers]
        self._tasks: list[asyncio.Task[None]] = []

    @property
    def dropped(self) -> int:
        return sum(outlet.dropped for outlet in self._outlets)

    def start(self) -> None:
        self._tasks = [asyncio.create_task(outlet.run()) for outlet in self._outlets]

    def emit(self, event: WorkerEvent) -> None:
        for outlet in self._outlets:
            outlet.offer(event)

    async def close(self) -> None:
        await asyncio.gather(*(outlet.finish() for outlet in self._outlets))
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)


def _is_async(observer: Observer) -> bool:
    """Recognise async functions and objects whose call is async."""
    return iscoroutinefunction(observer) or iscoroutinefunction(type(observer).__call__)
