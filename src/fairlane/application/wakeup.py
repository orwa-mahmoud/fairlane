"""Tells an idle worker that it should look at the queue again."""

import asyncio
from collections.abc import Callable
from typing import Protocol


class WakeSignal:
    """A hint that is never lost and may be repeated.

    A wake that arrives while the worker is busy makes its next wait return at once. The signal
    carries no data, because the database alone says what there is to do.
    """

    def __init__(self) -> None:
        self._event = asyncio.Event()
        self._news = False

    def wake(self) -> None:
        """Report something new in the database."""
        self._news = True
        self._event.set()

    def wake_for_capacity(self) -> None:
        """Report that this worker has room again. Nothing else changed."""
        self._event.set()

    def take_news(self) -> bool:
        """Tell whether anything new was reported since the last call."""
        news, self._news = self._news, False
        return news

    async def wait(self, timeout_seconds: float) -> None:
        """Return on the next wake or when the time is up."""
        try:
            async with asyncio.timeout(max(0.0, timeout_seconds)):
                await self._event.wait()
        except TimeoutError:
            return
        self._event.clear()


class WakeTransport(Protocol):
    """Carries hints between processes. Losing or repeating one must do no harm."""

    @property
    def degraded(self) -> bool:
        """Whether hints currently fail to get through."""
        ...

    def publish(self) -> None:
        """Send a hint soon, without waiting and without ever failing the caller."""
        ...

    async def listen(self, wake: Callable[[], None]) -> None:
        """Call ``wake`` on every hint until cancelled."""
        ...

    async def close(self) -> None: ...
