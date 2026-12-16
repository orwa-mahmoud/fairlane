"""Tells an idle worker that it should look at the queue again."""

import asyncio


class WakeSignal:
    """A hint that is never lost and may be repeated.

    A wake that arrives while the worker is busy makes its next wait return at once. The signal
    carries no data, because the database alone says what there is to do.
    """

    def __init__(self) -> None:
        self._event = asyncio.Event()

    def wake(self) -> None:
        self._event.set()

    async def wait(self, timeout_seconds: float) -> None:
        """Return on the next wake or when the time is up."""
        try:
            async with asyncio.timeout(max(0.0, timeout_seconds)):
                await self._event.wait()
        except TimeoutError:
            return
        self._event.clear()
