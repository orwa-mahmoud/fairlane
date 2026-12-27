"""What both directions of a bridge share: stopping in good order and waiting out trouble."""

import asyncio
import logging
from collections.abc import Coroutine
from typing import Final

from fairlane._jitter import between
from fairlane.domain.jobs.policies import RetryPolicy

logger = logging.getLogger("fairlane.bridge")

PAUSES: Final = RetryPolicy(first_delay_seconds=0.5, longest_delay_seconds=30.0)
"""How long to leave a database or a broker alone that does not answer."""


class Stopping:
    """Whether a bridge was asked to stop. Every wait ends as soon as it is."""

    def __init__(self) -> None:
        self._asked = asyncio.Event()

    @property
    def asked(self) -> bool:
        return self._asked.is_set()

    def ask(self) -> None:
        self._asked.set()

    async def wait(self, seconds: float) -> None:
        """Let this much time pass, or less when the bridge has to stop."""
        await self.unless_asked(asyncio.sleep(seconds))

    async def unless_asked[T](self, work: Coroutine[object, object, T]) -> T | None:
        """Return what ``work`` returns. When the bridge has to stop, cancel it and return None."""
        working = asyncio.create_task(work)
        asked = asyncio.create_task(self._asked.wait())
        try:
            await asyncio.wait((working, asked), return_when=asyncio.FIRST_COMPLETED)
        finally:
            # A result that is there already is taken, so that no message is left unanswered.
            asked.cancel()
            if not working.done():
                working.cancel()
                await asyncio.wait((working,))
        return None if working.cancelled() else working.result()


class Trouble:
    """Counts failures in a row, waits longer after each, and logs only the first and the end."""

    def __init__(self, doing: str, stopping: Stopping) -> None:
        self._doing = doing
        self._stopping = stopping
        self._failures = 0

    async def wait(self, error: Exception) -> None:
        """Log a failure that begins now, and wait before the next try."""
        self._failures += 1
        if self._failures == 1:
            logger.warning("Could not %s. Trying again.", self._doing, exc_info=error)
        await self._stopping.wait(PAUSES.delay(self._failures, spread=between(0, 1)))

    def over(self) -> None:
        """Note that it works, again or still."""
        if self._failures:
            logger.info("Can %s again, after %d failures.", self._doing, self._failures)
        self._failures = 0
