"""Optional wake-ups through Redis publish and subscribe.

A message says only that a queue may have work. Jobs, leases, fairness and replay protection stay
in the database, and workers keep polling, so Redis can be down, lose a message or repeat one.
"""

import asyncio
import logging
from collections.abc import Callable
from contextlib import aclosing
from typing import Final

from redis.asyncio import Redis
from redis.exceptions import RedisError

from fairlane import _jitter

logger = logging.getLogger("fairlane.wakeup")

TIMEOUT_SECONDS: Final = 2.0
LONGEST_RECONNECT_SECONDS: Final = 30.0
CHECK_SECONDS: Final = 15.0
SPREAD_SECONDS: Final = 0.05
"""Workers woken by one message look at the queue within this time, not all at once."""
HINT: Final = b"1"
_FAILURES: Final = (RedisError, OSError, TimeoutError)


class RedisWakeups:
    """Publishes hints in the background and listens for those of other processes."""

    def __init__(self, url: str, *, namespace: str) -> None:
        self._channel = f"fairlane:{namespace}:work"
        self._redis = Redis.from_url(
            url,
            socket_timeout=TIMEOUT_SECONDS,
            socket_connect_timeout=TIMEOUT_SECONDS,
        )
        self._wanted = asyncio.Event()
        self._publisher: asyncio.Task[None] | None = None
        self.degraded = False
        """True while Redis cannot be reached and workers depend on polling."""

    def publish(self) -> None:
        """Ask for a hint to be sent. Requests made while one is being sent share the next."""
        self._wanted.set()
        if self._publisher is None or self._publisher.done():
            self._publisher = asyncio.create_task(self._publish())

    async def listen(self, wake: Callable[[], None]) -> None:
        """Call ``wake`` for every hint until cancelled, reconnecting after each outage."""
        failures = 0
        while True:
            try:
                async with aclosing(self._redis.pubsub()) as subscription:
                    async with asyncio.timeout(TIMEOUT_SECONDS):
                        await subscription.subscribe(self._channel)
                    failures = 0
                    self._recovered()
                    wake()  # Hints sent before this moment were missed.
                    while True:
                        message = await subscription.get_message(
                            ignore_subscribe_messages=True, timeout=CHECK_SECONDS
                        )
                        if message is None:
                            await subscription.ping()
                            continue
                        await asyncio.sleep(_jitter.between(0, SPREAD_SECONDS))
                        wake()
            except _FAILURES as exc:
                self._failed(exc)
            failures += 1
            longest = min(LONGEST_RECONNECT_SECONDS, 2.0 ** min(failures, 10))
            await asyncio.sleep(_jitter.between(0.1, longest))

    async def close(self) -> None:
        """Send what was asked for, within the timeout, and disconnect."""
        if self._publisher is not None:
            await asyncio.gather(self._publisher, return_exceptions=True)
        await self._redis.aclose()

    async def _publish(self) -> None:
        while self._wanted.is_set():
            self._wanted.clear()
            try:
                async with asyncio.timeout(TIMEOUT_SECONDS):
                    await self._redis.publish(self._channel, HINT)
            except _FAILURES as exc:
                self._failed(exc)
            else:
                self._recovered()

    def _failed(self, error: Exception) -> None:
        """Log the start of an outage once. The job itself is safe in the database."""
        if not self.degraded:
            self.degraded = True
            logger.warning(
                "Redis wake-ups are unavailable. Workers rely on polling.", exc_info=error
            )

    def _recovered(self) -> None:
        if self.degraded:
            self.degraded = False
            logger.info("Redis wake-ups work again.")
