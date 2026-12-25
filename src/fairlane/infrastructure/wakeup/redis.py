"""Optional wake-ups through Redis publish and subscribe.

A message says only that a queue may have work. Jobs, leases, fairness and replay protection stay
in the database, and workers keep polling, so Redis can be down, lose a message or repeat one.
"""

import asyncio
import logging
from collections.abc import Callable
from contextlib import aclosing
from enum import Enum, auto
from functools import partial
from typing import Final

from redis.asyncio import Redis
from redis.asyncio.connection import parse_url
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


class _Direction(Enum):
    """A user of Redis may be allowed one and not the other."""

    SEND = auto()
    RECEIVE = auto()


class RedisWakeups:
    """Publishes hints in the background and listens for those of other processes.

    Each of the two tasks opens its own connection and closes it as it ends, because a connection
    only works in one event loop. A client may serve several, one after another.
    """

    def __init__(self, url: str, *, namespace: str) -> None:
        parse_url(url)  # Refuses an address that cannot be read, before anything needs it.
        self._channel = f"fairlane:{namespace}:work"
        self._connect: Callable[[], Redis] = partial(
            Redis.from_url,
            url,
            socket_timeout=TIMEOUT_SECONDS,
            socket_connect_timeout=TIMEOUT_SECONDS,
        )
        self._wanted: asyncio.Queue[None] = asyncio.Queue(1)
        self._publisher: asyncio.Task[None] | None = None
        self._failing: set[_Direction] = set()

    @property
    def degraded(self) -> bool:
        """True while hints cannot be sent or received and workers depend on polling."""
        return bool(self._failing)

    def publish(self) -> None:
        """Ask for a hint to be sent. Requests made while one is being sent share the next."""
        if not self._publishes_in_this_loop():
            self._wanted = asyncio.Queue(1)
            self._publisher = asyncio.create_task(self._publish(self._wanted))
        if not self._wanted.full():
            self._wanted.put_nowait(None)

    def _publishes_in_this_loop(self) -> bool:
        task = self._publisher
        return (
            task is not None and not task.done() and task.get_loop() is asyncio.get_running_loop()
        )

    async def listen(self, wake: Callable[[], None]) -> None:
        """Call ``wake`` for every hint until cancelled, reconnecting after each outage."""
        failures = 0

        def subscribed() -> None:
            nonlocal failures
            failures = 0
            self._works(_Direction.RECEIVE)
            wake()  # Hints sent before this moment were missed.

        async with aclosing(self._connect()) as redis:
            while True:
                try:
                    await self._receive(redis, subscribed, wake)
                except _FAILURES as exc:
                    self._fails(_Direction.RECEIVE, exc)
                failures += 1
                longest = min(LONGEST_RECONNECT_SECONDS, 2.0 ** min(failures, 10))
                await asyncio.sleep(_jitter.between(0.1, longest))

    async def _receive(
        self, redis: Redis, subscribed: Callable[[], None], wake: Callable[[], None]
    ) -> None:
        """Pass on every hint of one subscription until it fails."""
        async with aclosing(redis.pubsub()) as subscription:
            async with asyncio.timeout(TIMEOUT_SECONDS):
                await subscription.subscribe(self._channel)
            asked = False
            while True:
                message = await subscription.get_message(timeout=CHECK_SECONDS)
                if message is None:
                    if asked:
                        raise TimeoutError("Redis does not answer.")
                    await subscription.ping()
                    asked = True
                    continue
                asked = False
                if message["type"] == "subscribe":
                    subscribed()
                elif message["type"] == "message":
                    await asyncio.sleep(_jitter.between(0, SPREAD_SECONDS))
                    wake()

    async def close(self) -> None:
        """Send what was asked for, within the timeout, and disconnect."""
        if self._publisher is None or not self._publishes_in_this_loop():
            return
        sent = asyncio.create_task(self._wanted.join())
        await asyncio.wait([sent, self._publisher], return_when=asyncio.FIRST_COMPLETED)
        for task in (sent, self._publisher):
            task.cancel()
        await asyncio.gather(sent, self._publisher, return_exceptions=True)

    async def _publish(self, wanted: asyncio.Queue[None]) -> None:
        async with aclosing(self._connect()) as redis:
            while True:
                await wanted.get()
                try:
                    async with asyncio.timeout(TIMEOUT_SECONDS):
                        await redis.publish(self._channel, HINT)
                except _FAILURES as exc:
                    self._fails(_Direction.SEND, exc)
                else:
                    self._works(_Direction.SEND)
                finally:
                    wanted.task_done()

    def _fails(self, direction: _Direction, error: Exception) -> None:
        """Log the start of an outage once. The job itself is safe in the database."""
        if not self.degraded:
            logger.warning(
                "Redis wake-ups are unavailable. Workers rely on polling.", exc_info=error
            )
        self._failing.add(direction)

    def _works(self, direction: _Direction) -> None:
        """Log the end of an outage once hints go both ways again."""
        if direction not in self._failing:
            return
        self._failing.remove(direction)
        if not self.degraded:
            logger.info("Redis wake-ups work again.")
