"""Tells open pages that something changed, over server-sent events."""

import asyncio
import time
from collections.abc import Sequence
from enum import StrEnum
from http import HTTPStatus
from typing import Final

from fairlane import _jitter
from fairlane.domain.jobs.changes import JobChange
from fairlane.sdk.client import Client
from fairlane.ui.access import Whose
from fairlane.ui.web import Receive, Send, until_disconnected

LONGEST_STREAM_SECONDS: Final = 30 * 60.0
"""After this time the page opens a new stream, so that the login and the guard are asked again."""
SECONDS_BETWEEN_SIGNS: Final = 25.0
"""Proxies close a connection that was quiet for a minute, or for half a minute."""

CHANGED: Final = b"data: changed\n\n"
SIGN_OF_LIFE: Final = b": still here\n\n"

_HEADERS: Final = (
    (b"content-type", b"text/event-stream"),
    (b"cache-control", b"no-store"),
    (b"x-content-type-options", b"nosniff"),
    # nginx would otherwise keep the messages back until it has a few kilobytes.
    (b"x-accel-buffering", b"no"),
)


class Live(StrEnum):
    """How an open page learns that jobs have changed."""

    SSE = "sse"
    """The server tells the page within about a second, over a connection that stays open."""
    POLL = "poll"
    """The page asks again every few seconds while jobs run, and seldom while none do."""
    OFF = "off"
    """The page loads when somebody refreshes it, or when your own code calls ``reload()``."""


class Stream:
    """An answer that stays open. It says only that something changed, never what.

    The page then loads its list as always, so the guard decides about everything it sees. An open
    stream holds no database connection.
    """

    def __init__(self, client: Client, whose: Whose) -> None:
        self._watch = client.watch
        self._whose = whose

    async def run(self, receive: Receive, send: Send) -> None:
        """Send messages until the page leaves or the time is up."""
        news = asyncio.Event()

        def hear(changes: Sequence[JobChange] | None) -> None:
            if not news.is_set() and (not changes or any(map(self._shows, changes))):
                news.set()

        await send(
            {
                "type": "http.response.start",
                "status": int(HTTPStatus.OK),
                "headers": [*_HEADERS],
            }
        )
        with self._watch.listen(hear):
            writing = asyncio.create_task(self._write(news, send))
            leaving = asyncio.create_task(until_disconnected(receive))
            try:
                await asyncio.wait((writing, leaving), return_when=asyncio.FIRST_COMPLETED)
            finally:
                writing.cancel()
                leaving.cancel()
                ended, _ = await asyncio.gather(writing, leaving, return_exceptions=True)
        # A server may raise OSError when the page has gone, which is how most streams end.
        if isinstance(ended, Exception) and not isinstance(ended, OSError):
            raise ended

    def _shows(self, change: JobChange) -> bool:
        return self._whose.includes(change.tenant, change.owner)

    async def _write(self, news: asyncio.Event, send: Send) -> None:
        """Send one message for all changes since the last one, and signs of life in between."""
        # Streams that a restarted server opened together do not end together.
        ends_at = time.monotonic() + LONGEST_STREAM_SECONDS * _jitter.between(0.9, 1.0)
        while (left := ends_at - time.monotonic()) > 0:
            try:
                async with asyncio.timeout(min(left, SECONDS_BETWEEN_SIGNS)):
                    await news.wait()
            except TimeoutError:
                text = SIGN_OF_LIFE
            else:
                if self._watch.ended:
                    break
                news.clear()
                text = CHANGED
            await send({"type": "http.response.body", "body": text, "more_body": True})
        await send({"type": "http.response.body", "body": b""})
