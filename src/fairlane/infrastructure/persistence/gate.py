"""Shares a pool between ordinary work and lease renewal."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Final

from fairlane.errors import ConfigurationError

SMALLEST_POOL: Final = 2


class ConnectionGate:
    """Admits ordinary work to all connections but one.

    The last connection serves urgent work only, so ordinary work can never delay a lease
    renewal by taking the whole pool.
    """

    def __init__(self, size: int) -> None:
        if size < SMALLEST_POOL:
            raise ConfigurationError(f"A pool needs at least {SMALLEST_POOL} connections.")
        self.size = size
        self._ordinary = asyncio.Semaphore(size - 1)
        self._urgent = asyncio.Semaphore(1)

    @asynccontextmanager
    async def enter(self, *, urgent: bool) -> AsyncIterator[None]:
        async with self._urgent if urgent else self._ordinary:
            yield
