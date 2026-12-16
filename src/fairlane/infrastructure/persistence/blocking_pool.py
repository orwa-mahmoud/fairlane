"""A pool for drivers that block the calling thread."""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any, Protocol

from fairlane.infrastructure.persistence.gate import ConnectionGate

logger = logging.getLogger("fairlane.store")


class BlockingConnection(Protocol):
    """What the pool needs from a driver's connection."""

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    def close(self) -> None: ...


class Lent[ConnectionT: BlockingConnection]:
    """A connection and the one thread it is ever used from."""

    def __init__(self, raw: ConnectionT, thread: ThreadPoolExecutor) -> None:
        self.raw = raw
        self.broken = False
        self._thread = thread

    async def call[T](self, work: Callable[[ConnectionT], T]) -> T:
        """Run blocking work on the connection's thread, and wait for its end even if cancelled.

        A cancelled caller must not hand the connection back while its thread still uses it.
        """
        return await _finish(self._thread, lambda: work(self.raw))

    async def close(self) -> None:
        try:
            await self.call(lambda connection: connection.close())
        except Exception:
            logger.exception("A connection did not close cleanly.")
        finally:
            self._thread.shutdown(wait=False)


class BlockingPool[ConnectionT: BlockingConnection]:
    """Opens connections on demand and keeps them for reuse, up to a fixed number."""

    def __init__(self, connect: Callable[[], ConnectionT], *, size: int) -> None:
        self._connect = connect
        self.gate = ConnectionGate(size)
        self._idle: list[Lent[ConnectionT]] = []

    @property
    def in_use(self) -> int:
        """How many connections are lent out."""
        return self.gate.in_use

    @asynccontextmanager
    async def lend(self, *, urgent: bool = False) -> AsyncIterator[Lent[ConnectionT]]:
        """Lend a connection. One that could not roll back is closed instead of reused."""
        async with self.gate.enter(urgent=urgent):
            lent = self._idle.pop() if self._idle else await self._open()
            try:
                yield lent
            finally:
                if lent.broken:
                    await lent.close()
                else:
                    self._idle.append(lent)

    @asynccontextmanager
    async def transaction(
        self, begin: Callable[[ConnectionT], object], *, urgent: bool = False
    ) -> AsyncIterator[Lent[ConnectionT]]:
        """Lend a connection inside a transaction that commits on success."""
        async with self.lend(urgent=urgent) as lent:
            try:
                await lent.call(begin)
                yield lent
                await lent.call(lambda connection: connection.commit())
            except BaseException:
                await _roll_back(lent)
                raise

    async def close(self) -> None:
        while self._idle:
            await self._idle.pop().close()

    async def _open(self) -> Lent[ConnectionT]:
        thread = ThreadPoolExecutor(1, thread_name_prefix="fairlane-database")
        try:
            return Lent(await _finish(thread, self._connect), thread)
        except BaseException:
            thread.shutdown(wait=False)
            raise


async def _roll_back(lent: Lent[Any]) -> None:
    """End a failed transaction without hiding the error that made it fail."""
    try:
        await lent.call(lambda connection: connection.rollback())
    except Exception:
        lent.broken = True
        logger.exception("A connection could not roll back and is replaced.")


async def _finish[T](thread: ThreadPoolExecutor, work: Callable[[], T]) -> T:
    future = asyncio.get_running_loop().run_in_executor(thread, work)
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        while not future.done():
            try:
                await asyncio.wait([future])
            except asyncio.CancelledError:
                continue
        future.exception()
        raise
