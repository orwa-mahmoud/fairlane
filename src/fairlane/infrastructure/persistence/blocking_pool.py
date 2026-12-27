"""A pool for drivers that block the calling thread."""

import asyncio
import logging
import os
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any, Protocol

from fairlane._finish import finish
from fairlane.errors import StoreError
from fairlane.infrastructure.persistence.gate import CLOSED_POOL, ConnectionGate, OneLoopAtATime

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
        """Run blocking work on the connection's thread, and wait for its end even if cancelled."""
        loop = asyncio.get_running_loop()
        return await finish(loop.run_in_executor(self._thread, work, self.raw))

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
        self.loop = OneLoopAtATime(self.renew_locks)
        self._idle: list[Lent[ConnectionT]] = []
        self._closed = False
        self._process = os.getpid()

    def renew_locks(self) -> None:
        """Get ready for another event loop, while nobody uses the pool."""
        self.gate.renew_locks()

    @property
    def in_use(self) -> int:
        """How many connections are lent out."""
        return self.gate.in_use

    @asynccontextmanager
    async def lend(self, *, urgent: bool = False) -> AsyncIterator[Lent[ConnectionT]]:
        """Lend a connection. One that could not roll back is closed instead of reused."""
        self._require_own_process()
        self._require_open()
        with self.loop.use():
            async with self.gate.enter(urgent=urgent):
                lent = await self._borrow()
                try:
                    yield lent
                finally:
                    await self._take_back(lent)

    @asynccontextmanager
    async def transaction(
        self, begin: Callable[[ConnectionT], object] | None = None, *, urgent: bool = False
    ) -> AsyncIterator[Lent[ConnectionT]]:
        """Lend a connection inside a transaction that commits on success.

        Leave ``begin`` out for a driver that opens one with the first statement.
        """
        async with self.lend(urgent=urgent) as lent:
            try:
                if begin is not None:
                    await lent.call(begin)
                yield lent
                await lent.call(lambda connection: connection.commit())
            except BaseException as exc:
                if self.is_lost(exc):
                    lent.broken = True
                else:
                    await _roll_back(lent)
                raise

    def is_lost(self, error: BaseException) -> bool:
        """Tell whether an error means that its connection is gone and must not be lent again."""
        return False

    async def close(self) -> None:
        """Close every connection, even if cancelled. One still at work closes when it comes back.

        A later use is refused.
        """
        self._require_own_process()
        self._closed = True
        await finish(asyncio.ensure_future(self._close_idle()))

    async def _close_idle(self) -> None:
        while self._idle:
            await self._idle.pop().close()

    async def _take_back(self, lent: Lent[ConnectionT]) -> None:
        """Keep a connection for reuse, unless it is broken or the pool closed meanwhile."""
        if lent.broken or self._closed:
            await lent.close()
        else:
            self._idle.append(lent)

    def _require_open(self) -> None:
        """Refuse a pool that has been closed."""
        if self._closed:
            raise StoreError(CLOSED_POOL)

    async def _borrow(self) -> Lent[ConnectionT]:
        """Take an idle connection or open one, unless the pool closed meanwhile."""
        self._require_open()
        lent = self._idle.pop() if self._idle else await self._open()
        if self._closed:
            await lent.close()
            raise StoreError(CLOSED_POOL)
        return lent

    def _require_own_process(self) -> None:
        """Refuse connections that were opened before a fork, which leaves their threads behind."""
        if not self._idle:
            self._process = os.getpid()
        elif self._process != os.getpid():
            raise StoreError(
                "This client was used before its process was forked, as a web server does that "
                "loads the application first. Open a client in each process with Client.connect."
            )

    async def _open(self) -> Lent[ConnectionT]:
        """Open a connection. One that comes too late for a cancelled caller serves the next."""
        thread = ThreadPoolExecutor(1, thread_name_prefix="fairlane-database")
        opening = asyncio.get_running_loop().run_in_executor(thread, self._connect)
        try:
            return Lent(await finish(opening), thread)
        except BaseException:
            if opening.cancelled() or opening.exception() is not None:
                thread.shutdown(wait=False)
            else:
                await self._take_back(Lent(opening.result(), thread))
            raise


async def _roll_back(lent: Lent[Any]) -> None:
    """End a failed transaction without hiding the error that made it fail."""
    try:
        await lent.call(lambda connection: connection.rollback())
    except Exception:
        lent.broken = True
        logger.exception("A connection could not roll back and is replaced.")
