"""Job storage in a SQLite file.

SQLite allows one writer at a time. Writers wait for each other up to the busy timeout, and
readers are never blocked because the file uses write-ahead logging.
"""

import asyncio
import sqlite3
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, asynccontextmanager, contextmanager
from inspect import iscoroutinefunction
from typing import Final, cast, override

from fairlane.domain.jobs.operations import Access, Operation
from fairlane.domain.jobs.ports import Clock
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    IdempotencyKeyBusyError,
    StoreBusyError,
    StoreError,
)
from fairlane.infrastructure.persistence.blocking_pool import Lent
from fairlane.infrastructure.persistence.gate import ConnectionGate
from fairlane.infrastructure.persistence.schema import TypeNames, to_micros
from fairlane.infrastructure.persistence.sql_base import (
    KEY_WAIT_SECONDS,
    MissingTablesError,
    Row,
    Session,
    Then,
    expand,
)
from fairlane.infrastructure.persistence.sql_store import SqlStore
from fairlane.infrastructure.persistence.sqlite_pool import SqlitePool, busy_timeout, waiting


def _begin_read(connection: sqlite3.Connection) -> None:
    connection.execute("BEGIN")


_DUPLICATE_ROW: Final = (sqlite3.SQLITE_CONSTRAINT_UNIQUE, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY)
_WRITER_ELSEWHERE: Final = (
    "Another connection is writing to the SQLite file and may be saving this idempotency key"
)
"""SQLite locks the whole file and does not tell what the other connection writes."""
_SECONDS_BETWEEN_TRIES: Final = 0.005
_PRIMARY_CODE: Final = 0xFF
"""The part of an extended error code that names the kind of error."""


class SqliteStore(SqlStore):
    """Keeps jobs in one SQLite file."""

    types = TypeNames(
        sequence="INTEGER PRIMARY KEY AUTOINCREMENT",
        code="TEXT",
        name="TEXT",
        key="TEXT",
        text="TEXT",
        number="INTEGER",
        instant="INTEGER",
        keyed_table="WITHOUT ROWID",
        where_owned="WHERE owner IS NOT NULL",
    )
    # Otherwise SQLite reads the jobs of all owners, because they are in the right order already.
    owned_jobs_hint = " INDEXED BY fairlane_jobs_owned"

    def __init__(self, pool: SqlitePool, *, owns_pool: bool, clock: Clock | None = None) -> None:
        super().__init__(clock)
        self._pool = pool
        self._owns_pool = owns_pool

    @override
    def _begins_with(self, column: str, text: str) -> tuple[str, str]:
        return f"INSTR({column}, ?) = 1", text  # LIKE takes a small letter for a capital one.

    @override
    async def listen(self, wake: Callable[[], None]) -> None:
        """Return at once: SQLite has no notifications, so other processes poll."""

    @override
    async def _announce(self, session: Session) -> None:
        """Do nothing: SQLite has no notifications."""

    @override
    async def _prepare_database(self) -> None:
        with _store_errors():
            async with self._pool.lend() as lent:
                wait = self._pool.busy_timeout_seconds
                await lent.call(lambda connection: _use_write_ahead_log(connection, wait))

    @override
    @asynccontextmanager
    async def _migrating(self) -> AsyncIterator[Session]:
        async with self._write() as session:
            await session.run(
                "CREATE TABLE IF NOT EXISTS fairlane_schema (version INTEGER NOT NULL PRIMARY KEY)"
            )
            yield session

    @property
    @override
    def gate(self) -> ConnectionGate:
        return self._pool.gate

    @override
    async def close(self) -> None:
        if self._owns_pool:
            await self._pool.close()

    @override
    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        *,
        then: Then[ResultT] | None = None,
    ) -> ResultT:
        function = operation.function
        if iscoroutinefunction(function):
            raise ConfigurationError(
                f"Operation {operation.name!r} must be a plain function on SQLite."
            )
        writes = operation.access is Access.WRITE

        def work(connection: sqlite3.Connection) -> ResultT:
            connection.execute(f"PRAGMA query_only = {int(not writes)}")
            try:
                return cast("ResultT", function(connection, *arguments, **keywords))
            finally:
                connection.execute("PRAGMA query_only = 0")

        transaction = self._pool.write() if writes else self._pool.transaction(_begin_read)
        async with transaction as lent:
            value = await lent.call(work)
            if then is not None:
                await then(_PooledSession(lent), value)
            return value

    @override
    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.lend() as lent:
                yield _PooledSession(lent)

    @override
    @asynccontextmanager
    async def _write(self, *, urgent: bool = False) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.write(urgent=urgent) as lent:
                yield _PooledSession(lent)

    @override
    @asynccontextmanager
    async def _write_at_once(self) -> AsyncIterator[Session]:
        try:
            with _store_errors():
                async with self._pool.write(wait_seconds=KEY_WAIT_SECONDS) as lent:
                    yield _PooledSession(lent)
        except TimeoutError as exc:
            raise IdempotencyKeyBusyError(_WRITER_ELSEWHERE) from exc
        except StoreBusyError as exc:
            raise _key_error(exc) from exc.__cause__

    @override
    def _join_driver(self, connection: object) -> Session:
        if not isinstance(connection, sqlite3.Connection):
            raise ConfigurationError("The SQLite backend joins a sqlite3.Connection.")
        by_itself = connection.isolation_level is None or connection.autocommit is True
        if by_itself and not connection.in_transaction:
            raise ConfigurationError(
                "This connection commits every statement on its own. Run BEGIN first."
            )
        return _CallerSession(connection)

    @override
    @asynccontextmanager
    async def _undone_if_refused(self, session: Session) -> AsyncIterator[None]:
        """Read and write in one transaction, so that nobody changes the job in between.

        Python begins one only with the first write. A refused action has written nothing and
        holds up no other writer.
        """
        began = isinstance(session, _CallerSession) and session.begin()
        try:
            yield
        except BaseException:
            if began and isinstance(session, _CallerSession):
                session.roll_back()
            raise

    @override
    async def _has_schema(self, session: Session) -> bool:
        return bool(
            await session.rows(
                "SELECT 1 AS found FROM sqlite_master WHERE name = 'fairlane_schema'"
            )
        )

    @override
    def _time(self) -> tuple[str, tuple[int, ...]]:
        # The file and the process share one host clock.
        return "?", (time.time_ns() // 1000 if self._clock is None else to_micros(self._clock()),)

    @override
    async def _now(self, session: Session) -> int:
        _, (now,) = self._time()
        return now

    @override
    async def _remember_tenant(self, session: Session, tenant: str, lane: str) -> None:
        await session.run(
            "INSERT INTO fairlane_tenants (tenant, lane) VALUES (?, ?)"
            " ON CONFLICT (tenant, lane) DO NOTHING",
            tenant,
            lane,
        )

    @override
    async def _keep_first_key(self, session: Session, *values: object) -> bool:
        inserted = await session.run(
            "INSERT INTO fairlane_idempotency_keys"
            " (tenant, kind, idempotency_key, fingerprint, job_id, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (tenant, kind, idempotency_key) DO NOTHING",
            *values,
        )
        return inserted == 1

    @override
    async def _keep_first_key_at_once(self, session: Session, *values: object) -> bool:
        if not isinstance(session, _CallerSession):  # It is the one writer already.
            return await self._keep_first_key(session, *values)
        try:
            with session.waiting(KEY_WAIT_SECONDS):
                return await self._keep_first_key(session, *values)
        except StoreBusyError as exc:
            raise _key_error(exc) from exc.__cause__

    @override
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> list[Row]:
        return await session.rows(
            "SELECT fingerprint, job_id FROM fairlane_idempotency_keys"
            " WHERE tenant = ? AND kind = ? AND idempotency_key = ?",
            tenant,
            kind,
            key,
        )

    @override
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        """Do nothing: the single writer already commits jobs in sequence order."""


class _PooledSession:
    """A pooled connection, used from its own thread."""

    def __init__(self, lent: Lent[sqlite3.Connection]) -> None:
        self._lent = lent

    async def run(self, sql: str, *values: object) -> int:
        return await self._lent.call(lambda connection: _run(connection, sql, values))

    async def rows(self, sql: str, *values: object) -> list[Row]:
        return await self._lent.call(lambda connection: _rows(connection, sql, values))

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        await self._lent.call(lambda connection: connection.executemany(sql, rows))


class _CallerSession:
    """A caller's connection, used on the caller's thread as sqlite3 requires.

    That thread runs the event loop. SQLite would stop it while another connection writes, and a
    connection of the pool needs the loop to end its write. The waiting is therefore done here.
    """

    def __init__(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    def waiting(self, seconds: float) -> AbstractContextManager[None]:
        return waiting(self._connection, seconds)

    def begin(self) -> bool:
        """Begin a transaction, or return False when one is open."""
        if self._connection.in_transaction:
            return False
        with _store_errors():
            self._connection.execute("BEGIN")
        return True

    def roll_back(self) -> None:
        self._connection.rollback()

    async def run(self, sql: str, *values: object) -> int:
        return await self._call(lambda: _run(self._connection, sql, values))

    async def rows(self, sql: str, *values: object) -> list[Row]:
        return await self._call(lambda: _rows(self._connection, sql, values))

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        await self._call(lambda: self._connection.executemany(sql, rows))

    async def _call[T](self, work: Callable[[], T]) -> T:
        """Try until no other connection writes, for as long as this one is set to wait."""
        ends_at = time.monotonic() + busy_timeout(self._connection)
        with _store_errors():
            while True:
                try:
                    with waiting(self._connection, 0):
                        return work()
                except sqlite3.OperationalError as exc:
                    if not _may_pass(exc) or time.monotonic() >= ends_at:
                        raise
                await asyncio.sleep(_SECONDS_BETWEEN_TRIES)


def _run(connection: sqlite3.Connection, sql: str, values: tuple[object, ...]) -> int:
    return connection.execute(*expand(sql, values)).rowcount


def _rows(connection: sqlite3.Connection, sql: str, values: tuple[object, ...]) -> list[Row]:
    cursor = connection.cursor()
    cursor.row_factory = None  # A caller's connection may have its own row type.
    cursor.execute(*expand(sql, values))
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor]


def _may_pass(exc: sqlite3.Error) -> bool:
    """Tell whether the error is over once the other connection has written."""
    code = _code(exc)
    is_busy = code & _PRIMARY_CODE == sqlite3.SQLITE_BUSY
    return is_busy and code != sqlite3.SQLITE_BUSY_SNAPSHOT


def _code(exc: sqlite3.Error) -> int:
    """Return SQLite's code. An error that Python's own module raises has none."""
    code: int = getattr(exc, "sqlite_errorcode", sqlite3.SQLITE_ERROR)
    return code


def _key_error(error: StoreBusyError) -> StoreBusyError:
    """Say that the key may be being saved, when a writer that is still at work is the reason.

    A transaction that has read before another one committed cannot write any more, so trying
    again in it would not help. That error stays as it is.
    """
    cause = error.__cause__
    if isinstance(cause, sqlite3.Error) and _code(cause) == sqlite3.SQLITE_BUSY:
        return IdempotencyKeyBusyError(_WRITER_ELSEWHERE)
    return error


@contextmanager
def _store_errors() -> Iterator[None]:
    try:
        yield
    except sqlite3.OperationalError as exc:
        if _code(exc) & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise StoreBusyError("SQLite stayed locked by another writer.") from exc
        if str(exc).startswith(("no such table", "no such column")):
            raise MissingTablesError from exc
        raise StoreError(f"SQLite could not complete the operation: {exc}") from exc
    except sqlite3.DatabaseError as exc:
        if _code(exc) in _DUPLICATE_ROW:
            raise DuplicateRowError(f"SQLite refused a duplicate: {exc}") from exc
        raise StoreError(f"SQLite refused the operation: {exc}") from exc


def _use_write_ahead_log(connection: sqlite3.Connection, wait_seconds: float) -> None:
    """Switch the file to write-ahead logging, which it remembers.

    SQLite does not apply its busy timeout to this switch, so wait for other processes.
    """
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            connection.execute("PRAGMA journal_mode = WAL")
        except sqlite3.OperationalError as exc:
            if _code(exc) != sqlite3.SQLITE_BUSY or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)
        else:
            return
