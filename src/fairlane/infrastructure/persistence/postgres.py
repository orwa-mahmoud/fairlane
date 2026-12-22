"""Job storage in PostgreSQL.

Every transaction the store owns runs at read committed, where each statement sees what other
workers have committed so far. Claims skip jobs that another worker is claiming. New work is
announced with NOTIFY inside the submitting transaction, so PostgreSQL delivers it on commit and
drops it on rollback.
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from inspect import isawaitable
from typing import Any, Final, cast, override

import asyncpg
from asyncpg.pool import PoolConnectionProxy

from fairlane import _jitter
from fairlane.domain.jobs.operations import Access, Operation
from fairlane.domain.jobs.ports import Clock
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    StoreBusyError,
    StoreConflictError,
    StoreError,
)
from fairlane.infrastructure.persistence.gate import ConnectionGate
from fairlane.infrastructure.persistence.schema import TypeNames
from fairlane.infrastructure.persistence.sql_base import Row, Session, expand
from fairlane.infrastructure.persistence.sql_store import SqlStore, claimable_job

type Connection = asyncpg.Connection[Any] | PoolConnectionProxy[Any]

logger = logging.getLogger("fairlane.worker")

CHANNEL: Final = "fairlane_work"
LONGEST_RECONNECT_SECONDS: Final = 30.0
LISTENER_CHECK_SECONDS: Final = 30.0
_EXACT: Final = 'TEXT COLLATE "C"'
"""Text that compares by its exact characters."""
_MIGRATION_LOCK: Final = 0x666169726C616E65
"""The advisory lock held while the schema changes: "fairlane" in ASCII."""


class PostgresPool:
    """Opens an asyncpg pool on first use, or uses one the application owns.

    One connection of an own pool is reserved for lease renewal. With an application's pool
    Fairlane leaves one connection free for it, but the application can still take them all.
    """

    def __init__(
        self, url: str, *, size: int, wait_seconds: float, pool: "asyncpg.Pool[Any] | None" = None
    ) -> None:
        self._url = url
        self._wait_seconds = wait_seconds
        self._given = pool
        self._pool = pool
        self.gate = ConnectionGate(size if pool is None else pool.get_max_size())
        self._opening = asyncio.Lock()

    @asynccontextmanager
    async def lend(self, *, urgent: bool = False) -> AsyncIterator[Connection]:
        async with self.gate.enter(urgent=urgent):
            pool = await self._open()
            async with pool.acquire(timeout=self._wait_seconds) as connection:
                yield connection

    async def close(self) -> None:
        if self._given is None and self._pool is not None:
            await self._pool.close()

    async def connect(self, on_end: Callable[[], None]) -> "asyncpg.Connection[Any]":
        """Open a connection outside the pool, for listening."""
        connection = await asyncpg.connect(self._url, timeout=self._wait_seconds)
        connection.add_termination_listener(lambda _: on_end())
        return connection

    async def _open(self) -> "asyncpg.Pool[Any]":
        async with self._opening:
            if self._pool is None:
                self._pool = await asyncpg.create_pool(
                    self._url,
                    min_size=0,
                    max_size=self.gate.size,
                    timeout=self._wait_seconds,
                    server_settings={"lock_timeout": f"{int(self._wait_seconds * 1000)}ms"},
                )
        return self._pool


class PostgresStore(SqlStore):
    """Keeps jobs in a PostgreSQL database."""

    types = TypeNames(
        sequence="BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
        code=_EXACT,
        name=_EXACT,
        key=_EXACT,
        text="TEXT",
        number="INTEGER",
        instant="BIGINT",
        where_owned="WHERE owner IS NOT NULL",
    )
    claimable_job = claimable_job(suffix=" FOR UPDATE OF j SKIP LOCKED")
    # Adding zero keeps PostgreSQL from walking the whole table in order of its primary key, which
    # it prefers when it expects to meet a matching row soon.
    lowest_sequence = "MIN(sequence + 0)"

    def __init__(self, pool: PostgresPool, *, clock: Clock | None = None) -> None:
        super().__init__(clock)
        self._pool = pool

    @property
    @override
    def gate(self) -> ConnectionGate:
        return self._pool.gate

    @override
    async def close(self) -> None:
        await self._pool.close()

    @override
    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT:
        async with (
            self._pool.lend() as connection,
            connection.transaction(
                isolation="read_committed", readonly=operation.access is Access.READ
            ),
        ):
            result = operation.function(connection, *arguments, **keywords)
            if not isawaitable(result):
                raise ConfigurationError(
                    f"Operation {operation.name!r} must be an async function on PostgreSQL."
                )
            return cast("ResultT", await result)

    @override
    async def listen(self, wake: Callable[[], None]) -> None:
        """Hold one connection outside the pool and reconnect whenever it ends.

        Work committed while nobody listened is found by waking once after every connect.
        """
        failures = 0
        while True:
            ended = asyncio.Event()
            try:
                connection = await self._pool.connect(ended.set)
                try:
                    await connection.add_listener(CHANNEL, lambda *_: wake())
                    failures = 0
                    wake()
                    await _until_ended(connection, ended)
                finally:
                    connection.terminate()
            except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError):
                logger.warning("Lost the notification connection. Polling goes on.", exc_info=True)
            failures += 1
            longest = min(LONGEST_RECONNECT_SECONDS, 2.0 ** min(failures, 10))
            await asyncio.sleep(_jitter.between(0.1, longest))

    @override
    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.lend() as connection:
                yield _Session(connection)

    @override
    @asynccontextmanager
    async def _write(self, *, urgent: bool = False) -> AsyncIterator[Session]:
        with _store_errors():
            async with (
                self._pool.lend(urgent=urgent) as connection,
                connection.transaction(isolation="read_committed"),
            ):
                yield _Session(connection)

    @override
    def _join(self, connection: object) -> Session:
        if not isinstance(connection, asyncpg.Connection | PoolConnectionProxy):
            raise ConfigurationError("The PostgreSQL backend joins an asyncpg connection.")
        if not connection.is_in_transaction():
            raise ConfigurationError(
                "This connection has no open transaction. "
                "Enqueue inside 'async with connection.transaction()'."
            )
        return _Session(connection)

    @override
    async def _prepare_database(self) -> None:
        """Nothing precedes the first migration."""

    @override
    @asynccontextmanager
    async def _migrating(self) -> AsyncIterator[Session]:
        async with self._write() as session:
            await session.rows("SELECT pg_advisory_xact_lock(?)", _MIGRATION_LOCK)
            await session.run(
                "CREATE TABLE IF NOT EXISTS fairlane_schema (version INTEGER NOT NULL PRIMARY KEY)"
            )
            yield session

    @override
    async def _has_schema(self, session: Session) -> bool:
        rows = await session.rows("SELECT to_regclass('fairlane_schema') IS NOT NULL AS found")
        return bool(rows[0]["found"])

    @override
    async def _database_now(self, session: Session) -> int:
        # clock_timestamp moves during a transaction, so time spent waiting for a lock counts.
        rows = await session.rows(
            "SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::BIGINT AS now"
        )
        now: int = rows[0]["now"]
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
        # The tenant's length keeps ("a", "bc") and ("ab", "c") apart.
        name = f"fairlane:{len(tenant)}:{tenant}:{key}"
        await session.rows("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", name)

    @override
    async def _announce(self, session: Session) -> None:
        await session.rows("SELECT pg_notify(?, '')", CHANNEL)


class _Session:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def run(self, sql: str, *values: object) -> int:
        text, flat = _numbered(sql, values)
        with _store_errors():
            status = await self._connection.execute(text, *flat)
        count = status.rpartition(" ")[2]  # For example "UPDATE 1" or "INSERT 0 1".
        return int(count) if count.isdigit() else 0

    async def rows(self, sql: str, *values: object) -> list[Row]:
        text, flat = _numbered(sql, values)
        with _store_errors():
            return cast("list[Row]", await self._connection.fetch(text, *flat))


def _numbered(sql: str, values: Sequence[object]) -> tuple[str, list[object]]:
    """Turn each ``?`` into the ``$1`` style that PostgreSQL expects."""
    text, flat = expand(sql, values)
    first, *rest = text.split("?")
    return first + "".join(f"${n}{part}" for n, part in enumerate(rest, start=1)), flat


async def _until_ended(connection: "asyncpg.Connection[Any]", ended: asyncio.Event) -> None:
    """Wait until the connection ends, asking it now and then whether it still answers."""
    while not ended.is_set():
        try:
            async with asyncio.timeout(LISTENER_CHECK_SECONDS):
                await ended.wait()
        except TimeoutError:
            await connection.execute("SELECT 1", timeout=LISTENER_CHECK_SECONDS)


@contextmanager
def _store_errors() -> Iterator[None]:
    try:
        yield
    except asyncpg.UniqueViolationError as exc:
        raise DuplicateRowError("PostgreSQL refused a duplicate row.") from exc
    except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError) as exc:
        raise StoreConflictError("PostgreSQL undid a transaction that met another one.") from exc
    except (asyncpg.LockNotAvailableError, asyncpg.TooManyConnectionsError) as exc:
        raise StoreBusyError("PostgreSQL could not serve the request in time.") from exc
    except TimeoutError as exc:
        raise StoreBusyError("No PostgreSQL connection was free or answered in time.") from exc
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
        name = type(exc).__name__
        raise StoreError(f"PostgreSQL could not complete the operation: {name}.") from exc
