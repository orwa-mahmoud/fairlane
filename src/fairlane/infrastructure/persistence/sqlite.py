"""Job storage in a SQLite file.

SQLite allows one writer at a time. Writers wait for each other up to the busy timeout, and
readers are never blocked because the file uses write-ahead logging.
"""

import asyncio
import sqlite3
import time
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Final, override

from fairlane.domain.jobs.ports import Clock
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    SchemaError,
    StoreBusyError,
    StoreError,
)
from fairlane.infrastructure.persistence.schema import SCHEMA_VERSION
from fairlane.infrastructure.persistence.sql_store import Row, Session, SqlStore, expand

_DUPLICATE_ROW: Final = (sqlite3.SQLITE_CONSTRAINT_UNIQUE, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY)
_MIGRATIONS: Final[dict[int, tuple[str, ...]]] = {
    1: (
        """
        CREATE TABLE fairlane_jobs (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            tenant TEXT NOT NULL,
            kind TEXT NOT NULL,
            payload_version INTEGER NOT NULL,
            payload TEXT NOT NULL,
            lane TEXT NOT NULL,
            priority INTEGER NOT NULL,
            cpu_millicores INTEGER NOT NULL,
            memory_mib INTEGER NOT NULL,
            processes INTEGER NOT NULL,
            max_attempts INTEGER NOT NULL,
            ordering_key TEXT,
            idempotency_key TEXT,
            scheduled_for INTEGER,
            state TEXT NOT NULL,
            due_at INTEGER NOT NULL,
            created_at INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            generation INTEGER NOT NULL DEFAULT 0,
            lease_owner TEXT,
            lease_expires_at INTEGER,
            cancel_requested INTEGER NOT NULL DEFAULT 0,
            started_at INTEGER,
            finished_at INTEGER,
            active_key TEXT,
            result TEXT,
            error TEXT
        )
        """,
        # One unfinished, started job per tenant and ordering key.
        "CREATE UNIQUE INDEX fairlane_jobs_active ON fairlane_jobs (tenant, active_key)",
        "CREATE INDEX fairlane_jobs_urgent"
        " ON fairlane_jobs (state, lane, tenant, priority DESC, sequence)",
        "CREATE INDEX fairlane_jobs_oldest ON fairlane_jobs (state, lane, tenant, sequence)",
        "CREATE INDEX fairlane_jobs_ordered"
        " ON fairlane_jobs (tenant, ordering_key, state, sequence)",
        "CREATE INDEX fairlane_jobs_due ON fairlane_jobs (state, due_at, sequence)",
        "CREATE INDEX fairlane_jobs_leased ON fairlane_jobs (state, lease_expires_at, sequence)",
        """
        CREATE TABLE fairlane_tenants (
            tenant TEXT NOT NULL,
            lane TEXT NOT NULL,
            last_started_at INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (tenant, lane)
        ) WITHOUT ROWID
        """,
        "CREATE INDEX fairlane_tenants_turn ON fairlane_tenants (lane, last_started_at, tenant)",
        """
        CREATE TABLE fairlane_idempotency_keys (
            tenant TEXT NOT NULL,
            kind TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            fingerprint TEXT NOT NULL,
            job_id TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (tenant, kind, idempotency_key)
        ) WITHOUT ROWID
        """,
    ),
}


class SqliteStore(SqlStore):
    """Keeps jobs in one SQLite file, using a bounded set of connections and threads."""

    def __init__(
        self,
        path: Path,
        *,
        pool_size: int,
        busy_timeout_seconds: float,
        clock: Clock | None = None,
    ) -> None:
        super().__init__(clock)
        self._path = path
        self._busy_timeout = busy_timeout_seconds
        self._threads = ThreadPoolExecutor(pool_size, thread_name_prefix="fairlane-sqlite")
        self._slots = asyncio.Semaphore(pool_size)
        self._idle: list[sqlite3.Connection] = []

    @override
    async def migrate(self) -> None:
        async with self._lend() as connection:
            await self._call(lambda: _use_write_ahead_log(connection, self._busy_timeout))
            await self._call(lambda: _migrate(connection))

    @override
    async def close(self) -> None:
        while self._idle:
            self._idle.pop().close()
        self._threads.shutdown()

    @override
    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Session]:
        async with self._lend() as connection:
            yield _PooledSession(self, connection)

    @override
    @asynccontextmanager
    async def _write(self) -> AsyncIterator[Session]:
        async with self._lend() as connection:
            # Taking the write lock first means a transaction never fails half way through.
            await self._call(lambda: connection.execute("BEGIN IMMEDIATE"))
            try:
                yield _PooledSession(self, connection)
                await self._call(connection.commit)
            finally:
                if connection.in_transaction:
                    await self._call(connection.rollback)

    @override
    def _join(self, connection: object) -> Session:
        if not isinstance(connection, sqlite3.Connection):
            raise ConfigurationError("The SQLite backend joins a sqlite3.Connection.")
        if connection.isolation_level is None and not connection.in_transaction:
            raise ConfigurationError(
                "This connection commits every statement on its own. Run BEGIN before enqueueing."
            )
        return _CallerSession(connection)

    @override
    async def _database_now(self, session: Session) -> int:
        # The file and the process share one host clock.
        return time.time_ns() // 1000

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
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> Row:
        rows = await session.rows(
            "SELECT fingerprint, job_id FROM fairlane_idempotency_keys"
            " WHERE tenant = ? AND kind = ? AND idempotency_key = ?",
            tenant,
            kind,
            key,
        )
        return rows[0]

    @override
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        """Do nothing: the single writer already commits jobs in sequence order."""

    @asynccontextmanager
    async def _lend(self) -> AsyncIterator[sqlite3.Connection]:
        async with self._slots:
            connection = self._idle.pop() if self._idle else await self._call(self._connect)
            try:
                yield connection
            finally:
                self._idle.append(connection)

    async def _call[T](self, work: Callable[[], T]) -> T:
        """Run blocking work on a thread and wait for it to end even when cancelled.

        A cancelled caller must not hand its connection back while a thread still uses it.
        """
        future = asyncio.get_running_loop().run_in_executor(self._threads, _translated, work)
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            await asyncio.wait([future])
            raise

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self._path, timeout=self._busy_timeout, isolation_level=None, check_same_thread=False
        )
        connection.execute("PRAGMA synchronous = FULL")
        return connection


class _PooledSession:
    """A store connection, used from the store's threads."""

    def __init__(self, store: SqliteStore, connection: sqlite3.Connection) -> None:
        self._store = store
        self._connection = connection

    async def run(self, sql: str, *values: object) -> int:
        return await self._store._call(lambda: _run(self._connection, sql, values))

    async def rows(self, sql: str, *values: object) -> list[Row]:
        return await self._store._call(lambda: _rows(self._connection, sql, values))


class _CallerSession:
    """A caller's connection, used on the caller's thread as sqlite3 requires."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    async def run(self, sql: str, *values: object) -> int:
        return _translated(lambda: _run(self._connection, sql, values))

    async def rows(self, sql: str, *values: object) -> list[Row]:
        return _translated(lambda: _rows(self._connection, sql, values))


def _run(connection: sqlite3.Connection, sql: str, values: tuple[object, ...]) -> int:
    return connection.execute(*expand(sql, values)).rowcount


def _rows(connection: sqlite3.Connection, sql: str, values: tuple[object, ...]) -> list[Row]:
    cursor = connection.cursor()
    cursor.row_factory = None  # A caller's connection may have its own row type.
    cursor.execute(*expand(sql, values))
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor]


def _translated[T](work: Callable[[], T]) -> T:
    with _store_errors():
        return work()


@contextmanager
def _store_errors() -> Iterator[None]:
    try:
        yield
    except sqlite3.OperationalError as exc:
        if exc.sqlite_errorcode & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise StoreBusyError("SQLite stayed locked by another writer.") from exc
        raise StoreError(f"SQLite could not complete the operation: {exc}") from exc
    except sqlite3.DatabaseError as exc:
        if exc.sqlite_errorcode in _DUPLICATE_ROW:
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
            if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)
        else:
            return


def _migrate(connection: sqlite3.Connection) -> None:
    """Apply missing versions in one transaction, so an interrupted upgrade leaves no trace."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS fairlane_schema (version INTEGER NOT NULL PRIMARY KEY)"
        )
        row = connection.execute("SELECT MAX(version) FROM fairlane_schema").fetchone()
        current = row[0] or 0
        if current > SCHEMA_VERSION:
            raise SchemaError(current, SCHEMA_VERSION)
        for version in range(current + 1, SCHEMA_VERSION + 1):
            for statement in _MIGRATIONS[version]:
                connection.execute(statement)
            connection.execute("INSERT INTO fairlane_schema (version) VALUES (?)", (version,))
        connection.commit()
    finally:
        if connection.in_transaction:
            connection.rollback()
