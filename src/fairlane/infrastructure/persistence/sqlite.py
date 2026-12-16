"""Job storage in a SQLite file.

SQLite allows one writer at a time. Writers wait for each other up to the busy timeout, and
readers are never blocked because the file uses write-ahead logging.
"""

import sqlite3
import time
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from inspect import iscoroutinefunction
from typing import Final, cast, override

from fairlane.domain.jobs.operations import Access, Operation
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
from fairlane.infrastructure.persistence.sqlite_pool import SqlitePool

# Taking the write lock first means a write transaction never fails half way through.
_WRITE: Final = "BEGIN IMMEDIATE"
_READ: Final = "BEGIN"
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
            attempt_limit INTEGER NOT NULL,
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
        CREATE TABLE fairlane_history (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL,
            tenant TEXT NOT NULL,
            at INTEGER NOT NULL,
            event TEXT NOT NULL,
            generation INTEGER NOT NULL,
            attempt INTEGER NOT NULL,
            actor TEXT NOT NULL,
            note TEXT,
            started_at INTEGER
        )
        """,
        "CREATE INDEX fairlane_history_job ON fairlane_history (job_id, sequence)",
        """
        CREATE TABLE fairlane_steps (
            job_id TEXT NOT NULL,
            name TEXT NOT NULL,
            started_at INTEGER NOT NULL,
            finished_at INTEGER,
            result TEXT,
            PRIMARY KEY (job_id, name)
        ) WITHOUT ROWID
        """,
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
    """Keeps jobs in one SQLite file."""

    def __init__(self, pool: SqlitePool, *, owns_pool: bool, clock: Clock | None = None) -> None:
        super().__init__(clock)
        self._pool = pool
        self._owns_pool = owns_pool

    @override
    async def migrate(self) -> None:
        async with self._pool.lend() as connection:
            await self._pool.call(lambda: _upgrade(connection, self._pool.busy_timeout_seconds))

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

        async with self._pool.transaction(_WRITE if writes else _READ) as connection:
            return await self._pool.call(lambda: work(connection))

    @override
    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.lend() as connection:
                yield _PooledSession(self._pool, connection)

    @override
    @asynccontextmanager
    async def _write(self, *, urgent: bool = False) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.transaction(_WRITE, urgent=urgent) as connection:
                yield _PooledSession(self._pool, connection)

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


class _PooledSession:
    """A pooled connection, used from the pool's threads."""

    def __init__(self, pool: SqlitePool, connection: sqlite3.Connection) -> None:
        self._pool = pool
        self._connection = connection

    async def run(self, sql: str, *values: object) -> int:
        return await self._pool.call(lambda: _run(self._connection, sql, values))

    async def rows(self, sql: str, *values: object) -> list[Row]:
        return await self._pool.call(lambda: _rows(self._connection, sql, values))


class _CallerSession:
    """A caller's connection, used on the caller's thread as sqlite3 requires."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    async def run(self, sql: str, *values: object) -> int:
        with _store_errors():
            return _run(self._connection, sql, values)

    async def rows(self, sql: str, *values: object) -> list[Row]:
        with _store_errors():
            return _rows(self._connection, sql, values)


def _run(connection: sqlite3.Connection, sql: str, values: tuple[object, ...]) -> int:
    return connection.execute(*expand(sql, values)).rowcount


def _rows(connection: sqlite3.Connection, sql: str, values: tuple[object, ...]) -> list[Row]:
    cursor = connection.cursor()
    cursor.row_factory = None  # A caller's connection may have its own row type.
    cursor.execute(*expand(sql, values))
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor]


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


def _upgrade(connection: sqlite3.Connection, wait_seconds: float) -> None:
    with _store_errors():
        _use_write_ahead_log(connection, wait_seconds)
        _migrate(connection)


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
