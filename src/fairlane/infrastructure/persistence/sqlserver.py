"""Job storage in SQL Server 2019 or newer, and in Azure SQL Database.

Statements read committed data and take the row locks they need, whether or not the database uses
row versioning. No database setting is changed. SQL Server has no notifications that fit, so
workers in other processes find work by polling.
"""

import asyncio
import re
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from hashlib import sha256
from inspect import iscoroutinefunction
from typing import Any, Final, cast, override
from urllib.parse import parse_qsl, unquote, urlsplit

import mssql_python

from fairlane._finish import finish
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.jobs.ports import Clock
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    FairlaneError,
    IdempotencyKeyBusyError,
    StoreBusyError,
    StoreConflictError,
    StoreError,
)
from fairlane.infrastructure.persistence.blocking_pool import BlockingPool, Lent
from fairlane.infrastructure.persistence.gate import ConnectionGate
from fairlane.infrastructure.persistence.locking import (
    claimable_jobs,
    due_jobs,
    held_jobs,
    limited_tenants,
    lost_job,
)
from fairlane.infrastructure.persistence.schema import TypeNames
from fairlane.infrastructure.persistence.sql_base import (
    MissingTablesError,
    Row,
    Session,
    Then,
    expand,
)
from fairlane.infrastructure.persistence.sql_store import (
    SqlStore,
)

DEFAULT_PORT: Final = 1433
OLDEST_SERVER: Final = 15
"""The major version of SQL Server 2019."""
AZURE_EDITIONS: Final = (5, 8)
"""Azure SQL Database and Managed Instance, whose version number does not follow the product's."""
URL_OPTIONS: Final = {
    "encrypt": "Encrypt",
    "trust_server_certificate": "TrustServerCertificate",
    "authentication": "Authentication",
}

MOST_UNITS: Final = 4000
"""The longest NVARCHAR that is not NVARCHAR(MAX), in UTF-16 units."""

# Server error numbers, from the SQL Server error reference.
_LOCK_TIMEOUT: Final = 1222
_NO_SUCH_TABLE_OR_COLUMN: Final = (208, 207)
_TIMEOUT_STATES: Final = ("HYT00", "HYT01")
_TOO_LATE: Final = "SQL Server could not serve the request in time."
_UNREACHABLE: Final = "08001"
_LINK_FAILURE: Final = "08"
"""How the state of every error about the connection itself begins."""
_EXACT: Final = "COLLATE Latin1_General_100_BIN2"
_BY_ID: Final = "FORCESEEK (fairlane_jobs_id (id))"
"""Finds chosen jobs by their ids. Otherwise the server may read, and lock, every job there is."""
MOST_ROWS: Final = 64
"""Rows whose statements are sent together, a power of two. A request holds 2,100 values."""
_TABLE: Final = re.compile(r"\b(?:FROM|JOIN) fairlane_\w+(?: [a-z]\b)?")
"""A table that a query reads, with its alias."""
_LOCK_WAIT_OVER: Final = -1
_LOCK_DEADLOCK: Final = -3
"""Returned by sp_getapplock, which leaves the transaction as it was."""


class SqlServerPool(BlockingPool[Any]):
    """A pool an application can share with Fairlane."""

    def __init__(self, url: str, *, size: int, wait_seconds: float) -> None:
        self.wait_milliseconds = int(wait_seconds * 1000)
        options = connection_string(url)

        def connect() -> Any:
            connection = mssql_python.connect(options, timeout=max(1, int(wait_seconds)))
            try:
                _require_supported_server(connection)
                with connection.cursor() as cursor:
                    cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                    cursor.execute(f"SET LOCK_TIMEOUT {self.wait_milliseconds}")
                connection.commit()
            except BaseException:
                connection.close()
                raise
            return connection

        super().__init__(connect, size=size)

    @override
    def is_lost(self, error: BaseException) -> bool:
        # The driver does not always refuse to roll back on a connection that is gone.
        state = error.sqlstate if isinstance(error, mssql_python.Error) else None
        return state is not None and state.startswith(_LINK_FAILURE)


def connection_string(url: str) -> str:
    """Turn ``sqlserver://user:password@host:port/database?encrypt=yes`` into driver options."""
    parts = urlsplit(url)
    database = unquote(parts.path.removeprefix("/"))
    if not parts.hostname or not database:
        raise ConfigurationError(
            "A SQL Server URL looks like sqlserver://user:password@host:1433/database."
        )
    options = {"Server": f"tcp:{parts.hostname},{parts.port or DEFAULT_PORT}", "Database": database}
    if parts.username:
        options |= {"UID": unquote(parts.username), "PWD": unquote(parts.password or "")}
    for name, value in parse_qsl(parts.query):
        if name not in URL_OPTIONS:
            raise ConfigurationError(
                f"Unknown SQL Server option {name!r}. Use: {', '.join(URL_OPTIONS)}."
            )
        options[URL_OPTIONS[name]] = value
    return "".join(f"{name}={_quoted(value)};" for name, value in options.items())


def _quoted(value: str) -> str:
    """Wrap a value in braces, so that no character in it can start another option."""
    return "{" + value.replace("}", "}}") + "}"


class SqlServerStore(SqlStore):
    """Keeps jobs in a SQL Server database."""

    types = TypeNames(
        sequence="BIGINT IDENTITY(1, 1) NOT NULL PRIMARY KEY",
        code=f"NVARCHAR(64) {_EXACT}",
        name=f"NVARCHAR(100) {_EXACT}",
        key=f"NVARCHAR(200) {_EXACT}",
        text=f"NVARCHAR(MAX) {_EXACT}",
        number="INT",
        instant="BIGINT",
        where_active="WHERE active_key IS NOT NULL",
        where_owned="WHERE owner IS NOT NULL",
        of_jobs=" ON fairlane_jobs",
    )
    newest_jobs_hint = " WITH (INDEX (fairlane_jobs_newest))"
    paged = " OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
    clock = "DATEDIFF_BIG(MICROSECOND, '1970-01-01', SYSUTCDATETIME())"
    claimable_jobs = claimable_jobs(hint=f" WITH (UPDLOCK, READPAST, ROWLOCK, {_BY_ID})")
    held_jobs = held_jobs(hint=f" WITH (UPDLOCK, ROWLOCK, {_BY_ID})")
    due_jobs = due_jobs(hint=" WITH (UPDLOCK, READPAST, ROWLOCK)")
    lost_job = lost_job(hint=f" WITH (UPDLOCK, READPAST, ROWLOCK, {_BY_ID})")
    free_tenants = limited_tenants(hint=" WITH (UPDLOCK, READPAST, ROWLOCK)")
    # Finds the committed rows first. A lock on all rows of a tenant would wait for an application
    # that has submitted the first job of the tenant in another lane and has not committed yet.
    limited_tenants = (
        "SELECT t.tenant, t.lane"
        " FROM (SELECT tenant, lane FROM fairlane_tenants WHERE tenant IN (?)) known"
        " INNER LOOP JOIN fairlane_tenants t WITH (UPDLOCK, ROWLOCK, FORCESEEK)"
        " ON t.tenant = known.tenant AND t.lane = known.lane"
        " ORDER BY t.tenant, t.lane"
    )

    def __init__(self, pool: SqlServerPool, *, owns_pool: bool, clock: Clock | None = None) -> None:
        super().__init__(clock)
        self._pool = pool
        self._owns_pool = owns_pool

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
                f"Operation {operation.name!r} must be a plain function on SQL Server."
            )
        async with self._pool.transaction() as lent:
            value = await lent.call(
                lambda connection: cast("ResultT", function(connection, *arguments, **keywords))
            )
            if then is not None:
                await then(_PooledSession(lent), value)
            return value

    @override
    async def listen(self, wake: Callable[[], None]) -> None:
        """Return at once: workers poll."""

    @override
    async def _announce(self, session: Session) -> None:
        """Do nothing: workers poll."""

    @override
    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Session]:
        # The driver opens a transaction with the first statement, so reads end theirs too.
        async with self._write() as session:
            yield session

    @override
    @asynccontextmanager
    async def _read_queue(self) -> AsyncIterator[Session]:
        # Without row versions a read waits for every row that an open transaction has changed.
        with _store_errors():
            async with self._pool.transaction() as lent:
                yield _QueueSession(lent)

    @override
    @asynccontextmanager
    async def _write(self, *, urgent: bool = False) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.transaction(urgent=urgent) as lent:
                yield _PooledSession(lent)

    @override
    def _join_driver(self, connection: object) -> Session:
        if not isinstance(connection, mssql_python.Connection):
            raise ConfigurationError("The SQL Server backend joins an mssql_python connection.")
        if connection.autocommit:
            raise ConfigurationError(
                "This connection commits every statement on its own. Turn autocommit off first."
            )
        return _CallerSession(connection)

    @override
    @asynccontextmanager
    async def _undone_if_refused(self, session: Session) -> AsyncIterator[None]:
        """Use a savepoint: going back to it releases the row locks taken since."""
        # The driver begins a transaction with the first read of a table, and a savepoint needs one.
        await session.rows("SELECT MAX(version) AS version FROM fairlane_schema")
        await session.run("SAVE TRANSACTION fairlane_action")
        try:
            yield
        except StoreError:
            raise  # The server may have ended the transaction. The caller has to roll back.
        except FairlaneError:
            await session.run("ROLLBACK TRANSACTION fairlane_action")
            raise

    @override
    async def _prepare_database(self) -> None:
        """Nothing precedes the first migration. Each new connection checks the server."""

    @override
    @asynccontextmanager
    async def _migrating(self) -> AsyncIterator[Session]:
        async with self._write() as session:
            await self._lock(session, "schema")
            await session.run(
                "IF OBJECT_ID('fairlane_schema') IS NULL"
                " CREATE TABLE fairlane_schema (version INT NOT NULL PRIMARY KEY)"
            )
            yield session

    @override
    async def _has_schema(self, session: Session) -> bool:
        rows = await session.rows("SELECT OBJECT_ID('fairlane_schema') AS found")
        return rows[0]["found"] is not None

    @override
    def delete_from(self, table: str) -> str:
        return " ".join(("DELETE x FROM", table, "x"))

    @override
    async def _remember_tenant(self, session: Session, tenant: str, lane: str) -> None:
        # The hint releases the row at once even when the caller's isolation would keep it
        # locked, which would hold up the tenant's claims until the caller commits.
        known = await session.rows(
            "SELECT 1 AS known FROM fairlane_tenants WITH (READCOMMITTED)"
            " WHERE tenant = ? AND lane = ?",
            tenant,
            lane,
        )
        if not known:
            await self._lock(session, "tenant", tenant, lane)
            await session.run(
                "INSERT INTO fairlane_tenants (tenant, lane) SELECT ?, ? WHERE NOT EXISTS"
                " (SELECT 1 FROM fairlane_tenants WITH (READCOMMITTEDLOCK)"
                " WHERE tenant = ? AND lane = ?)",
                tenant,
                lane,
                tenant,
                lane,
            )

    @override
    async def _lock_schedules_of(self, session: Session, tenant: str) -> None:
        # An update waits for each row it looks at, so two of these would wait for each other.
        await self._lock(session, "schedules", tenant)

    @override
    async def _keep_first_key(self, session: Session, *values: object) -> bool:
        # The lock makes a concurrent submission of the same key wait here, and no other one.
        # Nothing fails, because an error would end a caller's transaction when XACT_ABORT is on.
        scope = values[:3]
        await self._lock(session, "key", *scope)
        inserted = await session.run(
            "INSERT INTO fairlane_idempotency_keys"
            " (tenant, kind, idempotency_key, fingerprint, job_id, created_at)"
            " SELECT ?, ?, ?, ?, ?, ? WHERE NOT EXISTS"
            " (SELECT 1 FROM fairlane_idempotency_keys WITH (READCOMMITTEDLOCK)"
            " WHERE tenant = ? AND kind = ? AND idempotency_key = ?)",
            *values,
            *scope,
        )
        return inserted == 1

    @override
    async def _keep_first_key_at_once(self, session: Session, *values: object) -> bool:
        if not await self._try_lock(session, "key", *values[:3], wait_milliseconds=0):
            raise IdempotencyKeyBusyError
        return await self._keep_first_key(session, *values)

    @override
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> list[Row]:
        return await session.rows(
            "SELECT fingerprint, job_id FROM fairlane_idempotency_keys WITH (READCOMMITTEDLOCK)"
            " WHERE tenant = ? AND kind = ? AND idempotency_key = ?",
            tenant,
            kind,
            key,
        )

    @override
    async def _update_jobs(
        self,
        session: Session,
        changes: str,
        values: tuple[object, ...],
        job_ids: Sequence[str],
    ) -> None:
        # For a list of ids the server may read, and lock, the jobs of other workers as well. Two
        # workers would then wait for each other.
        statement = "".join(("UPDATE fairlane_jobs SET ", changes, " WHERE id = ?"))
        await session.run_each(statement, [(*values, job_id) for job_id in job_ids])

    @override
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        await self._lock(session, "order", tenant, key)

    async def _lock(self, session: Session, *name: object) -> None:
        """Take an application lock that the server releases when the transaction ends."""
        wait = self._pool.wait_milliseconds
        if not await self._try_lock(session, *name, wait_milliseconds=wait):
            raise StoreBusyError("Another SQL Server transaction kept a lock for too long.")

    async def _try_lock(self, session: Session, *name: object, wait_milliseconds: int) -> bool:
        """Take the lock, or return False when another transaction holds it for that long."""
        digest = sha256(repr(name).encode()).hexdigest()
        rows = await session.rows(
            "SET NOCOUNT ON; DECLARE @granted INT;"
            " EXEC @granted = sp_getapplock @Resource = ?, @LockMode = 'Exclusive',"
            " @LockOwner = 'Transaction', @LockTimeout = ?;"
            " SELECT @granted AS granted;",
            f"fairlane:{digest}",
            wait_milliseconds,
        )
        granted: int = rows[0]["granted"]
        if granted == _LOCK_DEADLOCK:
            raise StoreConflictError("SQL Server refused a lock to end a deadlock.")
        if granted < 0 and granted != _LOCK_WAIT_OVER:
            raise StoreError(f"SQL Server could not give a lock (sp_getapplock {granted}).")
        return granted >= 0


class _PooledSession:
    """A pooled connection, used from its own thread."""

    def __init__(self, lent: Lent[Any]) -> None:
        self._lent = lent

    async def run(self, sql: str, *values: object) -> int:
        return await self._lent.call(lambda connection: _run(connection, sql, values))

    async def rows(self, sql: str, *values: object) -> list[Row]:
        return await self._lent.call(lambda connection: _rows(connection, sql, values))

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        await self._lent.call(lambda connection: _run_each(connection, sql, rows))


class _QueueSession(_PooledSession):
    """Reads that pass over locked rows instead of waiting for them."""

    @override
    async def rows(self, sql: str, *values: object) -> list[Row]:
        return await super().rows(
            _TABLE.sub(r"\g<0> WITH (READPAST, READCOMMITTEDLOCK)", sql), *values
        )


class _CallerSession:
    """A caller's connection, used from another thread while the caller waits.

    On the caller's own thread a wait for a lock would stop the event loop, and with it a
    transaction of the same process that holds the lock.
    """

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    async def run(self, sql: str, *values: object) -> int:
        return await self._call(lambda: _run(self._connection, sql, values))

    async def rows(self, sql: str, *values: object) -> list[Row]:
        # The caller's isolation could keep every row that is read locked until the commit.
        if " WITH (" not in sql:
            sql = _TABLE.sub(r"\g<0> WITH (READCOMMITTED)", sql)
        return await self._call(lambda: _rows(self._connection, sql, values))

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        await self._call(lambda: _run_each(self._connection, sql, rows))

    async def _call[T](self, work: Callable[[], T]) -> T:
        # A thread of its own: waiting callers could take every thread that the process shares.
        with _store_errors(), ThreadPoolExecutor(1, thread_name_prefix="fairlane-caller") as thread:
            return await finish(asyncio.get_running_loop().run_in_executor(thread, work))


def _statement(sql: str, values: Sequence[object]) -> tuple[str, list[object]]:
    """Use the paging words of SQL Server, which has no LIMIT, and keep the lock on a job's id.

    An update finds a job through the index of ids and lets go of that entry at once. A second
    update in the same transaction needs it again, and would deadlock with another writer that
    took it in between and waits for the row.
    """
    text, flat = expand(sql, values)
    text = text.replace("UPDATE fairlane_jobs SET", "UPDATE fairlane_jobs WITH (UPDLOCK) SET")
    return text.replace("LIMIT ?", "OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY"), flat


def _sizes(values: Sequence[object]) -> list[tuple[int, int, int]]:
    """Declare the same types whatever the values are.

    The driver would otherwise size each parameter by its value, and SQL Server would plan a
    statement again for every new length of a name. It would also convert plain ASCII text itself,
    which on macOS ends the process when two threads do it at once.
    """
    return [
        (mssql_python.SQL_BIGINT, 0, 0)
        if isinstance(value, int)
        else (mssql_python.SQL_WVARCHAR, _length(value), 0)
        for value in values
    ]


def _length(value: object) -> int:
    """Return the length to declare for a text, where 0 stands for NVARCHAR(MAX)."""
    return 0 if isinstance(value, str) and _units(value) > MOST_UNITS else MOST_UNITS


def _units(text: str) -> int:
    return len(text.encode("utf-16-le", "surrogatepass")) // 2


def _run(connection: Any, sql: str, values: Sequence[object]) -> int:
    text, flat = _statement(sql, values)
    with connection.cursor() as cursor:
        cursor.setinputsizes(_sizes(flat))
        cursor.execute(text, *flat)
        return cast("int", cursor.rowcount)


def _run_each(connection: Any, sql: str, rows: Sequence[Sequence[object]]) -> None:
    """Send the statements of several rows together.

    The driver's own way for several rows takes many times the processor time of a small group.
    Groups come in few sizes, because SQL Server plans each size once. Without the row counts, an
    error in any of the statements is raised.
    """
    size, start = MOST_ROWS, 0
    while start < len(rows):
        while size > len(rows) - start:
            size //= 2
        group = rows[start : start + size]
        statements = ";".join([sql] * size)
        _run(connection, f"SET NOCOUNT ON;{statements}", [v for values in group for v in values])
        start += size


def _rows(connection: Any, sql: str, values: Sequence[object]) -> list[Row]:
    text, flat = _statement(sql, values)
    with connection.cursor() as cursor:
        cursor.setinputsizes(_sizes(flat))
        cursor.execute(text, *flat)
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def _require_supported_server(connection: Any) -> None:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS INT),"
            " CAST(SERVERPROPERTY('EngineEdition') AS INT)"
        )
        version, edition = cursor.fetchone()
    if edition not in AZURE_EDITIONS and version < OLDEST_SERVER:
        raise ConfigurationError(
            f"Fairlane needs SQL Server 2019 (version {OLDEST_SERVER}) or newer. "
            f"This server is version {version}."
        )


@contextmanager
def _store_errors() -> Iterator[None]:
    try:
        yield
    except mssql_python.Error as exc:
        raise _translated(exc) from exc


_MEANINGS: Final[dict[object, tuple[type[StoreError], str]]] = {
    **dict.fromkeys((2601, 2627), (DuplicateRowError, "SQL Server refused a duplicate row.")),
    **dict.fromkeys(
        (1205, 3960),
        (StoreConflictError, "SQL Server undid a transaction that met another one."),
    ),
    _LOCK_TIMEOUT: (StoreBusyError, _TOO_LATE),
    **dict.fromkeys(
        (229, 230, 262),
        (StoreError, "SQL Server refused the operation. Its user lacks a right for it."),
    ),
    # A login whose database does not exist is refused with the first of them too.
    **dict.fromkeys(
        (18456, 4060),
        (
            StoreError,
            "SQL Server refused the login. Check the user, the password and the database in the "
            "URL.",
        ),
    ),
}
"""What the errors of the server mean, by their number in the SQL Server error reference."""


def _translated(error: Any) -> StoreError:
    if error.native_error in _NO_SUCH_TABLE_OR_COLUMN:
        return MissingTablesError()
    if error.native_error in _MEANINGS:
        kind, message = _MEANINGS[error.native_error]
        return kind(message)
    if error.sqlstate in _TIMEOUT_STATES:
        return StoreBusyError(_TOO_LATE)
    if error.sqlstate == _UNREACHABLE:
        return StoreError(
            f"SQL Server cannot be reached (error {error.native_error}). Check that it runs, and "
            "the host, the port and the options in the URL."
        )
    return StoreError(
        f"SQL Server could not complete the operation (error {error.native_error}, "
        f"state {error.sqlstate})."
    )
