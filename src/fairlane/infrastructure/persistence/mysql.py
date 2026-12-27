"""Job storage in MySQL 8 with InnoDB.

Transactions the store owns run at read committed, so each statement sees what other workers
have committed and InnoDB locks only the rows it changes. Names compare by their exact code
points. MySQL has no notifications: workers in other processes find work by polling.
"""

import asyncio
import ssl
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from hashlib import sha256
from inspect import isawaitable
from typing import Any, Final, cast, override
from urllib.parse import parse_qsl, unquote, urlsplit

import asyncmy
from asyncmy import errors as mysql_errors
from asyncmy.connection import Connection
from asyncmy.cursors import Cursor
from asyncmy.pool import Pool

from fairlane.domain.jobs.entities import Job
from fairlane.domain.jobs.operations import Access, Operation
from fairlane.domain.jobs.ports import Clock
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    IdempotencyKeyBusyError,
    JobNotFoundError,
    StoreBusyError,
    StoreConflictError,
    StoreError,
)
from fairlane.infrastructure.persistence.gate import CLOSED_POOL, ConnectionGate, OneLoop
from fairlane.infrastructure.persistence.locking import (
    FREE_ROWS,
    claimable_jobs,
    due_jobs,
    held_jobs,
    limited_tenants,
    lost_job,
    waiting_tenants,
)
from fairlane.infrastructure.persistence.schema import TypeNames
from fairlane.infrastructure.persistence.silent_server import end_when_silent
from fairlane.infrastructure.persistence.sql_base import (
    MissingTablesError,
    ReadOnlyServerError,
    Row,
    Session,
    Then,
    expand,
)
from fairlane.infrastructure.persistence.sql_store import (
    SqlStore,
)
from fairlane.infrastructure.persistence.sqlalchemy_connection import SharedDriver

# Server error numbers, from the MySQL error reference.
DATABASE_REFUSED: Final = 1044
LOGIN_REFUSED: Final = 1045
NO_SUCH_DATABASE: Final = 1049
TABLE_EXISTS: Final = 1050
DUPLICATE_COLUMN_NAME: Final = 1060
DUPLICATE_INDEX_NAME: Final = 1061
DUPLICATE_ROW: Final = 1062
NO_SUCH_INDEX: Final = 1091
LOCK_WAIT_TIMEOUT: Final = 1205
DEADLOCK: Final = 1213
READ_ONLY: Final = (1290, 1836)
UNREACHABLE: Final = 2003
NO_SUCH_TABLE: Final = 1146
NO_SUCH_COLUMN: Final = 1054
LOGIN_PLUGIN_MISSING: Final = 1524
"""MySQL 8.4 also answers this for a user that does not exist."""
LOCKED_ROW: Final = 3572
"""A locking read with NOWAIT met a row that another transaction holds."""

RIGHT_MISSING: Final = (1142, 1143, 1227)
NO_FREE_CONNECTION: Final = (1040, 1203, 1226)
KEY_RETRIEVAL_REFUSED: Final = 2061
"""Raised by the driver itself, before it sends a password over an open connection."""

DEFAULT_PORT: Final = 3306
URL_SWITCHES: Final = ("encrypt", "allow_public_key_retrieval")
AUTHORITY_FILE: Final = "ca_file"
ORDERING_LOCKS: Final = 512
"""Rows that stand for ordering keys. Keys that share one only wait for each other's commit."""
_BY_ID: Final = " FORCE INDEX (fairlane_jobs_id)"
"""Finds chosen jobs by their ids. Otherwise the server may read, and lock, every waiting job."""
_KEY: Final = (
    "SELECT fingerprint, job_id FROM fairlane_idempotency_keys"
    " WHERE tenant = ? AND kind = ? AND idempotency_key = ?"
)
_WAIT_BRIEFLY: Final = (
    "SET @fairlane_lock_wait = @@SESSION.innodb_lock_wait_timeout,"
    " SESSION innodb_lock_wait_timeout = 1"
)
"""Shortens how long a statement waits for a lock to the least that MySQL accepts."""
_WAIT_AS_BEFORE: Final = "SET SESSION innodb_lock_wait_timeout = @fairlane_lock_wait"
_EXACT: Final = "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"


class MysqlPool:
    """Opens an asyncmy pool on first use, or uses one the application owns."""

    def __init__(
        self, url: str, *, size: int, wait_seconds: float, pool: Pool | None = None
    ) -> None:
        self._options = connection_options(url)
        self.wait_seconds = wait_seconds
        self._given = pool
        self._pool = pool
        self.gate = ConnectionGate(size if pool is None else pool.maxsize)
        self._opening = asyncio.Lock()
        self._loop = OneLoop()
        self._closed = False

    @asynccontextmanager
    async def lend(self, *, urgent: bool = False) -> AsyncIterator[Connection]:
        """Lend a connection. The pool discards one that comes back inside a transaction."""
        async with self.gate.enter(urgent=urgent):
            pool = await self._open()
            try:
                async with asyncio.timeout(self.wait_seconds):
                    connection = await pool.acquire()
            except RuntimeError as exc:
                raise StoreError(CLOSED_POOL) from exc
            try:
                if self._given is None:
                    # The driver has no public way to its transport, and none to prepare a new one.
                    end_when_silent(getattr(connection, "_transport", None))
                yield connection
            except ReadOnlyServerError:
                connection.close()
                raise
            finally:
                pool.release(connection)

    @asynccontextmanager
    async def transaction(
        self, *, urgent: bool = False, read_only: bool = False
    ) -> AsyncIterator[Connection]:
        async with (
            self.lend(urgent=urgent) as connection,
            _transaction(connection, read_only=read_only),
        ):
            yield connection

    @property
    def has_room(self) -> bool:
        """Whether a connection can be lent without waiting for another one to come back."""
        pool = self._pool
        in_pool = pool is None or pool.freesize > 0 or pool.size < pool.maxsize
        return in_pool and not self.gate.full

    async def close(self) -> None:
        if self._given is not None:
            return
        self._closed = True
        if self._pool is not None:
            self._loop.check()
            self._pool.close()
            await self._pool.wait_closed()

    async def _open(self) -> Pool:
        self._loop.check()
        self._require_open()
        async with self._opening:
            self._require_open()
            if self._pool is None:
                lock_wait = max(1, int(self.wait_seconds))  # MySQL accepts whole seconds only.
                pool = await asyncmy.create_pool(
                    minsize=0,
                    maxsize=self.gate.size,
                    autocommit=True,
                    charset="utf8mb4",
                    connect_timeout=self.wait_seconds,
                    init_command=f"SET innodb_lock_wait_timeout = {lock_wait}",
                    **self._options,
                )
                if self._closed:
                    pool.close()
                    await pool.wait_closed()
                    raise StoreError(CLOSED_POOL)
                self._pool = pool
        pool = self._pool
        if pool is None:
            raise StoreError(CLOSED_POOL)
        return pool

    def _require_open(self) -> None:
        if self._closed:
            raise StoreError(CLOSED_POOL)


def connection_options(url: str) -> dict[str, Any]:
    """Split ``mysql://user:password@host:port/database?encrypt=yes`` into driver options."""
    parts = urlsplit(url)
    database = unquote(parts.path.removeprefix("/"))
    if not parts.hostname or not database:
        raise ConfigurationError("A MySQL URL looks like mysql://user:password@host:3306/database.")
    options = dict(parse_qsl(parts.query, keep_blank_values=True))
    authority = options.pop(AUTHORITY_FILE, None)
    if unknown := options.keys() - URL_SWITCHES or set(options.values()) - {"yes", "no"}:
        raise ConfigurationError(
            f"A MySQL URL accepts {' and '.join(URL_SWITCHES)} with yes or no, and "
            f"{AUTHORITY_FILE} with a path. It has {', '.join(sorted(unknown))}."
        )
    encrypted = options.get("encrypt") == "yes"
    if authority is not None and not encrypted:
        raise ConfigurationError(f"{AUTHORITY_FILE} in a MySQL URL also needs encrypt=yes.")
    encryption: dict[str, Any] = {}
    if encrypted:
        encryption["ssl"] = _tls(authority)
    if options.get("allow_public_key_retrieval") == "yes":
        encryption["allow_public_key_retrieval"] = True
    return encryption | {
        "host": parts.hostname,
        "port": parts.port or DEFAULT_PORT,
        "user": unquote(parts.username or ""),
        "password": unquote(parts.password or ""),
        "database": database,
    }


def _tls(authority: str | None) -> ssl.SSLContext:
    """Encrypt and check who the server is, by the system's authorities or the one in a file."""
    try:
        return ssl.create_default_context(cafile=authority)
    except OSError as exc:
        raise ConfigurationError(
            f"The {AUTHORITY_FILE} of the MySQL URL, {authority!r}, is not a readable certificate."
        ) from exc


def _in_transaction(connection: Connection) -> bool:
    """Tell whether writes wait for a commit. Without autocommit the next one opens it itself."""
    return not connection.get_autocommit() or bool(connection.get_transaction_status())


class MysqlStore(SqlStore):
    """Keeps jobs in a MySQL database."""

    types = TypeNames(
        sequence="BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY",
        code=f"VARCHAR(64) {_EXACT}",
        name=f"VARCHAR(100) {_EXACT}",
        key=f"VARCHAR(200) {_EXACT}",
        text=f"LONGTEXT {_EXACT}",
        number="INT",
        instant="BIGINT",
        keyed_table="ENGINE=InnoDB",
        table="ENGINE=InnoDB",
        of_jobs=" ON fairlane_jobs",
        extra=(
            "CREATE TABLE fairlane_ordering_locks (slot INT NOT NULL PRIMARY KEY) ENGINE=InnoDB",
            "INSERT IGNORE INTO fairlane_ordering_locks (slot) WITH RECURSIVE numbers (n) AS"
            " (SELECT 1 UNION ALL SELECT n + 1 FROM numbers"
            " WHERE n < :slots) SELECT n FROM numbers".replace(":slots", str(ORDERING_LOCKS)),
        ),
    )
    clock = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6))"
    given_time = "?"
    claimable_jobs = claimable_jobs(hint=_BY_ID, lock=" FOR UPDATE OF j SKIP LOCKED")
    held_jobs = held_jobs(hint=_BY_ID, lock=" FOR UPDATE")
    due_jobs = due_jobs(lock=FREE_ROWS)
    lost_job = lost_job(hint=_BY_ID, lock=FREE_ROWS)
    free_tenants = limited_tenants(lock=FREE_ROWS)
    # Finds the committed rows first. A lock on all rows of a tenant would wait for an application
    # that has submitted the first job of the tenant in another lane and has not committed yet.
    limited_tenants = (
        "SELECT /*+ NO_MERGE(known) */ t.tenant, t.lane"
        " FROM (SELECT tenant, lane FROM fairlane_tenants WHERE tenant IN (?)) known"
        " STRAIGHT_JOIN fairlane_tenants t ON t.tenant = known.tenant AND t.lane = known.lane"
        " ORDER BY t.tenant, t.lane FOR UPDATE OF t"
    )
    # Otherwise MySQL may read the table by age and pass every finished job that is still kept.
    oldest_job_hint = " FORCE INDEX (fairlane_jobs_oldest)"
    newest_jobs_hint = " FORCE INDEX (fairlane_jobs_newest)"
    owned_jobs_hint = " FORCE INDEX (fairlane_jobs_owned)"
    # Otherwise MySQL collects the tenants of every waiting job first, or reads all of them again
    # for each tenant.
    waiting_tenants = waiting_tenants(hint="/*+ NO_SEMIJOIN() */", index=oldest_job_hint)
    sqlalchemy_driver = SharedDriver("mysql+asyncmy", in_transaction=_in_transaction)

    def __init__(self, pool: MysqlPool, *, clock: Clock | None = None) -> None:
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
        *,
        then: Then[ResultT] | None = None,
    ) -> ResultT:
        read_only = operation.access is Access.READ
        async with self._pool.transaction(read_only=read_only) as connection:
            result = operation.function(connection, *arguments, **keywords)
            if not isawaitable(result):
                raise ConfigurationError(
                    f"Operation {operation.name!r} must be an async function on MySQL."
                )
            value = cast("ResultT", await result)
            if then is not None:
                await then(_Session(connection), value)
            return value

    @override
    async def listen(self, wake: Callable[[], None]) -> None:
        """Return at once: MySQL has no notifications."""

    @override
    async def _announce(self, session: Session) -> None:
        """Do nothing: MySQL has no notifications."""

    @override
    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.transaction(read_only=True) as connection:
                yield _Session(connection)

    @override
    @asynccontextmanager
    async def _write(self, *, urgent: bool = False) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.transaction(urgent=urgent) as connection:
                yield _Session(connection)

    @override
    def _join_driver(self, connection: object) -> Session:
        if not isinstance(connection, Connection):
            raise ConfigurationError(
                "The MySQL backend joins an asyncmy connection, or a SQLAlchemy "
                "AsyncSession or AsyncConnection that uses mysql+asyncmy."
            )
        if not _in_transaction(connection):
            raise ConfigurationError(
                "This connection commits every statement on its own. Call connection.begin() first."
            )
        return _CallerSession(connection)

    @override
    async def _lock_for_caller(
        self, session: Session, job_id: str, tenant: str | None, check: Callable[[Job], None]
    ) -> tuple[int, Job]:
        """Check the job on a connection of the store, and hand its lock over to the caller.

        The caller may read from an older snapshot, and InnoDB keeps a row locked even after a
        return to a savepoint. So a shared lock of the store keeps workers away from the job from
        the check on, until the caller has a shared lock of its own.
        """
        mine = await self._job_rows(session, job_id, tenant)
        with _store_errors():
            async with self._pool.lend() as connection:
                own = _Session(connection)
                async with _transaction(connection, read_only=True):
                    stored = await self._job_rows(own, job_id, tenant)
                changed_here = mine and (not stored or mine[0]["revision"] > stored[0]["revision"])
                if stored and not changed_here:
                    # Two callers with a shared lock each would wait for each other.
                    async with _named_lock(own, f"fairlane:{job_id}", self._pool.wait_seconds):
                        async with _transaction(connection):
                            rows = await self._job_rows(own, job_id, tenant, lock=" FOR SHARE")
                            if not rows:
                                raise JobNotFoundError(job_id, tenant=tenant)
                            check((await self._as_jobs(own, rows))[0])
                            await self._job_rows(session, job_id, tenant, lock=" FOR SHARE")
                        return await self._lock_job(session, job_id, tenant, check)
        # The caller's transaction submitted or changed the job, so it has the lock already.
        return await super()._lock_for_caller(session, job_id, tenant, check)

    @override
    async def _unfinished_steps(self, session: Session, job_id: str) -> list[str]:
        if not isinstance(session, _CallerSession):
            return await super()._unfinished_steps(session, job_id)
        # The caller's snapshot may be older than the steps, and a locking read would also keep
        # other jobs from recording theirs.
        async with self._read() as own:
            return await super()._unfinished_steps(own, job_id)

    @override
    async def _prepare_database(self) -> None:
        """Nothing precedes the first migration."""

    @override
    @asynccontextmanager
    async def _migrating(self) -> AsyncIterator[Session]:
        """Hold a named lock, because MySQL commits after every change to a table.

        An upgrade that was interrupted starts again from the last recorded version and passes
        over the tables and indexes that already exist.
        """
        with _store_errors():
            async with self._pool.lend() as connection:
                session = _Session(connection)
                locked = await session.rows(
                    "SELECT GET_LOCK(CONCAT('fairlane:', MD5(DATABASE())), -1) AS locked"
                )
                if not locked[0]["locked"]:
                    raise StoreBusyError("Another process is changing the schema.")
                try:
                    if not await self._has_schema(session):
                        await session.run(
                            "CREATE TABLE fairlane_schema"
                            " (version INT NOT NULL PRIMARY KEY) ENGINE=InnoDB"
                        )
                    yield session
                    await connection.commit()
                finally:
                    if connection.connected:
                        await session.rows(
                            "SELECT RELEASE_LOCK(CONCAT('fairlane:', MD5(DATABASE()))) AS released"
                        )

    @override
    async def _change_schema(self, session: Session, statement: str) -> None:
        try:
            await session.run(statement)
        except _AlreadyDoneError:
            return

    @override
    async def _has_schema(self, session: Session) -> bool:
        return bool(
            await session.rows(
                "SELECT 1 AS found FROM information_schema.tables"
                " WHERE table_schema = DATABASE() AND table_name = 'fairlane_schema'"
            )
        )

    @override
    def delete_from(self, table: str) -> str:
        return " ".join(("DELETE x FROM", table, "x"))

    @override
    async def _remember_tenant(self, session: Session, tenant: str, lane: str) -> None:
        # A duplicate insert would lock the row until the caller commits and hold up claims, so
        # look first. The insert then fails only when two first jobs arrive together.
        known = await session.rows(
            "SELECT 1 AS known FROM fairlane_tenants WHERE tenant = ? AND lane = ?", tenant, lane
        )
        if not known:
            await _insert_once(
                session, "INSERT INTO fairlane_tenants (tenant, lane) VALUES (?, ?)", tenant, lane
            )

    @override
    async def _keep_first_key(self, session: Session, *values: object) -> bool:
        return await _insert_once(
            session,
            "INSERT INTO fairlane_idempotency_keys"
            " (tenant, kind, idempotency_key, fingerprint, job_id, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            *values,
        )

    @override
    async def _keep_first_key_at_once(self, session: Session, *values: object) -> bool:
        """Look at the key's lock first, because an insert waits for it at least one second.

        A look from a caller's transaction could lock the keys around this one until the caller
        commits, so another connection looks for it. When none is free, only the insert is left.
        """
        scope = values[:3]
        if not isinstance(session, _CallerSession):
            await _refuse_locked_key(session, scope)
        elif self._pool.has_room:
            try:
                async with self._read() as other:
                    await _refuse_locked_key(other, scope)
            except IdempotencyKeyBusyError:
                if not await session.rows(_KEY, *scope):  # The caller may have saved it itself.
                    raise
        await session.run(_WAIT_BRIEFLY)
        try:
            kept = await self._keep_first_key(session, *values)
        except StoreError as exc:
            await session.run(_WAIT_AS_BEFORE)
            if _is_locked(exc):
                raise IdempotencyKeyBusyError from exc
            raise
        await session.run(_WAIT_AS_BEFORE)
        return kept

    @override
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> list[Row]:
        # A caller's transaction may read from an older snapshot. A locking read sees the row
        # that the failed insert met.
        return await session.rows(f"{_KEY} FOR SHARE", tenant, kind, key)

    @override
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        digest = sha256(f"{len(tenant)}:{tenant}:{key}".encode()).digest()
        slot = int.from_bytes(digest[:8]) % ORDERING_LOCKS + 1
        await session.rows(
            "SELECT slot FROM fairlane_ordering_locks WHERE slot = ? FOR UPDATE", slot
        )


class _AlreadyDoneError(StoreError):
    """An interrupted upgrade had already made or dropped this part of the schema."""


_MEANINGS: Final[dict[object, tuple[type[StoreError], str]]] = {
    TABLE_EXISTS: (_AlreadyDoneError, "MySQL already has this table."),
    DUPLICATE_COLUMN_NAME: (_AlreadyDoneError, "MySQL already has this column."),
    DUPLICATE_INDEX_NAME: (_AlreadyDoneError, "MySQL already has this index."),
    NO_SUCH_INDEX: (_AlreadyDoneError, "MySQL no longer has this index."),
    DUPLICATE_ROW: (DuplicateRowError, "MySQL refused a duplicate row."),
    LOCK_WAIT_TIMEOUT: (StoreBusyError, "A MySQL row stayed locked by another transaction."),
    LOCKED_ROW: (StoreBusyError, "A MySQL row is locked by another transaction."),
    DEADLOCK: (StoreConflictError, "MySQL undid a transaction to end a deadlock."),
    UNREACHABLE: (
        StoreError,
        "MySQL cannot be reached. Check that it runs, and the host and the port in the URL.",
    ),
    **dict.fromkeys(
        NO_FREE_CONNECTION, (StoreBusyError, "MySQL had no connection left for this user.")
    ),
    **dict.fromkeys(
        RIGHT_MISSING, (StoreError, "MySQL refused the operation. Its user lacks a right for it.")
    ),
    LOGIN_REFUSED: (
        StoreError,
        "MySQL refused the login. Check the user and the password in the URL.",
    ),
    LOGIN_PLUGIN_MISSING: (
        StoreError,
        "MySQL refused the login. Check the user and the password in the URL. If both are right, "
        "the user has a login plugin that the server has not loaded.",
    ),
    **dict.fromkeys(
        (DATABASE_REFUSED, NO_SUCH_DATABASE),
        (StoreError, "MySQL has no database with the name in the URL that this user may use."),
    ),
    KEY_RETRIEVAL_REFUSED: (
        StoreError,
        "MySQL wants an encrypted connection for this login. Add ?encrypt=yes to the URL, or "
        "?allow_public_key_retrieval=yes for a development server on the same computer.",
    ),
}


class _Session:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    @property
    def connected(self) -> bool:
        return bool(self._connection.connected)

    def _cursor(self) -> Cursor:
        """Name the kind of cursor, because the application may have given its connections one."""
        return self._connection.cursor(Cursor)

    async def run(self, sql: str, *values: object) -> int:
        with _store_errors():
            async with self._cursor() as cursor:
                await cursor.execute(*_formatted(sql, values))
                return cast("int", cursor.rowcount)

    async def rows(self, sql: str, *values: object) -> list[Row]:
        with _store_errors():
            async with self._cursor() as cursor:
                await cursor.execute(*_formatted(sql, values))
                names = [column[0] for column in cursor.description]
                return [dict(zip(names, row, strict=True)) for row in await cursor.fetchall()]

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        if not rows:
            return
        with _store_errors():
            async with self._cursor() as cursor:
                await cursor.executemany(_formatted(sql, rows[0])[0], rows)


class _CallerSession(_Session):
    """A caller's connection, whose isolation the caller chose."""


@asynccontextmanager
async def _transaction(connection: Connection, *, read_only: bool = False) -> AsyncIterator[None]:
    await _execute(connection, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
    access = "READ ONLY" if read_only else "READ WRITE"
    await _execute(connection, f"START TRANSACTION {access}")
    try:
        yield
        await connection.commit()
    except BaseException:
        if connection.connected:
            await connection.rollback()
        raise


@asynccontextmanager
async def _named_lock(session: _Session, name: str, wait_seconds: float) -> AsyncIterator[None]:
    """Hold a lock that belongs to the connection and not to its transactions."""
    rows = await session.rows("SELECT GET_LOCK(?, ?) AS locked", name, wait_seconds)
    if not rows[0]["locked"]:
        raise StoreBusyError("Another transaction is changing the same job.")
    try:
        yield
    finally:
        if session.connected:
            await session.rows("SELECT RELEASE_LOCK(?) AS released", name)


def _formatted(sql: str, values: Sequence[object]) -> tuple[str, list[object] | None]:
    """Use the ``%s`` placeholders of the driver, which quotes every value itself."""
    if not values:
        return sql, None
    text, flat = expand(sql, values)
    return text.replace("%", "%%").replace("?", "%s"), flat


async def _execute(connection: Connection, sql: str) -> None:
    async with connection.cursor() as cursor:
        await cursor.execute(sql)


async def _insert_once(session: Session, sql: str, *values: object) -> bool:
    """Insert a row, or return False when it exists.

    InnoDB undoes only the failed statement, so a caller's transaction stays usable.
    """
    try:
        await session.run(sql, *values)
    except DuplicateRowError:
        return False
    return True


async def _refuse_locked_key(session: Session, scope: tuple[object, ...]) -> None:
    """Raise when another transaction is saving the key. Only for read committed transactions."""
    try:
        await session.rows(f"{_KEY} FOR SHARE NOWAIT", *scope)
    except StoreBusyError as exc:
        if _is_locked(exc):
            raise IdempotencyKeyBusyError from exc
        raise


def _is_locked(error: StoreError) -> bool:
    """Tell whether a statement failed because another transaction held a row."""
    cause = error.__cause__
    return cause is not None and cause.args[:1] in ((LOCK_WAIT_TIMEOUT,), (LOCKED_ROW,))


@contextmanager
def _store_errors() -> Iterator[None]:
    try:
        yield
    except mysql_errors.MySQLError as exc:
        raise _translated(exc) from exc
    except TimeoutError as exc:
        raise StoreBusyError("No MySQL connection was free or answered in time.") from exc
    except OSError as exc:
        raise StoreError("The connection to MySQL was lost.") from exc


def _translated(error: Exception) -> StoreError:
    if isinstance(error.__cause__ or error.__context__, ssl.SSLCertVerificationError):
        return StoreError(
            "The certificate of the MySQL server could not be verified. If a private authority "
            f"signed it, add &{AUTHORITY_FILE}=/path/to/ca.pem to the URL."
        )
    code = error.args[0] if error.args else None
    if code in READ_ONLY:
        return ReadOnlyServerError("MySQL")
    if code in (NO_SUCH_TABLE, NO_SUCH_COLUMN):
        return MissingTablesError()
    if code in _MEANINGS:
        kind, message = _MEANINGS[code]
        return kind(message)
    return StoreError(f"MySQL could not complete the operation (error {code}).")
