"""Opens the job store a database URL points to."""

import re
from pathlib import Path
from typing import TYPE_CHECKING, Final
from urllib.parse import unquote, urlsplit

from fairlane.bootstrap.backends import BACKEND_DRIVERS, URL_ALIASES, Backend, parse_backend
from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from fairlane.configuration.settings import Settings
    from fairlane.domain.jobs.ports import Clock, JobStore

_HOST: Final = re.compile(r"(?:\[[^\]]*\]|[^:\[\]]*)(?::(\d*))?")
"""A host, or an IPv6 address in brackets, with an optional port."""
_LARGEST_PORT: Final = 65_535


def open_store(
    url: str, settings: "Settings", *, pool: object | None = None, clock: "Clock | None" = None
) -> "JobStore":
    """Build the adapter for ``url`` without connecting to it.

    A ``pool`` that is passed in belongs to the caller, who closes it.
    """
    url = url.strip()  # A variable may bring the space or the line end after it along.
    backend = _backend_of(url)
    BACKEND_DRIVERS[backend].load()
    match backend:
        case Backend.SQLITE:
            return _sqlite(url, settings, pool, clock)
        case Backend.POSTGRES:
            return _postgres(url, settings, pool, clock)
        case Backend.MYSQL:
            return _mysql(url, settings, pool, clock)
        case Backend.SQLSERVER:
            return _sqlserver(url, settings, pool, clock)


def file_of(url: str) -> Path | None:
    """Return the whole path of the file that ``url`` opens, or None for a server."""
    url = url.strip()
    return _sqlite_path(url).absolute() if _backend_of(url) is Backend.SQLITE else None


def _backend_of(url: str) -> Backend:
    """Return the backend a URL names, once its parts can be told from each other."""
    scheme, separator, rest = url.partition(":")
    if not separator or not scheme:
        raise ConfigurationError("A database URL starts with its backend, as in sqlite:///jobs.db.")
    backend = parse_backend(URL_ALIASES.get(scheme.lower(), scheme.lower()))
    if backend is not Backend.SQLITE and not _has_clear_parts(rest, backend):
        raise ConfigurationError(
            f"The database URL cannot be read. Write it like {scheme}://user:password@host/database"
            ", with %40 for an @ in the password, %2F for a / and so on for every other sign that "
            "is not a letter or a digit."
        )
    return backend


def _has_clear_parts(rest: str, backend: Backend) -> bool:
    """Tell whether no sign in a password was taken for the end of the login or of the host."""
    authority, *following = re.split(r"[/?#]", rest.removeprefix("//"), maxsplit=1)
    login, _, hosts = authority.rpartition("@")
    if "[" in login or "]" in login:  # They mark an address of IPv6.
        return False
    if "@" in login and backend is Backend.POSTGRES:  # Its driver ends the login at the first one.
        return False
    if authority and not login and "@" in "".join(following):
        return False
    found = [_HOST.fullmatch(host) for host in hosts.split(",")]
    return all(host and int(host[1] or 0) <= _LARGEST_PORT for host in found)


def _sqlite(
    url: str, settings: "Settings", pool: object | None, clock: "Clock | None"
) -> "JobStore":
    from fairlane.infrastructure.persistence.sqlite import SqliteStore
    from fairlane.infrastructure.persistence.sqlite_pool import SqlitePool

    path = _sqlite_path(url)
    if pool is not None and not isinstance(pool, SqlitePool):
        raise ConfigurationError("The SQLite backend accepts a fairlane SqlitePool.")
    chosen = pool or SqlitePool(
        path, size=settings.pool_size, busy_timeout_seconds=settings.database_wait_seconds
    )
    return SqliteStore(chosen, owns_pool=pool is None, clock=clock)


def _postgres(
    url: str, settings: "Settings", pool: object | None, clock: "Clock | None"
) -> "JobStore":
    import asyncpg

    from fairlane.infrastructure.persistence.postgres import PostgresPool, PostgresStore

    if pool is not None and not isinstance(pool, asyncpg.Pool):
        raise ConfigurationError("The PostgreSQL backend accepts an asyncpg pool.")
    chosen = PostgresPool(
        url, size=settings.pool_size, wait_seconds=settings.database_wait_seconds, pool=pool
    )
    return PostgresStore(chosen, clock=clock)


def _mysql(
    url: str, settings: "Settings", pool: object | None, clock: "Clock | None"
) -> "JobStore":
    from asyncmy.pool import Pool

    from fairlane.infrastructure.persistence.mysql import MysqlPool, MysqlStore

    if pool is not None and not isinstance(pool, Pool):
        raise ConfigurationError("The MySQL backend accepts an asyncmy pool.")
    chosen = MysqlPool(
        url, size=settings.pool_size, wait_seconds=settings.database_wait_seconds, pool=pool
    )
    return MysqlStore(chosen, clock=clock)


def _sqlserver(
    url: str, settings: "Settings", pool: object | None, clock: "Clock | None"
) -> "JobStore":
    from fairlane.infrastructure.persistence.sqlserver import SqlServerPool, SqlServerStore

    if pool is not None and not isinstance(pool, SqlServerPool):
        raise ConfigurationError("The SQL Server backend accepts a fairlane SqlServerPool.")
    chosen = pool or SqlServerPool(
        url, size=settings.pool_size, wait_seconds=settings.database_wait_seconds
    )
    return SqlServerStore(chosen, owns_pool=pool is None, clock=clock)


def _sqlite_path(url: str) -> Path:
    parts = urlsplit(url)
    path = unquote(parts.path.removeprefix("/"))
    if parts.netloc or not path or path == ":memory:":
        raise ConfigurationError(
            "SQLite needs a file that every process can open: sqlite:///relative/jobs.db or "
            "sqlite:////absolute/jobs.db."
        )
    return Path(path)
