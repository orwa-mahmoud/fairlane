"""Opens the job store a database URL points to."""

from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlsplit

from fairlane.bootstrap.backends import BACKEND_DRIVERS, Backend, parse_backend
from fairlane.errors import ConfigurationError

if TYPE_CHECKING:
    from fairlane.configuration.settings import Settings
    from fairlane.domain.jobs.ports import Clock, JobStore


def open_store(url: str, settings: "Settings", *, clock: "Clock | None" = None) -> "JobStore":
    """Build the adapter for ``url`` without connecting to it."""
    scheme = urlsplit(url).scheme
    if not scheme:
        raise ConfigurationError("A database URL starts with its backend, as in sqlite:///jobs.db.")
    backend = parse_backend(scheme)
    BACKEND_DRIVERS[backend].load()
    match backend:
        case Backend.SQLITE:
            from fairlane.infrastructure.persistence.sqlite import SqliteStore

            return SqliteStore(
                _sqlite_path(url),
                pool_size=settings.pool_size,
                busy_timeout_seconds=settings.database_wait_seconds,
                clock=clock,
            )
        case _:
            raise ConfigurationError(f"The {backend} backend is not available in this release.")


def _sqlite_path(url: str) -> Path:
    parts = urlsplit(url)
    path = unquote(parts.path.removeprefix("/"))
    if parts.netloc or not path or path == ":memory:":
        raise ConfigurationError(
            "SQLite needs a file that every process can open: sqlite:///relative/jobs.db or "
            "sqlite:////absolute/jobs.db."
        )
    return Path(path)
