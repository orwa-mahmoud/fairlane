"""Finds the driver's connection inside a SQLAlchemy session or connection.

SQLAlchemy is never imported. Whoever passes one of its objects has imported it already.
"""

import sys
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Final

from fairlane.errors import ConfigurationError

ASYNC_MODULE: Final = "sqlalchemy.ext.asyncio"


@dataclass(frozen=True, slots=True)
class SharedDriver:
    """A driver that Fairlane and SQLAlchemy both use."""

    url: str
    """The start of an engine's URL that selects it."""
    in_transaction: Callable[[Any], bool]
    """Tells whether what the driver's connection writes next waits for a commit."""


async def driver_connection(connection: object, driver: SharedDriver) -> object:
    """Return the driver's connection of a SQLAlchemy object, and anything else as it is.

    The connection that comes back is in SQLAlchemy's transaction, which SQLAlchemy ends.
    """
    sqlalchemy: Any = sys.modules.get(ASYNC_MODULE)
    if sqlalchemy is None:
        return connection
    if isinstance(connection, sqlalchemy.AsyncSession):
        return await _of_connection(await connection.connection(), driver)
    if isinstance(connection, sqlalchemy.AsyncConnection):
        return await _of_connection(connection, driver)
    return connection


async def _of_connection(connection: Any, driver: SharedDriver) -> object:
    dialect = connection.dialect
    if dialect.driver != driver.url.partition("+")[2]:
        raise ConfigurationError(
            f"This SQLAlchemy connection uses {dialect.name}+{dialect.driver}. "
            f"The database of this client needs one that uses {driver.url}."
        )
    raw = (await connection.get_raw_connection()).driver_connection
    if not (connection.in_transaction() and driver.in_transaction(raw)):
        # SQLAlchemy begins with the first statement that it sends itself, and would neither
        # commit nor roll back what was written before.
        await connection.exec_driver_sql("SELECT 1")
        if not driver.in_transaction(raw):
            raise ConfigurationError(
                "This SQLAlchemy connection commits every statement on its own. "
                "Use one whose isolation level is not AUTOCOMMIT."
            )
    return raw
