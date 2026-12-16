"""Which databases the tests run on, and where their servers are.

SQLite needs nothing. A server engine is used only when its variable points at a database set
aside for these tests. Each test creates a uniquely named schema or database there and removes
exactly that one.
"""

import os
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from support.databases import Database, SqliteDatabase


@dataclass(frozen=True)
class Engine:
    name: str
    variable: str | None
    create: Callable[[str, Path], Database]


def _postgres(url: str, _folder: Path) -> Database:
    from support.postgres import PostgresDatabase

    return PostgresDatabase(url, f"fairlane_test_{uuid4().hex}")


def _mysql(url: str, _folder: Path) -> Database:
    from support.mysql import MysqlDatabase

    return MysqlDatabase(url, f"fairlane_test_{uuid4().hex}")


def _sqlserver(url: str, _folder: Path) -> Database:
    from support.sqlserver import SqlServerDatabase

    return SqlServerDatabase(url, f"fairlane_test_{uuid4().hex}")


ENGINES = {
    engine.name: engine
    for engine in (
        Engine("sqlite", None, lambda _url, folder: SqliteDatabase(folder)),
        Engine("postgres", "FAIRLANE_TEST_POSTGRES_URL", _postgres),
        Engine("mysql", "FAIRLANE_TEST_MYSQL_URL", _mysql),
        Engine("sqlserver", "FAIRLANE_TEST_SQLSERVER_URL", _sqlserver),
    )
}


def missing_target(name: str) -> str | None:
    """Explain what an engine needs before its tests can run, or return None."""
    variable = ENGINES[name].variable
    if variable is None or os.environ.get(variable):
        return None
    return (
        f"The {name} tests need {variable} to hold the URL of a database set aside for them. "
        "Nothing was tested on this engine."
    )


def open_database(name: str, folder: Path) -> Database:
    engine = ENGINES[name]
    return engine.create(os.environ.get(engine.variable or "", ""), folder)
