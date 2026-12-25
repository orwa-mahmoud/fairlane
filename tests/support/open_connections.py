"""Finds SQLite connections that nobody closed."""

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, override

import pytest


@contextmanager
def every_connection_closes(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Fail if a connection of this process is still open at the end.

    Python itself warns only when it cleans up, which may be in the middle of a later test.
    """
    still_open: set[int] = set()

    class Watched(sqlite3.Connection):
        def __init__(self, *arguments: Any, **options: Any) -> None:
            super().__init__(*arguments, **options)
            still_open.add(id(self))
            kept.append(self)  # So that its id is not given to another one.

        @override
        def close(self) -> None:
            super().close()
            still_open.discard(id(self))

    kept: list[Watched] = []
    connect: Any = sqlite3.connect

    def watched_connect(*arguments: Any, **options: Any) -> sqlite3.Connection:
        connection: sqlite3.Connection = connect(*arguments, **{"factory": Watched, **options})
        return connection

    monkeypatch.setattr(sqlite3, "connect", watched_connect)
    yield
    assert not still_open, f"{len(still_open)} of {len(kept)} SQLite connections were left open."
