"""An operator with the installed command and an empty queue."""

import pytest_asyncio

from support.databases import Database
from support.operator import Operator


@pytest_asyncio.fixture
async def operator(database: Database) -> Operator:
    chosen = Operator(database.url)
    await chosen.ok("migrate")
    return chosen
