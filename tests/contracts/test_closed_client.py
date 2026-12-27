"""A closed client, on every database."""

import asyncio

import pytest

from fairlane import Client
from fairlane.errors import StoreError
from support.databases import Database
from support.jobs import Message, reply


async def test_use_of_a_closed_client_is_named_as_the_mistake(client: Client) -> None:
    await client.enqueue(reply, Message("private"))
    await client.close()
    with pytest.raises(StoreError, match="client is closed"):
        await client.enqueue(reply, Message("private"))
    assert client.store.pool_usage().in_use == 0


async def test_use_of_a_client_closed_before_its_first_use_is_named_as_the_mistake(
    database: Database,
) -> None:
    async with Client.connect(database.url) as ready:
        await ready.migrate()
    unused = Client.connect(database.url)
    await unused.close()
    with pytest.raises(StoreError, match="client is closed"):
        await unused.enqueue(reply, Message("private"), tenant="acme")
    async with unused:
        submitted = await unused.enqueue(reply, Message("again"), tenant="acme")
        job = await unused.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert unused.store.pool_usage().in_use == 0


@pytest.mark.engine("postgres", "mysql")
async def test_close_while_the_pool_is_opening_is_named_as_the_mistake(
    database: Database,
    engine_name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = pytest.importorskip("asyncpg" if engine_name == "postgres" else "asyncmy")
    original = driver.create_pool
    began, release = asyncio.Event(), asyncio.Event()

    async def delayed(*args: object, **kwargs: object) -> object:
        began.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(driver, "create_pool", delayed)
    opening = Client.connect(database.url)
    work = asyncio.create_task(opening.migrate())
    await began.wait()
    await opening.close()
    release.set()
    with pytest.raises(StoreError, match="client is closed"):
        await work
    with pytest.raises(StoreError, match="client is closed"):
        await opening.enqueue(reply, Message("private"), tenant="acme")
    assert opening.store.pool_usage().in_use == 0
    await opening.close()


async def test_closed_client_opens_again_when_entered(database: Database) -> None:
    client = Client.connect(database.url)
    async with client:
        await client.migrate()
        submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    async with client:
        job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert client.store.pool_usage().in_use == 0
