"""A closed client, on every database."""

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


async def test_closed_client_opens_again_when_entered(database: Database) -> None:
    client = Client.connect(database.url)
    async with client:
        await client.migrate()
        submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    async with client:
        job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert client.store.pool_usage().in_use == 0
