"""What Kafka has to get right beyond the shared intake tests."""

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import replace
from uuid import uuid4

import pytest
import pytest_asyncio

from fairlane import Bridge, Client
from fairlane.bootstrap.brokers import open_queue as open_adapter
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import Submitted
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka import connection
from support.bridges import carrying, order, replies, stored
from support.brokers import open_queue
from support.brokers.kafka.incoming import Queue
from support.brokers.kafka.server import create_topic, delete_topic
from support.workers import until


@pytest_asyncio.fixture
async def records(request: pytest.FixtureRequest) -> AsyncIterator[Queue]:
    async with open_queue(request.config.getoption("--broker")) as queue:
        assert isinstance(queue, Queue)
        yield queue


async def test_slow_earlier_record_is_not_skipped_when_a_rebalance_coincides(
    client: Client, records: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    held = asyncio.Event()
    released = asyncio.Event()
    enqueue = client.store.enqueue

    async def slow_first(submission: JobSubmission) -> Submitted:
        if submission.idempotency_key == "shop/order-1":
            held.set()
            await released.wait()
        return await enqueue(submission)

    monkeypatch.setattr(client.store, "enqueue", slow_first)
    await records.put_to(0, order(1).to_json())
    await records.put_to(0, order(2).to_json())
    intake = replies(records.queue)
    async with carrying(client, Bridge(intakes=[intake])):
        await held.wait()

        async def later_stored() -> bool:
            keys = {job.submission.idempotency_key for job in await stored(client)}
            return "shop/order-2" in keys

        await until(later_stored)
        async with carrying(client, Bridge(intakes=[intake])):

            async def both_assigned() -> bool:
                return await records.assigned_members() == 2

            await until(both_assigned)
            committed = await records.committed(0)
            assert committed in {None, 0}
            released.set()
            await until(lambda: _all_confirmed(records))
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert keys == {"shop/order-1", "shop/order-2"}
    assert await records.committed(0) == 2


async def test_tombstone_does_not_stop_the_partition(client: Client, records: Queue) -> None:
    await records.producer.send_and_wait(records.topic, None, key=b"gone", partition=0)
    await records.put_to(0, order(1).to_json())
    async with carrying(client, Bridge(intakes=[replies(records.queue)])):
        await until(lambda: _all_confirmed(records))
    (job,) = await stored(client)
    assert job.submission.idempotency_key == "shop/order-1"


async def test_retention_continues_at_the_earliest_record_left(
    client: Client, records: Queue, caplog: pytest.LogCaptureFixture
) -> None:
    await records.put_to(0, order(1).to_json())
    await records.put_to(0, order(2).to_json())
    await records.put_to(0, order(3).to_json())
    async with carrying(client, Bridge(intakes=[replies(records.queue)])):
        await until(lambda: _all_confirmed(records))
    await records.put_to(0, order(4).to_json())
    await records.put_to(0, order(5).to_json())
    await records.delete_before(0, 5)
    await records.put_to(0, order(6).to_json())
    with caplog.at_level(logging.WARNING, logger="fairlane.bridge"):
        async with carrying(client, Bridge(intakes=[replies(records.queue)])):
            await until(lambda: _all_confirmed(records))
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert "shop/order-6" in keys
    assert "shop/order-4" not in keys
    assert "shop/order-5" not in keys
    assert any("deleted records before" in record.message for record in caplog.records)


async def test_missing_topic_is_named_and_the_intake_goes_on_once_it_exists(
    records: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(connection, "REQUEST_MILLISECONDS", 1_000)
    missing = f"fairlane-missing-{uuid4()}"
    messages = open_adapter(replace(records.queue, topics=[missing]))
    try:
        with pytest.raises(BrokerError, match=missing):
            await messages.receive(1)
        await create_topic(records.servers, missing)
        await records.producer.send_and_wait(missing, order(1).to_json())

        async def arrived() -> bool:
            return bool(await messages.receive(1))

        await until(arrived)
    finally:
        await messages.close()
        await delete_topic(records.servers, missing)


async def _all_confirmed(queue: Queue) -> bool:
    return await queue.unconfirmed() == 0
