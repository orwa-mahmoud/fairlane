"""What only RabbitMQ has to get right when its messages become jobs."""

import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from uuid import uuid4

import aio_pika
import pytest
import pytest_asyncio
from aio_pika import DeliveryMode, Message

from fairlane import ALL, Bridge, Client, Intake
from fairlane.bootstrap.brokers import open_queue
from fairlane.brokers import RabbitMQ, RabbitQueue
from fairlane.domain.bridges.brokers import Delivery, IncomingMessages
from fairlane.errors import BrokerError, ConfigurationError
from support.bridges import carrying, order, replies, stored
from support.brokers import QueueUnderTest
from support.brokers.rabbitmq.incoming import ROUTE, _Queue, opened
from support.workers import until


@pytest_asyncio.fixture
async def orders() -> AsyncIterator[_Queue]:
    async with opened(os.environ["FAIRLANE_TEST_RABBITMQ_URL"]) as queue:
        assert isinstance(queue, _Queue)
        yield queue


async def test_untrusted_route_or_invalid_envelope_is_kept_and_other_work_goes_on(
    client: Client, orders: _Queue
) -> None:
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.put(b'{"fairlane":1,"source":"other","id":"x","event":"order.paid"}')
        await orders.put(b"not an envelope")
        await orders.send(order(1))
        await until(lambda: _gone(orders))
    assert [job.submission.idempotency_key for job in await stored(client)] == ["shop/order-1"]
    assert len(await client.refused_messages(tenant=ALL)) == 2


async def test_queue_that_does_not_exist_is_named() -> None:
    missing = RabbitQueue(
        server=RabbitMQ(url=os.environ["FAIRLANE_TEST_RABBITMQ_URL"]),
        name=f"fairlane-{uuid4()}",
    )
    messages = open_queue(missing)
    with pytest.raises(ConfigurationError, match="does not exist"):
        await messages.receive(1)
    await messages.close()


async def test_without_create_an_existing_queue_is_read(client: Client, orders: _Queue) -> None:
    existing = RabbitQueue(server=orders.queue.server, name=orders.name)
    intake = Intake(name="orders", queue=existing, routes=replies(existing).routes)
    async with carrying(client, Bridge(intakes=[intake])):
        await orders.send(order(1))
        await until(lambda: _gone(orders))
    assert len(await stored(client)) == 1


async def test_headers_of_every_kind_are_handed_over_as_text(orders: _Queue) -> None:
    await _publish_headers(orders)
    messages = open_queue(orders.queue)
    try:
        arrived = await _one(messages)
    finally:
        await messages.close()
    assert arrived.headers["count"] == "3"
    assert arrived.headers["note"] == "hello"
    assert arrived.headers["when"] == "2026-12-27T00:00:00+00:00"
    assert arrived.headers["table"] == '{"a":1}'
    assert arrived.position.startswith(f"{orders.name}/")
    assert arrived.order == orders.name


async def test_message_given_back_many_times_stays_in_the_queue(orders: _Queue) -> None:
    await orders.put(b"still here")
    messages = open_queue(orders.queue)
    try:
        for _ in range(25):
            arrived = await _one(messages)
            await messages.give_back([arrived])
        kept = await _one(messages)
        await messages.confirm([kept])
    finally:
        await messages.close()
    assert kept.body == b"still here"
    assert await orders.unconfirmed() == 0


async def test_cancelling_receive_loses_no_message(orders: _Queue) -> None:
    messages = open_queue(orders.queue)
    waiting = asyncio.create_task(messages.receive(1))
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    await orders.put(b"after cancel")
    try:
        arrived = await _one(messages)
        await messages.confirm([arrived])
    finally:
        await messages.close()
    assert arrived.body == b"after cancel"


async def test_deleted_queue_does_not_leave_receive_waiting(orders: _Queue) -> None:
    messages = open_queue(orders.queue)
    await messages.receive(1)
    await _delete_queue(orders.name)
    with pytest.raises(BrokerError):
        await _until_broker_fails(messages)
    await messages.close()


async def test_confirm_after_reconnect_does_not_use_an_old_delivery(orders: _Queue) -> None:
    await orders.put(b"again")
    messages = open_queue(orders.queue)
    first = await _one(messages)
    async with orders.unreachable():
        with pytest.raises(BrokerError):
            await messages.confirm([first])
    try:
        again = await _one(messages)
        await messages.confirm([first])
        await messages.confirm([again])
    finally:
        await messages.close()
    assert again.body == b"again"
    assert await orders.unconfirmed() == 0


async def _until_broker_fails(messages: IncomingMessages) -> None:
    async with asyncio.timeout(5):
        while not await messages.receive(1):
            pass


async def _gone(orders: QueueUnderTest) -> bool:
    return await orders.unconfirmed() == 0


async def _one(messages: IncomingMessages) -> Delivery:
    async with asyncio.timeout(5):
        while True:
            arrived = await messages.receive(1)
            if arrived:
                return arrived[0]


async def _publish_headers(orders: _Queue) -> None:
    connection = await aio_pika.connect(os.environ["FAIRLANE_TEST_RABBITMQ_URL"])
    try:
        channel = await connection.channel()
        exchange = await channel.get_exchange(orders.exchange, ensure=False)
        await exchange.publish(
            Message(
                b'{"fairlane":1,"source":"shop","id":"h","event":"order.paid",'
                b'"tenant":"acme","data":{"text":"hi"}}',
                delivery_mode=DeliveryMode.PERSISTENT,
                message_id="header-1",
                headers={
                    "count": 3,
                    "note": b"hello",
                    "when": datetime(2026, 12, 27, tzinfo=UTC),
                    "table": {"a": 1},
                },
            ),
            routing_key=ROUTE,
        )
    finally:
        await connection.close()


async def _delete_queue(name: str) -> None:
    connection = await aio_pika.connect(os.environ["FAIRLANE_TEST_RABBITMQ_URL"])
    try:
        channel = await connection.channel()
        await channel.queue_delete(name)
    finally:
        await connection.close()
