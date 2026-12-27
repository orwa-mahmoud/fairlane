"""What only RabbitMQ has to get right when its messages become jobs."""

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import suppress
from datetime import UTC, datetime
from uuid import uuid4

import aio_pika
import pytest
import pytest_asyncio
from aio_pika import DeliveryMode, Message

from fairlane import Bridge, Client, Intake
from fairlane.bootstrap.brokers import open_queue
from fairlane.brokers import RabbitMQ, RabbitQueue
from fairlane.domain.bridges.brokers import Delivery, IncomingMessages
from fairlane.errors import BrokerError
from support.bridges import carrying, order, replies, stored
from support.brokers import QueueUnderTest
from support.brokers.rabbitmq.incoming import ROUTE, Queue, opened
from support.workers import until


@pytest_asyncio.fixture
async def orders() -> AsyncIterator[Queue]:
    async with opened(os.environ["FAIRLANE_TEST_RABBITMQ_URL"]) as queue:
        assert isinstance(queue, Queue)
        yield queue


async def test_queue_that_does_not_exist_is_named() -> None:
    missing = RabbitQueue(
        server=RabbitMQ(url=os.environ["FAIRLANE_TEST_RABBITMQ_URL"]),
        name=f"fairlane-{uuid4()}",
    )
    messages = open_queue(missing)
    with pytest.raises(BrokerError, match="does not exist"):
        await messages.receive(1)
    await messages.close()


async def test_bridge_takes_messages_once_the_queue_is_there(client: Client) -> None:
    url = os.environ["FAIRLANE_TEST_RABBITMQ_URL"]
    name = f"fairlane-{uuid4()}"
    queue = RabbitQueue(server=RabbitMQ(url=url), name=name)
    intake = Intake(name="orders", queue=queue, routes=replies(queue).routes)
    try:
        async with carrying(client, Bridge(intakes=[intake])):
            await _declare(url, name)
            await _publish(url, name, order(1).to_json())
            await until(lambda: _stored(client))
        assert len(await stored(client)) == 1
    finally:
        await _delete(url, name)


async def test_without_create_an_existing_queue_is_read(client: Client, orders: Queue) -> None:
    existing = RabbitQueue(server=orders.queue.server, name=orders.name)
    intake = Intake(name="orders", queue=existing, routes=replies(existing).routes)
    async with carrying(client, Bridge(intakes=[intake])):
        await orders.send(order(1))
        await until(lambda: _gone(orders))
    assert len(await stored(client)) == 1


async def test_headers_of_every_kind_are_handed_over_as_text(orders: Queue) -> None:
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


async def test_message_given_back_many_times_stays_in_the_queue(orders: Queue) -> None:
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


async def test_message_without_an_id_is_the_same_when_it_comes_again(orders: Queue) -> None:
    url = os.environ["FAIRLANE_TEST_RABBITMQ_URL"]
    await _publish(url, orders.name, b"broken", message_id=_NoId())
    messages = open_queue(orders.queue)
    try:
        first = await _one(messages)
        await messages.give_back([first])
        again = await _one(messages)
    finally:
        await messages.close()
    assert (again.position, again.body) == (first.position, first.body)


async def test_cancelling_receive_loses_no_message(orders: Queue) -> None:
    messages = open_queue(orders.queue)
    waiting = asyncio.create_task(messages.receive(1))
    await orders.put(b"during receive")
    waiting.cancel()
    try:
        arrived = await waiting
    except asyncio.CancelledError:
        arrived = []
    try:
        taken = arrived[0] if arrived else await _one(messages)
        await messages.confirm([taken])
    finally:
        await messages.close()
    assert taken.body == b"during receive"


async def test_deleted_queue_does_not_leave_receive_waiting(orders: Queue) -> None:
    messages = open_queue(orders.queue)
    await messages.receive(1)
    await _delete(os.environ["FAIRLANE_TEST_RABBITMQ_URL"], orders.name)
    with pytest.raises(BrokerError):
        await _until_broker_fails(messages)
    await messages.close()


async def test_confirm_after_reconnect_does_not_use_an_old_delivery(orders: Queue) -> None:
    await orders.put(b"again")
    messages = open_queue(orders.queue)
    first = await _one(messages)
    async with orders.unreachable():
        with suppress(BrokerError):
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


async def _stored(client: Client) -> bool:
    return len(await stored(client)) == 1


async def _one(messages: IncomingMessages) -> Delivery:
    async with asyncio.timeout(5):
        while True:
            try:
                arrived = await messages.receive(1)
            except BrokerError:
                continue
            if arrived:
                return arrived[0]


async def _publish_headers(orders: Queue) -> None:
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


async def _declare(url: str, name: str) -> None:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        await channel.declare_queue(name, durable=True, arguments={"x-queue-type": "classic"})
    finally:
        await connection.close()


class _NoId(str):
    """An empty id that aio-pika sends as it is. Otherwise it makes one up."""

    def __bool__(self) -> bool:
        return True


async def _publish(url: str, name: str, body: bytes, *, message_id: str = "order") -> None:
    message = Message(body, delivery_mode=DeliveryMode.PERSISTENT)
    message.message_id = message_id
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        await channel.default_exchange.publish(message, routing_key=name)
    finally:
        await connection.close()


async def _delete(url: str, name: str) -> None:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        await channel.queue_delete(name)
    finally:
        await connection.close()
