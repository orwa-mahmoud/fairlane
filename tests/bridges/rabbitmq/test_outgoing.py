"""What only RabbitMQ has to get right when it is told how a job ended."""

import logging
from dataclasses import dataclass
from os import environ
from uuid import uuid4

import aio_pika
import pytest

from fairlane import Client, Envelope, EventState, JobContext, JobRegistry, Publish
from fairlane.brokers import RabbitExchange, RabbitMQ
from fairlane.domain.bridges.brokers import OutgoingEvent
from fairlane.infrastructure.brokers.rabbitmq.outgoing import RabbitPublisher
from support.bridges import carrying, publishing
from support.brokers.rabbitmq.outgoing import opened
from support.workers import finished, running, until

jobs = JobRegistry()

# RabbitMQ 4.4 refuses a payload larger than this with a channel error.
LARGEST_BODY = 16 * 1024 * 1024


@dataclass(frozen=True)
class Invoice:
    number: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None: ...


def _url() -> str:
    return environ["FAIRLANE_TEST_RABBITMQ_URL"]


async def _sent(client: Client) -> bool:
    return not await client.events(tenant="acme", state=EventState.WAITING)


def _event(name: str, body: bytes) -> OutgoingEvent:
    return OutgoingEvent(id=name, name="invoice.succeeded", order=name, headers={}, body=body)


async def test_unroutable_event_is_set_aside_until_a_queue_is_bound(client: Client) -> None:
    async with opened(_url()) as topic:
        await topic.unbind()
        async with carrying(client, publishing(topic.destination)), running(client, jobs):
            submitted = await client.enqueue(invoice, Invoice(1), tenant="acme")
            await finished(client, submitted.job_id)

            async def set_aside() -> bool:
                return bool(await client.events(tenant="acme", state=EventState.SET_ASIDE))

            await until(set_aside)
        (event,) = await client.events(tenant="acme", state=EventState.SET_ASIDE)
        assert event.detail is not None
        assert not await topic.arrived()
        await topic.bind()
        await client.send_again(event.id, tenant="acme")
        async with carrying(client, publishing(topic.destination)):
            await until(lambda: _sent(client))
        (body,) = await topic.arrived()
        assert Envelope.from_json(body).id == event.id


async def test_missing_exchange_leaves_the_event_waiting(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    destination = RabbitExchange(server=RabbitMQ(url=_url()), name=f"fairlane-{uuid4()}")
    with caplog.at_level(logging.WARNING, logger="fairlane.bridge"):
        async with carrying(client, publishing(destination)), running(client, jobs):
            submitted = await client.enqueue(invoice, Invoice(2), tenant="acme")
            await finished(client, submitted.job_id)

            async def warned() -> bool:
                return any(
                    "Could not send events to the broker" in message for message in caplog.messages
                )

            await until(warned)
            waiting = await client.events(tenant="acme", state=EventState.WAITING)
            assert len(waiting) == 1
            assert not await client.events(tenant="acme", state=EventState.SET_ASIDE)


async def test_drop_between_publish_and_confirm_retries_the_same_event(client: Client) -> None:
    async with opened(_url()) as topic:
        async with carrying(client, publishing(topic.destination)), running(client, jobs):
            first = await client.enqueue(invoice, Invoice(3), tenant="acme")
            await finished(client, first.job_id)
            await until(lambda: _sent(client))
            topic.hold_confirms()
            second = await client.enqueue(invoice, Invoice(4), tenant="acme")
            await finished(client, second.job_id)

            async def on_broker() -> bool:
                return await topic.queued() >= 2

            await until(on_broker)
            topic.drop()
            waiting = await client.events(tenant="acme", state=EventState.WAITING)
            assert [event.job_id for event in waiting] == [second.job_id]
            topic.restore()
            await until(lambda: _sent(client))
        arrived = [Envelope.from_json(body) for body in await topic.arrived()]
        assert [event.id for event in arrived].count(waiting[0].id) == 2


async def test_create_makes_the_exchange_that_takes_events(client: Client) -> None:
    name = f"fairlane-{uuid4()}"
    connection = await aio_pika.connect(_url())
    channel = await connection.channel()
    queue = await channel.declare_queue(name, durable=True)
    destination = RabbitExchange(server=RabbitMQ(url=_url()), name=name, create=True)
    try:
        async with carrying(client, publishing(destination)), running(client, jobs):
            submitted = await client.enqueue(invoice, Invoice(6), tenant="acme")
            await finished(client, submitted.job_id)

            async def set_aside() -> bool:
                return bool(await client.events(tenant="acme", state=EventState.SET_ASIDE))

            await until(set_aside)
        exchange = await channel.get_exchange(name)
        await queue.bind(exchange, routing_key="#")
        (event,) = await client.events(tenant="acme", state=EventState.SET_ASIDE)
        await client.send_again(event.id, tenant="acme")
        async with carrying(client, publishing(destination)):
            await until(lambda: _sent(client))
        message = await queue.get(no_ack=True, fail=False)
        assert message is not None
        assert Envelope.from_json(message.body).id == event.id
    finally:
        await channel.queue_delete(name)
        await channel.exchange_delete(name)
        await connection.close()


async def test_published_event_carries_its_id_as_the_message_id(client: Client) -> None:
    async with opened(_url()) as topic:
        async with carrying(client, publishing(topic.destination)), running(client, jobs):
            submitted = await client.enqueue(
                invoice, Invoice(5), tenant="acme", correlation_id="r-9"
            )
            await finished(client, submitted.job_id)
            await until(lambda: _sent(client))
        connection = await aio_pika.connect(_url())
        channel = await connection.channel()
        queue = await channel.get_queue(topic.destination.name)
        message = await queue.get(no_ack=True, fail=False)
        await connection.close()
        assert message is not None
        envelope = Envelope.from_json(message.body)
        assert message.message_id == envelope.id
        assert message.content_type == "application/json"
        assert message.correlation_id == "r-9"
        assert message.headers is not None
        assert message.headers["fairlane-id"] == envelope.id


async def test_oversized_event_is_refused_and_the_others_are_confirmed() -> None:
    async with opened(_url()) as topic:
        publisher = RabbitPublisher(topic.destination)
        small = _event("small", b'{"ok":true}')
        large = _event("large", b"x" * (LARGEST_BODY + 1))
        try:
            report = await publisher.publish([small, large])
        finally:
            await publisher.close()
        assert small.id in report.confirmed
        assert large.id in report.refused
        assert small.body in await topic.arrived()
        assert large.body not in await topic.arrived()


async def test_full_queue_that_rejects_publishes_counts_a_try(client: Client) -> None:
    name = f"fairlane-{uuid4()}"
    connection = await aio_pika.connect(_url())
    channel = await connection.channel()
    exchange = await channel.declare_exchange(name, aio_pika.ExchangeType.TOPIC, durable=True)
    queue = await channel.declare_queue(
        name,
        durable=True,
        arguments={"x-max-length": 0, "x-overflow": "reject-publish"},
    )
    await queue.bind(exchange, routing_key="#")
    destination = RabbitExchange(server=RabbitMQ(url=_url()), name=name)
    try:
        async with carrying(client, publishing(destination)), running(client, jobs):
            submitted = await client.enqueue(invoice, Invoice(7), tenant="acme")
            await finished(client, submitted.job_id)

            async def tried() -> bool:
                waiting = await client.events(tenant="acme", state=EventState.WAITING)
                return bool(waiting) and waiting[0].tries >= 1

            await until(tried)
            assert not await client.events(tenant="acme", state=EventState.SET_ASIDE)
    finally:
        await channel.queue_delete(name)
        await channel.exchange_delete(name)
        await connection.close()
