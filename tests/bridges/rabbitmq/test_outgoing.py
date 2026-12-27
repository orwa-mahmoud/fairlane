"""What only RabbitMQ has to get right when it is told how a job ended."""

import asyncio
from dataclasses import dataclass
from os import environ
from uuid import uuid4

import aio_pika

from fairlane import Client, Envelope, EventState, JobContext, JobRegistry, Publish
from fairlane.brokers import RabbitExchange, RabbitMQ
from support.bridges import carrying, publishing
from support.brokers.rabbitmq.outgoing import opened
from support.workers import finished, running, until

jobs = JobRegistry()


@dataclass(frozen=True)
class Invoice:
    number: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None: ...


def _url() -> str:
    return environ["FAIRLANE_TEST_RABBITMQ_URL"]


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

            async def sent() -> bool:
                return not await client.events(tenant="acme", state=EventState.WAITING)

            await until(sent)
        (body,) = await topic.arrived()
        assert Envelope.from_json(body).id == event.id


async def test_missing_exchange_leaves_the_event_waiting(client: Client) -> None:
    destination = RabbitExchange(server=RabbitMQ(url=_url()), name=f"fairlane-{uuid4()}")
    async with carrying(client, publishing(destination)), running(client, jobs):
        submitted = await client.enqueue(invoice, Invoice(2), tenant="acme")
        await finished(client, submitted.job_id)
        await asyncio.sleep(0.2)  # Long enough for a send that fails.
        waiting = await client.events(tenant="acme", state=EventState.WAITING)
        assert len(waiting) == 1
        assert not await client.events(tenant="acme", state=EventState.SET_ASIDE)


async def test_drop_between_publish_and_confirm_retries_the_same_event(client: Client) -> None:
    async with opened(_url()) as topic:
        async with carrying(client, publishing(topic.destination)), running(client, jobs):
            first = await client.enqueue(invoice, Invoice(3), tenant="acme")
            await finished(client, first.job_id)

            async def first_sent() -> bool:
                return not await client.events(tenant="acme", state=EventState.WAITING)

            await until(first_sent)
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

            async def second_sent() -> bool:
                return not await client.events(tenant="acme", state=EventState.WAITING)

            await until(second_sent)
        arrived = [Envelope.from_json(body) for body in await topic.arrived()]
        assert waiting[0].id in {event.id for event in arrived}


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

            async def sent() -> bool:
                return not await client.events(tenant="acme", state=EventState.WAITING)

            await until(sent)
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

            async def sent() -> bool:
                return not await client.events(tenant="acme", state=EventState.WAITING)

            await until(sent)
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
