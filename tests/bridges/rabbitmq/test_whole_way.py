"""The whole way through RabbitMQ, and what happens when a consumer or the broker is replaced."""

import asyncio
import os
import sys
from collections import defaultdict
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import aio_pika
import pytest_asyncio
from aio_pika import ExchangeType, Message

from fairlane import (
    Bridge,
    Client,
    Envelope,
    EventState,
    Intake,
    JobContext,
    JobRegistry,
    JobState,
    Publish,
    Route,
)
from fairlane.domain.bridges.events import StoredEvent
from support.bridges import carrying, order, stored
from support.brokers.rabbitmq.incoming import Queue
from support.brokers.rabbitmq.incoming import opened as opened_queue
from support.brokers.rabbitmq.outgoing import Destination
from support.brokers.rabbitmq.outgoing import opened as opened_topic
from support.workers import running, until

jobs = JobRegistry()
BACKLOG = 300
KEYS = 10
EXAMPLE = Path(__file__).parents[3] / "examples" / "rabbitmq.py"


@dataclass(frozen=True)
class Invoice:
    text: str


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None: ...


@pytest_asyncio.fixture
async def orders() -> AsyncIterator[Queue]:
    async with opened_queue(os.environ["FAIRLANE_TEST_RABBITMQ_URL"]) as queue:
        assert isinstance(queue, Queue)
        yield queue


@pytest_asyncio.fixture
async def topic() -> AsyncIterator[Destination]:
    async with opened_topic(os.environ["FAIRLANE_TEST_RABBITMQ_URL"]) as destination:
        yield destination


def _intake(queue: Queue) -> Intake:
    route = Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])
    return Intake(name="orders", queue=queue.queue, routes=[route])


def _bridge(queue: Queue, topic: Destination) -> Bridge:
    return Bridge(intakes=[_intake(queue)], publish_to=topic.destination, source="billing")


async def test_two_consumers_run_messages_and_tell_rabbitmq_how_each_job_ended(
    client: Client, orders: Queue, topic: Destination
) -> None:
    bridges = [_bridge(orders, topic), _bridge(orders, topic)]
    async with (
        carrying(client, bridges[0]),
        carrying(client, bridges[1]),
        running(client, jobs),
    ):
        for number in range(20):
            await orders.send(order(number))
        await until(lambda: _told(client, 20), timeout_seconds=30)
        await until(lambda: _queued(topic, 20), timeout_seconds=30)
        await until(lambda: _gone(orders))
        events = [Envelope.from_json(body) for body in await topic.arrived()]
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert keys == {f"shop/order-{number}" for number in range(20)}
    assert {event.event for event in events} == {"invoice.succeeded"}
    assert len(events) == 20
    assert len({event.id for event in events}) == 20
    for number in range(20):
        found = await client.find("invoice", idempotency_key=f"shop/order-{number}", tenant="acme")
        assert found is not None
        assert found.state is JobState.SUCCEEDED


async def test_replaced_consumer_keeps_every_job_by_its_message_id(
    client: Client, orders: Queue
) -> None:
    staying = Bridge(intakes=[_intake(orders)])
    leaving = Bridge(intakes=[_intake(orders)])
    async with carrying(client, staying):
        leaving_task = asyncio.create_task(leaving.run(client))
        for number in range(40):
            await orders.send(order(number))
        await until(lambda: _stored(client, 1))
        leaving.stop()
        async with asyncio.timeout(10):
            await leaving_task
        async with carrying(client, Bridge(intakes=[_intake(orders)])):
            await until(lambda: _stored(client, 40), timeout_seconds=30)
            await until(lambda: _gone(orders), timeout_seconds=30)
    for number in range(40):
        found = await client.find("invoice", idempotency_key=f"shop/order-{number}", tenant="acme")
        assert found is not None
    assert len(await stored(client)) == 40


async def test_jobs_run_while_rabbitmq_is_away(
    client: Client, orders: Queue, topic: Destination
) -> None:
    async with carrying(client, _bridge(orders, topic)), running(client, jobs):
        async with orders.unreachable(), topic.unreachable():
            submitted = await client.enqueue(invoice, Invoice("direct"), tenant="acme")
            done = await client.wait(submitted.job_id, tenant="acme")
            assert done.state is JobState.SUCCEEDED
            waiting = await client.events(tenant="acme", state=EventState.WAITING)
            assert len(waiting) == 1
        await until(lambda: _told(client, 1), timeout_seconds=30)
        await until(lambda: _queued(topic, 1), timeout_seconds=30)
        (event,) = [Envelope.from_json(body) for body in await topic.arrived()]
        assert event.id == waiting[0].id


async def test_events_go_out_in_the_order_of_each_key_after_an_outage(
    client: Client, topic: Destination
) -> None:
    async with carrying(client, Bridge(publish_to=topic.destination, source="billing")):
        async with topic.unreachable(), running(client, jobs, jobs_at_once=20):
            for number in range(BACKLOG):
                key = f"account-{number % KEYS}"
                await client.enqueue(invoice, Invoice(str(number)), tenant="acme", ordering_key=key)
            await until(lambda: _all_wait(client, BACKLOG), timeout_seconds=60)
        await until(lambda: _told(client, BACKLOG), timeout_seconds=60)
        await until(lambda: _queued(topic, BACKLOG))
    arrived = [Envelope.from_json(body) for body in await topic.arrived()]
    assert len({event.id for event in arrived}) == len(arrived) == BACKLOG
    ends: dict[str | None, list[str]] = defaultdict(list)
    for event in arrived:
        ends[event.ordering_key].append(str(event.data["ended_at"]))
    assert len(ends) == KEYS
    for times in ends.values():
        assert times == sorted(times)


async def test_example_runs_the_whole_way(tmp_path: Path) -> None:
    url = os.environ["FAIRLANE_TEST_RABBITMQ_URL"]
    orders, told = f"orders-{uuid4()}", f"jobs-{uuid4()}"
    paid = Envelope(
        source="shop", id="4711", event="order.paid", tenant="acme", data={"number": 4711}
    )
    async with await aio_pika.connect(url) as connection, connection.channel() as channel:
        incoming = await channel.declare_exchange(orders, ExchangeType.TOPIC, durable=True)
        waiting = await channel.declare_queue(
            orders, durable=True, arguments={"x-queue-type": "classic"}
        )
        outgoing = await channel.declare_exchange(told, ExchangeType.TOPIC, durable=True)
        events = await channel.declare_queue(told, exclusive=True)
        await waiting.bind(incoming, routing_key=paid.event)
        await events.bind(outgoing, routing_key="#")
        try:
            await incoming.publish(Message(paid.to_json()), routing_key=paid.event)
            example = await asyncio.create_subprocess_exec(
                sys.executable,
                str(EXAMPLE),
                cwd=tmp_path,
                env=os.environ | {"RABBITMQ_URL": url, "ORDERS": orders, "JOBS": told},
            )
            async with asyncio.timeout(30):
                assert await example.wait() == 0
            outcome = await events.get(no_ack=True)
        finally:
            await waiting.delete(if_unused=False, if_empty=False)
            await incoming.delete()
            await outgoing.delete()
    assert Envelope.from_json(outcome.body).event == "invoice.succeeded"


async def _told(client: Client, count: int) -> bool:
    return len(await stored(client)) == count and not await _waiting(client)


async def _gone(orders: Queue) -> bool:
    return await orders.unconfirmed() == 0


async def _stored(client: Client, count: int) -> bool:
    return len(await stored(client)) >= count


async def _all_wait(client: Client, count: int) -> bool:
    return len(await _waiting(client)) == count


async def _waiting(client: Client) -> Sequence[StoredEvent]:
    return await client.events(tenant="acme", state=EventState.WAITING, limit=500)


async def _queued(topic: Destination, count: int) -> bool:
    return await topic.queued() >= count
