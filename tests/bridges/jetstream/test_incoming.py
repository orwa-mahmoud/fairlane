"""What only JetStream has to get right when its messages become jobs."""

import asyncio
from collections.abc import AsyncIterator, Sequence

import nats
import pytest
import pytest_asyncio
from nats.js import api

from fairlane import ALL, Bridge, Client, Envelope, Intake, RefusalReason, Route
from fairlane.application.bridges import receive as receiving
from fairlane.application.bridges.going import Stopping
from fairlane.application.bridges.receive import Receiver
from fairlane.bootstrap.brokers import open_queue as open_adapter
from fairlane.brokers import JetStreamConsumer
from fairlane.domain.bridges.brokers import Delivery, IncomingMessages
from fairlane.errors import ConfigurationError
from support.bridges import carrying, order, replies, stored
from support.brokers import open_queue
from support.brokers.jetstream.incoming import JetStreamQueue
from support.jobs import registry, reply
from support.workers import running, until


@pytest_asyncio.fixture
async def orders() -> AsyncIterator[JetStreamQueue]:
    async with open_queue("jetstream") as queue:
        assert isinstance(queue, JetStreamQueue)
        yield queue


async def _all_confirmed(queue: JetStreamQueue) -> bool:
    return await queue.unconfirmed() == 0


async def _failed(client: Client, queue: JetStreamConsumer) -> None:
    task = asyncio.create_task(Bridge(intakes=[replies(queue)]).run(client))
    with pytest.raises(ConfigurationError):
        await task
    assert await stored(client) == []


class _ProcessEndedError(Exception):
    """Stands for a process that is gone before it could tell the broker."""


class _DiesBeforeConfirming:
    def __init__(self, messages: IncomingMessages) -> None:
        self.messages = messages

    async def receive(self, room: int) -> Sequence[Delivery]:
        return await self.messages.receive(room)

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        raise _ProcessEndedError

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        raise _ProcessEndedError

    async def close(self) -> None:
        await self.messages.close()


async def test_redelivery_after_acknowledgement_loss_keeps_one_job(
    client: Client, orders: JetStreamQueue
) -> None:
    intake = replies(orders.queue)
    dying = _DiesBeforeConfirming(open_adapter(orders.queue))
    receiver = Receiver(
        intake,
        dying,
        client.store,
        max_payload_bytes=client.settings.max_payload_bytes,
        stopping=Stopping(),
        wake=client.wake,
    )
    await orders.send(order(1))
    with pytest.raises(_ProcessEndedError):
        await receiver.run()
    await dying.close()
    (first,) = await stored(client)
    assert await orders.unconfirmed() == 1

    async with carrying(client, Bridge(intakes=[intake])):
        await until(lambda: _all_confirmed(orders))
    assert [job.id for job in await stored(client)] == [first.id]


async def test_reconnect_at_capacity_keeps_demand_bounded_and_resumes(
    client: Client, orders: JetStreamQueue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(receiving, "FULL_PAUSE_SECONDS", 0.01)
    for number in range(5):
        await orders.send(order(number))
    intake = replies(orders.queue, most_waiting_jobs=2)
    async with carrying(client, Bridge(intakes=[intake])):

        async def two_waiting() -> bool:
            return len(await stored(client)) == 2

        await until(two_waiting)
        async with orders.unreachable():
            await orders.send(order(5))
        await until(two_waiting)
        assert len(await stored(client)) == 2
        assert await orders.unconfirmed() >= 3
        async with running(client, registry):
            await until(lambda: _all_confirmed(orders))
    assert len(await stored(client)) == 6


async def test_missing_stream_stops_the_bridge(client: Client, orders: JetStreamQueue) -> None:
    missing = JetStreamConsumer(
        server=orders.queue.server,
        stream="NoSuchStream",
        name=orders.consumer,
        create_for=[orders.prefix],
    )
    await _failed(client, missing)


async def test_push_consumer_is_refused(client: Client, orders: JetStreamQueue) -> None:
    connection = await nats.connect(orders.url, allow_reconnect=False)
    try:
        await connection.jetstream().add_consumer(
            orders.stream,
            config=api.ConsumerConfig(
                name="push",
                durable_name="push",
                deliver_subject="deliver.push",
                ack_policy=api.AckPolicy.EXPLICIT,
            ),
        )
    finally:
        await connection.close()
    push = JetStreamConsumer(server=orders.queue.server, stream=orders.stream, name="push")
    await _failed(client, push)


async def test_core_notification_does_not_become_a_job(
    client: Client, orders: JetStreamQueue
) -> None:
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.notify("notice.only", order(1).to_json())
        await orders.send(order(2))
        await until(lambda: _all_confirmed(orders))
    keys = [job.submission.idempotency_key for job in await stored(client)]
    assert keys == ["shop/order-2"]


async def test_subject_outside_the_allow_list_is_not_taken(
    client: Client, orders: JetStreamQueue
) -> None:
    outsider = f"x{orders.prefix}"
    connection = await nats.connect(orders.url, allow_reconnect=False)
    try:
        info = await connection.jetstream().stream_info(orders.stream)
        subjects = [*(info.config.subjects or []), outsider]
        await connection.jetstream().update_stream(config=info.config, subjects=subjects)
        await connection.jetstream().publish(outsider, order(9).to_json())
    finally:
        await connection.close()
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.send(order(1))
        await until(lambda: _all_confirmed(orders))
    assert [job.submission.idempotency_key for job in await stored(client)] == ["shop/order-1"]


async def test_unregistered_event_is_kept_and_the_next_job_runs(
    client: Client, orders: JetStreamQueue
) -> None:
    refused = Envelope(
        source="shop",
        id="order-x",
        event="order.cancelled",
        tenant="acme",
        data={"text": "no"},
    )
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.send(refused)
        await orders.send(order(2))
        await until(lambda: _all_confirmed(orders))
    assert [job.submission.idempotency_key for job in await stored(client)] == ["shop/order-2"]
    (kept,) = await client.refused_messages(tenant=ALL)
    assert kept.reason is RefusalReason.NO_ROUTE


async def test_tenant_the_route_does_not_allow_is_refused(
    client: Client, orders: JetStreamQueue
) -> None:
    route = Route(source="shop", event="order.paid", job=reply, tenants=["acme"])
    intake = Intake(name="orders", queue=orders.queue, routes=[route])
    async with carrying(client, Bridge(intakes=[intake])):
        await orders.send(order(1, tenant="globex"))
        await orders.send(order(2))
        await until(lambda: _all_confirmed(orders))
    assert [job.submission.tenant for job in await stored(client)] == ["acme"]
    refused = await client.refused_messages(tenant=ALL)
    assert [each.reason for each in refused] == [RefusalReason.TENANT_NOT_ALLOWED]


async def test_create_for_makes_a_missing_consumer(client: Client, orders: JetStreamQueue) -> None:
    connection = await nats.connect(orders.url, allow_reconnect=False)
    try:
        await connection.jetstream().delete_consumer(orders.stream, orders.consumer)
    finally:
        await connection.close()
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.send(order(1))
        await until(lambda: _all_confirmed(orders))
    assert len(await stored(client)) == 1
