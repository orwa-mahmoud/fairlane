"""What only JetStream has to get right when its messages become jobs."""

import asyncio
import logging
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from nats.js import api

from fairlane import Bridge, Client
from fairlane.application.bridges import receive as receiving
from fairlane.brokers import JetStreamConsumer
from fairlane.errors import ConfigurationError
from support.bridges import carrying, order, replies, stored
from support.brokers import open_queue
from support.brokers.jetstream.incoming import JetStreamQueue
from support.brokers.jetstream.server import connected
from support.jobs import registry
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


async def test_reconnect_at_capacity_keeps_demand_bounded_and_resumes(
    client: Client, orders: JetStreamQueue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(receiving, "FULL_PAUSE_SECONDS", 0.01)
    for number in range(5):
        await orders.send(order(number))
    intake = replies(orders.queue, most_waiting_jobs=2)
    async with carrying(client, Bridge(intakes=[intake])):

        async def two_jobs(unconfirmed: int) -> bool:
            # A confirmation that a cut connection swallows comes again only after 30 seconds.
            return len(await stored(client)) == 2 and await orders.unconfirmed() == unconfirmed

        await until(lambda: two_jobs(unconfirmed=3))
        async with orders.unreachable():
            await orders.send(order(5))
        await until(lambda: two_jobs(unconfirmed=4))
        async with running(client, registry):
            await until(lambda: _all_confirmed(orders))
    assert len(await stored(client)) == 6


async def test_missing_stream_is_logged_and_taken_once_it_exists(
    client: Client, orders: JetStreamQueue, caplog: pytest.LogCaptureFixture
) -> None:
    async with connected(orders.url) as connection:
        await connection.jetstream().delete_stream(orders.stream)

    async def named() -> bool:
        return any(
            orders.stream in record.getMessage()
            or (
                record.exc_info is not None
                and record.exc_info[1] is not None
                and orders.stream in str(record.exc_info[1])
            )
            for record in caplog.records
        )

    async def one_job() -> bool:
        return len(await stored(client)) == 1

    with caplog.at_level(logging.WARNING, logger="fairlane.bridge"):
        async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
            await until(named)
            async with connected(orders.url) as connection:
                await connection.jetstream().add_stream(
                    name=orders.stream,
                    subjects=[orders.prefix, f"{orders.prefix}.>"],
                    storage=api.StorageType.MEMORY,
                )
            await orders.send(order(1))
            await until(one_job)
    assert [job.submission.idempotency_key for job in await stored(client)] == ["shop/order-1"]


async def test_push_consumer_is_refused(client: Client, orders: JetStreamQueue) -> None:
    async with connected(orders.url) as connection:
        await connection.jetstream().add_consumer(
            orders.stream,
            config=api.ConsumerConfig(
                name="push",
                durable_name="push",
                deliver_subject="deliver.push",
                ack_policy=api.AckPolicy.EXPLICIT,
            ),
        )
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
    async with connected(orders.url) as connection:
        info = await connection.jetstream().stream_info(orders.stream)
        subjects = [*(info.config.subjects or []), outsider]
        await connection.jetstream().update_stream(config=info.config, subjects=subjects)
        await connection.jetstream().publish(outsider, order(9).to_json())
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.send(order(1))
        await until(lambda: _all_confirmed(orders))
    assert [job.submission.idempotency_key for job in await stored(client)] == ["shop/order-1"]


async def test_create_for_makes_a_missing_consumer(client: Client, orders: JetStreamQueue) -> None:
    async with connected(orders.url) as connection:
        await connection.jetstream().delete_consumer(orders.stream, orders.consumer)
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.send(order(1))
        await until(lambda: _all_confirmed(orders))
    assert len(await stored(client)) == 1
