"""The whole way through RabbitMQ, and what happens when a consumer or the broker is replaced."""

import asyncio
import os
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import aio_pika
import pytest_asyncio

from fairlane import (
    Bridge,
    Client,
    Envelope,
    EventState,
    Intake,
    Job,
    JobContext,
    JobRegistry,
    JobState,
    Publish,
    Route,
)
from fairlane.brokers import RabbitExchange
from support.bridges import carrying, order
from support.brokers.rabbitmq.incoming import Queue
from support.brokers.rabbitmq.incoming import opened as opened_queue
from support.brokers.rabbitmq.outgoing import Destination
from support.brokers.rabbitmq.outgoing import opened as opened_topic
from support.databases import Database
from support.workers import running, until

jobs = JobRegistry()
BACKLOG = 20_000
EXAMPLE = Path(__file__).parents[3] / "examples" / "rabbitmq.py"
BRIDGE = "support.brokers.rabbitmq.run_bridge"
TESTS = Path(__file__).parents[2]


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
    keys = {job.submission.idempotency_key for job in await _jobs(client)}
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
        await until(lambda: _stored_at_least(client, 1))
        leaving.stop()
        async with asyncio.timeout(10):
            await leaving_task
        async with carrying(client, Bridge(intakes=[_intake(orders)])):
            await until(lambda: _all_stored(client, 40), timeout_seconds=30)
            await until(lambda: _gone(orders), timeout_seconds=30)
    for number in range(40):
        found = await client.find("invoice", idempotency_key=f"shop/order-{number}", tenant="acme")
        assert found is not None
    assert len(await _jobs(client)) == 40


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


async def test_events_drain_when_rabbitmq_returns_without_unbounded_memory(
    client: Client, database: Database, topic: Destination
) -> None:
    topic.drop()
    try:
        async with _bridge_process(database.url, topic) as process:
            async with running(client, jobs, jobs_at_once=20):
                await _enqueue_backlog(client)
                await until(lambda: _succeeded(client, BACKLOG), timeout_seconds=90)
                await until(lambda: _waiting_count(client, BACKLOG), timeout_seconds=30)
                large = await _memory_kib(process.pid)
                direct = await client.enqueue(invoice, Invoice("during-outage"), tenant="acme")
                done = await client.wait(direct.job_id, tenant="acme")
                assert done.state is JobState.SUCCEEDED
                await until(lambda: _waiting_count(client, BACKLOG + 1), timeout_seconds=30)
            topic.restore()
            started = asyncio.get_running_loop().time()
            await until(lambda: _queued(topic, BACKLOG + 1), timeout_seconds=90)
            recovered = asyncio.get_running_loop().time() - started
            small = await _memory_kib(process.pid)
    finally:
        topic.restore()
    assert recovered < 90
    assert large <= small + 20_000
    arrived = [Envelope.from_json(body) for body in await topic.arrived()]
    ids = [event.id for event in arrived]
    assert len(ids) == BACKLOG + 1
    assert len(set(ids)) == len(ids)
    _assert_order(arrived)


async def test_example_runs_the_whole_way(tmp_path: Path) -> None:
    queue = f"fairlane-{uuid4()}"
    exchange = f"fairlane-{uuid4()}"
    environment = os.environ | {
        "FAIRLANE_RABBITMQ_URL": os.environ["FAIRLANE_TEST_RABBITMQ_URL"],
        "FAIRLANE_RABBITMQ_QUEUE": queue,
        "FAIRLANE_RABBITMQ_EXCHANGE": exchange,
    }
    try:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(EXAMPLE),
            str(tmp_path / "rabbitmq.sqlite3"),
            cwd=tmp_path,
            env=environment,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=30)
        assert process.returncode == 0, stderr.decode()
        text = stdout.decode()
        assert "Invoice for order 4711 of acme" in text
        assert "invoice.succeeded" in text
    finally:
        await _remove_example(queue, exchange)


async def _told(client: Client, count: int) -> bool:
    waiting = await client.events(tenant="acme", state=EventState.WAITING)
    return len(await _jobs(client)) == count and not waiting


async def _gone(orders: Queue) -> bool:
    return await orders.unconfirmed() == 0


async def _stored_at_least(client: Client, count: int) -> bool:
    return len(await _jobs(client)) >= count


async def _all_stored(client: Client, count: int) -> bool:
    return len(await _jobs(client)) == count


async def _succeeded(client: Client, count: int) -> bool:
    counts = await client.counts(tenant="acme")
    return counts[JobState.SUCCEEDED] == count


async def _waiting_count(client: Client, count: int) -> bool:
    return await _waiting(client) == count


async def _jobs(client: Client) -> Sequence[Job]:
    found: list[Job] = []
    before: int | None = None
    while True:
        page = await client.jobs(tenant="acme", limit=500, before=before)
        found.extend(page)
        if len(page) < 500:
            return found
        before = page[-1].sequence


async def _waiting(client: Client) -> int:
    found = 0
    before: int | None = None
    while True:
        page = await client.events(
            tenant="acme", state=EventState.WAITING, limit=500, before=before
        )
        found += len(page)
        if len(page) < 500:
            return found
        before = page[-1].sequence


async def _queued(topic: Destination, count: int) -> bool:
    return await topic.queued() >= count


async def _enqueue_backlog(client: Client) -> None:
    gate = asyncio.Semaphore(8)

    async def one(number: int) -> None:
        async with gate:
            await client.enqueue(
                invoice,
                Invoice(str(number)),
                tenant="acme",
                ordering_key=f"account-{number % 10}",
            )

    await asyncio.gather(*[one(number) for number in range(BACKLOG)])


def _assert_order(arrived: Sequence[Envelope]) -> None:
    by_key: dict[str, list[str]] = {}
    for event in arrived:
        if event.ordering_key is None:
            continue
        ended = event.data["ended_at"]
        assert isinstance(ended, str)
        by_key.setdefault(event.ordering_key, []).append(ended)
    for times in by_key.values():
        assert times == sorted(times)


async def _memory_kib(pid: int | None) -> int:
    assert pid is not None
    process = await asyncio.create_subprocess_exec(
        "/bin/ps",
        "-o",
        "rss=",
        "-p",
        str(pid),
        stdout=asyncio.subprocess.PIPE,
    )
    stdout, _ = await process.communicate()
    return int(stdout.decode().strip())


@asynccontextmanager
async def _bridge_process(
    database: str, topic: Destination
) -> AsyncIterator[asyncio.subprocess.Process]:
    exchange = topic.destination
    assert isinstance(exchange, RabbitExchange)
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        BRIDGE,
        database,
        exchange.server.url,
        exchange.name,
        cwd=TESTS,
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.terminate()
        await process.wait()


async def _remove_example(queue: str, exchange: str) -> None:
    connection = await aio_pika.connect(os.environ["FAIRLANE_TEST_RABBITMQ_URL"])
    try:
        channel = await connection.channel()
        await channel.queue_delete(queue)
        await channel.exchange_delete(queue)
        await channel.queue_delete(f"{exchange}-events")
        await channel.exchange_delete(exchange)
    finally:
        await connection.close()
