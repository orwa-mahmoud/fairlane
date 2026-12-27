"""The whole way through Kafka: records, jobs, recovery, lag and replay."""

import asyncio
import os
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaProducer

from fairlane import (
    ALL,
    Bridge,
    Client,
    Envelope,
    Intake,
    JobContext,
    JobRegistry,
    JobState,
    Publish,
    Route,
)
from fairlane.application.bridges import receive as receiving
from support.bridges import carrying, order, replies, stored
from support.brokers import open_destination, open_queue
from support.brokers.kafka.incoming import Queue
from support.brokers.kafka.outgoing import read_records
from support.brokers.kafka.server import create_topic, delete_topic
from support.jobs import registry
from support.workers import finished, running, until

_ROOT = Path(__file__).parents[3]


jobs = JobRegistry()


@dataclass(frozen=True)
class Invoice:
    order: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None:
    return None


@pytest_asyncio.fixture
async def records(request: pytest.FixtureRequest) -> AsyncIterator[Queue]:
    async with open_queue(request.config.getoption("--broker")) as queue:
        assert isinstance(queue, Queue)
        yield queue


async def _jobs(client: Client) -> int:
    return sum((await client.counts(tenant=ALL)).values())


async def _refused(client: Client) -> int:
    found = 0
    before = None
    while True:
        page = await client.refused_messages(tenant=ALL, before=before, limit=500)
        found += len(page)
        if len(page) < 500:
            return found
        before = page[-1].sequence


async def test_record_becomes_a_job_and_the_outcome_goes_back(
    client: Client, records: Queue, request: pytest.FixtureRequest
) -> None:
    async with open_destination(request.config.getoption("--broker")) as topic:
        intake = Intake(
            name="orders",
            queue=records.queue,
            routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
        )
        bridge = Bridge(source="billing", intakes=[intake], publish_to=topic.destination)
        async with carrying(client, bridge), running(client, jobs):
            paid = Envelope(
                source="shop",
                id="order-1",
                event="order.paid",
                tenant="acme",
                data={"order": 1},
            )
            await records.put(paid.to_json())
            await until(lambda: _confirmed(records))

            async def told() -> bool:
                return bool(await topic.arrived())

            await until(told)
        (job,) = await stored(client)
        done = await finished(client, job.id)
        assert done.state is JobState.SUCCEEDED
        (body,) = await topic.arrived()
        outcome = Envelope.from_json(body)
        assert outcome.event == "invoice.succeeded"
        assert outcome.tenant == "acme"
        assert outcome.data["job_id"] == job.id


async def test_full_queue_keeps_the_member_and_lag_is_visible(
    client: Client, records: Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(receiving, "FULL_PAUSE_SECONDS", 0.01)
    for number in range(12):
        await records.send(order(number))
    async with carrying(client, Bridge(intakes=[replies(records.queue, most_waiting_jobs=3)])):

        async def three_waiting() -> bool:
            return await _jobs(client) == 3

        await until(three_waiting)
        lag = await records.lag()
        assert sum(lag.values()) == 9
        assert all(left >= 0 for left in lag.values())
        assert await records.assigned_members() == 1
        await records.send(order(12))
        await records.send(order(13))

        async def lag_grew() -> bool:
            return sum((await records.lag()).values()) == 11

        await until(lag_grew)
        assert await _jobs(client) == 3
        assert await records.assigned_members() == 1
        async with running(client, registry):
            await until(lambda: _confirmed(records))
    assert await _jobs(client) == 14
    assert sum((await records.lag()).values()) == 0


async def test_replay_counts_fit_and_no_job_is_created_twice(
    client: Client, records: Queue
) -> None:
    for number in range(6):
        await records.send(order(number))
    await records.put(b"not an envelope")
    await records.put(b"also not an envelope")
    async with carrying(client, Bridge(intakes=[replies(records.queue)])):
        await until(lambda: _confirmed(records))
    first = {job.id for job in await stored(client)}
    assert await records.records() == 8
    assert await _jobs(client) == 6
    assert await _refused(client) == 2
    assert await records.records() == await _jobs(client) + await _refused(client)

    replay = f"fairlane-{uuid4()}"
    assert sum((await records.lag(replay)).values()) == 8
    async with carrying(client, Bridge(intakes=[replies(records.with_group(replay))])):

        async def replayed() -> bool:
            return sum((await records.lag(replay)).values()) == 0

        await until(replayed)
    assert {job.id for job in await stored(client)} == first
    assert await _jobs(client) == 6
    assert await _refused(client) == 2

    await records.reset_offsets()
    async with carrying(client, Bridge(intakes=[replies(records.queue)])):
        await until(lambda: _confirmed(records))
    assert {job.id for job in await stored(client)} == first
    assert await _jobs(client) == 6
    assert await _refused(client) == 2


async def test_rebalance_malformed_record_and_coordinator_loss_skip_nothing(
    client: Client, records: Queue
) -> None:
    for number in range(4):
        await records.put_to(0, order(number).to_json())
    await records.put_to(0, b"broken")
    for number in range(4, 8):
        await records.put_to(1, order(number).to_json())
    first = Bridge(intakes=[replies(records.queue)])
    second = Bridge(intakes=[replies(records.queue)])
    async with carrying(client, first):
        await until(lambda: _jobs_at_least(client, 1))
        async with carrying(client, second):

            async def both_assigned() -> bool:
                return await records.assigned_members() == 2

            await until(both_assigned)
            async with records.coordinator_away():

                async def left_the_group() -> bool:
                    return await records.assigned_members() == 0

                await until(left_the_group, timeout_seconds=30)
            await until(lambda: _confirmed(records), timeout_seconds=30)
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert keys == {f"shop/order-{number}" for number in range(8)}
    assert await _refused(client) == 1
    assert await records.records() == 9


async def test_events_wait_while_kafka_is_away_and_jobs_run_on(
    client: Client, request: pytest.FixtureRequest
) -> None:
    async with open_destination(request.config.getoption("--broker")) as topic:
        async with carrying(client, Bridge(publish_to=topic.destination, source="billing")):
            async with topic.unreachable(), running(client, jobs):
                submitted = [
                    await client.enqueue(invoice, Invoice(number), tenant="acme")
                    for number in range(5)
                ]
                for item in submitted:
                    done = await finished(client, item.job_id)
                    assert done.state is JobState.SUCCEEDED
                waiting = await client.events(tenant="acme")
                assert len(waiting) == 5
                assert await topic.arrived() == []
            async with running(client, jobs):

                async def sent() -> bool:
                    return len(await topic.arrived()) == 5

                await until(sent)
        arrived = [Envelope.from_json(body) for body in await topic.arrived()]
        assert {event.event for event in arrived} == {"invoice.succeeded"}
        assert {event.tenant for event in arrived} == {"acme"}
        assert {event.data["job_id"] for event in arrived} == {item.job_id for item in submitted}


async def test_example_runs_against_the_cluster(tmp_path: Path) -> None:
    servers = os.environ["FAIRLANE_TEST_KAFKA_URL"]
    suffix = uuid4().hex
    orders = f"fairlane-orders-{suffix}"
    events = f"fairlane-events-{suffix}"
    await create_topic(servers, orders)
    await create_topic(servers, events)
    producer = AIOKafkaProducer(bootstrap_servers=servers)
    await producer.start()
    try:
        paid = Envelope(
            source="shop",
            id="4711",
            event="order.paid",
            tenant="acme",
            data={"number": 4711},
        )
        await producer.send_and_wait(orders, paid.to_json())
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(_ROOT / "examples" / "kafka.py"),
            cwd=tmp_path,
            env=os.environ | {"KAFKA_SERVERS": servers, "ORDERS": orders, "JOBS": events},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=60)
        assert process.returncode == 0, stderr.decode()
        text = stdout.decode()
        assert "Invoice for order 4711 of acme" in text
        assert "invoice.succeeded" in text
        (record,) = await read_records([servers], events)
        outcome = Envelope.from_json(record.value)
        assert outcome.event == "invoice.succeeded"
        assert outcome.tenant == "acme"
    finally:
        await producer.stop()
        await delete_topic(servers, orders)
        await delete_topic(servers, events)


async def _confirmed(queue: Queue) -> bool:
    return await queue.unconfirmed() == 0


async def _jobs_at_least(client: Client, count: int) -> bool:
    return await _jobs(client) >= count
