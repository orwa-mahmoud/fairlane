"""The whole way through JetStream: a message becomes a job, and the outcome goes out."""

import asyncio
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import pytest_asyncio

from fairlane import (
    Bridge,
    Client,
    Envelope,
    Intake,
    JobContext,
    JobRegistry,
    Publish,
    Route,
)
from fairlane.brokers import JetStreamConsumer
from support.bridges import carrying, stored
from support.brokers import open_destination, open_queue
from support.brokers.jetstream.incoming import JetStreamQueue
from support.brokers.jetstream.outgoing import Destination
from support.brokers.jetstream.server import (
    add_stream,
    bodies,
    connected,
    delete_stream,
    message_count,
    settings,
)
from support.workers import running, until

ROOT = Path(__file__).parents[3]
jobs = JobRegistry()


@dataclass(frozen=True)
class Invoice:
    number: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> dict[str, int]:
    return {"number": payload.number}


@pytest_asyncio.fixture
async def orders() -> AsyncIterator[JetStreamQueue]:
    async with open_queue("jetstream") as queue:
        assert isinstance(queue, JetStreamQueue)
        yield queue


@pytest_asyncio.fixture
async def events() -> AsyncIterator[Destination]:
    async with open_destination("jetstream") as destination:
        assert isinstance(destination, Destination)
        yield destination


def _paid(number: int) -> Envelope:
    return Envelope(
        source="shop",
        id=f"order-{number}",
        event="order.paid",
        tenant="acme",
        data={"number": number},
    )


def _intake(queue: JetStreamQueue, *, most_waiting_jobs: int = 10_000) -> Intake:
    return Intake(
        name="orders",
        queue=queue.queue,
        routes=[
            Route(
                source="shop",
                event="order.paid",
                job=jobs.kind("invoice", 1),
                tenants=["acme"],
            )
        ],
        most_waiting_jobs=most_waiting_jobs,
    )


async def _all_confirmed(queue: JetStreamQueue) -> bool:
    return await queue.unconfirmed() == 0


async def test_message_becomes_a_job_and_the_outcome_goes_to_another_stream(
    client: Client, orders: JetStreamQueue, events: Destination
) -> None:
    bridge = Bridge(
        intakes=[_intake(orders)],
        publish_to=events.destination,
        source="billing",
    )
    async with carrying(client, bridge), running(client, jobs):
        await orders.send(_paid(7))
        await until(lambda: _all_confirmed(orders))

        async def told() -> bool:
            return len(await events.arrived()) == 1

        await until(told)
    found = await stored(client)
    assert len(found) == 1
    assert found[0].submission.idempotency_key == "shop/order-7"
    (body,) = await events.arrived()
    outcome = Envelope.from_json(body)
    assert outcome.event == "invoice.succeeded"
    assert outcome.tenant == "acme"


async def test_replay_after_retention_keeps_stored_jobs_and_loses_the_rest(
    client: Client,
) -> None:
    url = os.environ["FAIRLANE_TEST_NATS_URL"]
    token = uuid4().hex
    stream = f"R{token}"
    consumer = f"C{token}"
    prefix = f"r{token}"
    async with connected(url) as nats:
        await add_stream(nats, stream, [prefix, f"{prefix}.>"], max_age=1.0)
        try:
            queue = JetStreamConsumer(
                server=settings(url),
                stream=stream,
                name=consumer,
                create_for=[f"{prefix}.>"],
            )
            intake = Intake(
                name="orders",
                queue=queue,
                routes=[
                    Route(
                        source="shop",
                        event="order.paid",
                        job=jobs.kind("invoice", 1),
                        tenants=["acme"],
                    )
                ],
                most_waiting_jobs=2,
            )
            for number in (1, 2, 3):
                await nats.jetstream().publish(f"{prefix}.{number}", _paid(number).to_json())

            async with carrying(client, Bridge(intakes=[intake])):

                async def two_jobs() -> bool:
                    return len(await stored(client)) == 2

                await until(two_jobs)

            async def expired() -> bool:
                return await message_count(nats, stream) == 0

            await until(expired, timeout_seconds=5)
            async with carrying(client, Bridge(intakes=[intake])):

                async def caught_up() -> bool:
                    info = await nats.jetstream().consumer_info(stream, consumer)
                    return (info.num_pending or 0) + (info.num_ack_pending or 0) == 0

                await until(caught_up)
            found = await stored(client)
            assert [job.submission.idempotency_key for job in found] == [
                "shop/order-1",
                "shop/order-2",
            ]
            assert await message_count(nats, stream) == 0
        finally:
            await delete_stream(nats, stream)


@asynccontextmanager
async def _example_streams(url: str) -> AsyncIterator[dict[str, str]]:
    token = uuid4().hex
    names = {
        "NATS_URL": url,
        "NATS_ORDERS_STREAM": f"ORDERS{token}",
        "NATS_JOBS_STREAM": f"JOBS{token}",
        "NATS_CONSUMER": f"fairlane{token}",
        "NATS_ORDERS_SUBJECT": f"orders{token}.paid",
        "NATS_ORDERS_FILTER": f"orders{token}.>",
        "NATS_JOBS_PREFIX": f"jobs{token}",
    }
    async with connected(url) as nats:
        await add_stream(
            nats,
            names["NATS_ORDERS_STREAM"],
            [f"orders{token}.>"],
        )
        await add_stream(
            nats,
            names["NATS_JOBS_STREAM"],
            [f"{names['NATS_JOBS_PREFIX']}.>"],
        )
        try:
            yield names
        finally:
            await delete_stream(nats, names["NATS_ORDERS_STREAM"])
            await delete_stream(nats, names["NATS_JOBS_STREAM"])


async def test_example_runs_the_whole_way(tmp_path: Path) -> None:
    url = os.environ["FAIRLANE_TEST_NATS_URL"]
    async with _example_streams(url) as names:
        paid = Envelope(
            source="shop",
            id="4711",
            event="order.paid",
            tenant="acme",
            data={"number": 4711},
        )
        async with connected(url) as nats:
            await nats.jetstream().publish(names["NATS_ORDERS_SUBJECT"], paid.to_json())
            clean = {
                key: value
                for key, value in os.environ.items()
                if not key.startswith("FAIRLANE_TEST_")
            }
            process = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, str(ROOT / "examples" / "nats.py"), str(tmp_path / "nats.db")],
                cwd=tmp_path,
                env=clean | names,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
        assert process.returncode == 0, process.stderr
        async with connected(url) as nats:
            stored_events = await bodies(nats, names["NATS_JOBS_STREAM"])
        assert stored_events
        assert "invoice.succeeded" in process.stdout
