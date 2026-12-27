"""A message goes to SQS, becomes a job, and the outcome goes to another queue."""

import asyncio
import json
import os
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from fairlane import (
    ALL,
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
from fairlane.brokers import Sqs, SqsQueue
from fairlane.domain.bridges.brokers import Destination, Queue
from fairlane.infrastructure.brokers.sqs.connection import connect
from support.bridges import carrying, stored
from support.brokers import DestinationUnderTest, QueueUnderTest
from support.brokers.sqs.incoming import opened as opened_queue
from support.brokers.sqs.outgoing import opened as opened_destination
from support.brokers.sqs.server import CREDENTIALS, REGION
from support.workers import finished, running, until

EXAMPLE = Path(__file__).parents[3] / "examples" / "sqs.py"
jobs = JobRegistry()


@dataclass(frozen=True)
class Invoice:
    order: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None:
    return None


def _paid(number: int, *, key: str | None = None) -> Envelope:
    return Envelope(
        source="shop",
        id=f"order-{number}",
        event="order.paid",
        tenant="acme",
        ordering_key=key,
        data={"order": number},
    )


def _intake(queue: Queue) -> Intake:
    route = Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])
    return Intake(name="orders", queue=queue, routes=[route])


def _bridge(incoming: Queue, outgoing: Destination) -> Bridge:
    return Bridge(source="billing", intakes=[_intake(incoming)], publish_to=outgoing)


@asynccontextmanager
async def _both(url: str) -> AsyncIterator[tuple[QueueUnderTest, DestinationUnderTest]]:
    async with (
        opened_queue(url, fifo=True) as incoming,
        opened_destination(url, fifo=True) as outgoing,
    ):
        yield incoming, outgoing


async def test_a_message_becomes_a_job_and_the_outcome_goes_to_the_other_queue(
    client: Client,
) -> None:
    url = os.environ["FAIRLANE_TEST_SQS_URL"]
    async with _both(url) as (queue, destination):
        await queue.send(_paid(1, key="order-1"))
        bridge = _bridge(queue.queue, destination.destination)
        async with carrying(client, bridge), running(client, jobs):

            async def told() -> bool:
                found = await stored(client)
                return (
                    len(found) == 1
                    and found[0].state is JobState.SUCCEEDED
                    and await _events_sent(client)
                )

            await until(told)
        (job,) = await stored(client)
        assert job.state is JobState.SUCCEEDED
        (body,) = await destination.arrived()
        event = Envelope.from_json(body)
        assert event.event == "invoice.succeeded"
        assert event.data["job_id"] == job.id


async def test_jobs_run_on_while_sqs_is_away_and_events_keep_the_order_of_each_key(
    client: Client,
) -> None:
    url = os.environ["FAIRLANE_TEST_SQS_URL"]
    async with _both(url) as (queue, destination):
        bridge = _bridge(queue.queue, destination.destination)
        async with carrying(client, bridge), running(client, jobs):
            async with queue.unreachable(), destination.unreachable():
                first = await client.enqueue(
                    invoice, Invoice(1), tenant="acme", ordering_key="account-a"
                )
                second = await client.enqueue(
                    invoice, Invoice(2), tenant="acme", ordering_key="account-b"
                )
                third = await client.enqueue(
                    invoice, Invoice(3), tenant="acme", ordering_key="account-a"
                )
                for item in (first, second, third):
                    done = await finished(client, item.job_id)
                    assert done.state is JobState.SUCCEEDED
                waiting = await client.events(tenant="acme", state=EventState.WAITING)
                assert len(waiting) == 3
            await until(lambda: _events_sent(client), timeout_seconds=20)
        arrived = [Envelope.from_json(body) for body in await destination.arrived()]
        numbers = {first.job_id: 1, second.job_id: 2, third.job_id: 3}
        seen = {
            key: [
                numbers[str(event.data["job_id"])] for event in arrived if event.ordering_key == key
            ]
            for key in ("account-a", "account-b")
        }
        assert seen["account-a"] == [1, 3]
        assert seen["account-b"] == [2]


async def test_a_message_from_the_dead_letter_queue_makes_one_job(client: Client) -> None:
    url = os.environ["FAIRLANE_TEST_SQS_URL"]
    async with (
        opened_queue(url, fifo=False) as orders,
        opened_queue(url, fifo=False) as dead,
        connect(Sqs(region=REGION, endpoint=url)) as sqs,
    ):
        await _let_messages_come_once(sqs, orders, dead)
        await orders.send(_paid(9))
        assert len(await _receive(sqs, orders)) == 1  # By a consumer that crashes then.
        await until(lambda: _moved_to(sqs, dead, from_queue=orders))
        await sqs.start_message_move_task(
            SourceArn=await _arn(sqs, dead), DestinationArn=await _arn(sqs, orders)
        )
        async with carrying(client, Bridge(intakes=[_intake(orders.queue)])):
            await until(lambda: _stored_and_confirmed(client, orders))
    (job,) = await stored(client)
    assert job.submission.idempotency_key == "shop/order-9"


async def test_the_example_runs_the_whole_way(tmp_path: Path) -> None:
    url = os.environ["FAIRLANE_TEST_SQS_URL"]
    paid = Envelope(
        source="shop", id="4711", event="order.paid", tenant="acme", data={"number": 4711}
    )
    async with (
        opened_queue(url, fifo=False) as orders,
        opened_destination(url, fifo=False) as told,
    ):
        assert isinstance(orders.queue, SqsQueue)
        assert isinstance(told.destination, SqsQueue)
        await orders.send(paid)
        example = await asyncio.create_subprocess_exec(
            sys.executable,
            str(EXAMPLE),
            cwd=tmp_path,
            env=os.environ
            | CREDENTIALS
            | {
                "AWS_REGION": REGION,
                "AWS_ENDPOINT_URL": url,
                "ORDERS_URL": orders.queue.url,
                "JOBS_URL": told.destination.url,
            },
        )
        async with asyncio.timeout(30):
            assert await example.wait() == 0
        (outcome,) = await told.arrived()
    assert Envelope.from_json(outcome).event == "invoice.succeeded"


async def _events_sent(client: Client) -> bool:
    return not await client.events(tenant=ALL, state=EventState.WAITING)


async def _stored_and_confirmed(client: Client, orders: QueueUnderTest) -> bool:
    return len(await stored(client)) == 1 and await orders.unconfirmed() == 0


async def _let_messages_come_once(sqs: Any, queue: QueueUnderTest, dead: QueueUnderTest) -> None:
    """Move a message to ``dead`` once it was received and not confirmed."""
    policy = {"deadLetterTargetArn": await _arn(sqs, dead), "maxReceiveCount": "1"}
    await sqs.set_queue_attributes(
        QueueUrl=_url(queue), Attributes={"RedrivePolicy": json.dumps(policy)}
    )


async def _receive(sqs: Any, queue: QueueUnderTest) -> Sequence[Any]:
    """Look at a message for a second without confirming it."""
    answer = await sqs.receive_message(QueueUrl=_url(queue), VisibilityTimeout=1)
    return cast("Sequence[Any]", answer.get("Messages", []))


async def _moved_to(sqs: Any, dead: QueueUnderTest, *, from_queue: QueueUnderTest) -> bool:
    # SQS moves a message when a consumer asks for it once more.
    assert not await _receive(sqs, from_queue)
    return await dead.unconfirmed() == 1


async def _arn(sqs: Any, queue: QueueUnderTest) -> str:
    answer = await sqs.get_queue_attributes(QueueUrl=_url(queue), AttributeNames=["QueueArn"])
    return str(answer["Attributes"]["QueueArn"])


def _url(queue: QueueUnderTest) -> str:
    assert isinstance(queue.queue, SqsQueue)
    return queue.queue.url
