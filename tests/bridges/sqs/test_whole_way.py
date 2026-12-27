"""A message goes to SQS, becomes a job, and the outcome goes to another queue."""

import asyncio
import json
import os
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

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
from support.brokers.sqs.server import REGION, create_queue, credentials, delete_queue
from support.workers import finished, running, until

ROOT = Path(__file__).parents[3]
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


async def _events_sent(client: Client) -> bool:
    return not await client.events(tenant=ALL, state=EventState.WAITING)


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


async def test_an_unconfirmed_message_comes_back_from_the_dead_letter_queue_once(
    client: Client,
) -> None:
    url = os.environ["FAIRLANE_TEST_SQS_URL"]
    suffix = uuid4().hex
    with credentials():
        async with connect(Sqs(region=REGION, endpoint=url)) as sqs:
            dead = await create_queue(url, fifo=False)
            dead_arn = (await sqs.get_queue_attributes(QueueUrl=dead, AttributeNames=["QueueArn"]))[
                "Attributes"
            ]["QueueArn"]
            created = await sqs.create_queue(
                QueueName=f"fairlane-{suffix}",
                Attributes={
                    "VisibilityTimeout": "1",
                    "RedrivePolicy": json.dumps(
                        {"deadLetterTargetArn": dead_arn, "maxReceiveCount": "1"}
                    ),
                },
            )
            source = created["QueueUrl"]
            try:
                await sqs.send_message(QueueUrl=source, MessageBody=_paid(9).to_json().decode())
                first = await sqs.receive_message(
                    QueueUrl=source, WaitTimeSeconds=2, VisibilityTimeout=1
                )
                assert first.get("Messages")

                async def on_dead_letter() -> bool:
                    held = await sqs.receive_message(
                        QueueUrl=dead, WaitTimeSeconds=1, VisibilityTimeout=5
                    )
                    if held.get("Messages"):
                        await sqs.change_message_visibility(
                            QueueUrl=dead,
                            ReceiptHandle=held["Messages"][0]["ReceiptHandle"],
                            VisibilityTimeout=0,
                        )
                        return True
                    await sqs.receive_message(
                        QueueUrl=source, WaitTimeSeconds=1, VisibilityTimeout=1
                    )
                    return False

                await until(on_dead_letter)
                await sqs.start_message_move_task(SourceArn=dead_arn)

                async def moved() -> bool:
                    attributes = await sqs.get_queue_attributes(
                        QueueUrl=source, AttributeNames=["ApproximateNumberOfMessages"]
                    )
                    return int(attributes["Attributes"]["ApproximateNumberOfMessages"]) >= 1

                await until(moved)
                incoming = SqsQueue(service=Sqs(region=REGION, endpoint=url), url=source)
                bridge = Bridge(intakes=[_intake(incoming)])
                async with carrying(client, bridge), running(client, jobs):

                    async def gone() -> bool:
                        attributes = await sqs.get_queue_attributes(
                            QueueUrl=source,
                            AttributeNames=[
                                "ApproximateNumberOfMessages",
                                "ApproximateNumberOfMessagesNotVisible",
                            ],
                        )
                        waiting = int(attributes["Attributes"]["ApproximateNumberOfMessages"])
                        lent = int(
                            attributes["Attributes"]["ApproximateNumberOfMessagesNotVisible"]
                        )
                        return waiting + lent == 0 and len(await stored(client)) == 1

                    await until(gone)
                assert len(await stored(client)) == 1
            finally:
                await delete_queue(url, source)
                await delete_queue(url, dead)


def test_the_example_runs_the_whole_way(tmp_path: Path) -> None:
    url = os.environ["FAIRLANE_TEST_SQS_URL"]
    paid = Envelope(
        source="shop",
        id="4711",
        event="order.paid",
        tenant="acme",
        data={"number": 4711},
    )

    async def prepare() -> tuple[str, str]:
        with credentials():
            incoming = await create_queue(url, fifo=False)
            outgoing = await create_queue(url, fifo=False)
            async with connect(Sqs(region=REGION, endpoint=url)) as sqs:
                await sqs.send_message(QueueUrl=incoming, MessageBody=paid.to_json().decode())
            return incoming, outgoing

    incoming, outgoing = asyncio.run(prepare())
    try:
        subprocess.run(
            [sys.executable, str(ROOT / "examples" / "sqs.py"), str(tmp_path / "sqs.sqlite3")],
            cwd=tmp_path,
            env=os.environ
            | {
                "AWS_REGION": REGION,
                "AWS_ENDPOINT_URL": url,
                "ORDERS_URL": incoming,
                "JOBS_URL": outgoing,
                "AWS_ACCESS_KEY_ID": "fairlane",
                "AWS_SECRET_ACCESS_KEY": "fairlane",
                "AWS_DEFAULT_REGION": REGION,
            },
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
        body = asyncio.run(_one_body(url, outgoing))
        assert Envelope.from_json(body).event == "invoice.succeeded"
    finally:
        asyncio.run(_drop(url, incoming, outgoing))


async def _one_body(url: str, queue: str) -> bytes:
    with credentials():
        async with connect(Sqs(region=REGION, endpoint=url)) as sqs:
            answer = await sqs.receive_message(
                QueueUrl=queue, MaxNumberOfMessages=1, WaitTimeSeconds=5
            )
            (message,) = answer["Messages"]
            await sqs.delete_message(QueueUrl=queue, ReceiptHandle=message["ReceiptHandle"])
            return str(message["Body"]).encode()


async def _drop(url: str, incoming: str, outgoing: str) -> None:
    await delete_queue(url, incoming)
    await delete_queue(url, outgoing)
