"""What every broker has to get right when it is told what happened to jobs."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass

import pytest
import pytest_asyncio

from fairlane import ALL, Client, Envelope, EventState, JobContext, JobRegistry, Publish
from support.bridges import carrying, publishing
from support.brokers import DestinationUnderTest, open_destination
from support.workers import finished, running, until

jobs = JobRegistry()


@dataclass(frozen=True)
class Invoice:
    number: int


@jobs.job("invoice", Invoice, publish=Publish.RESULT)
async def invoice(context: JobContext, payload: Invoice) -> dict[str, int]:
    return {"number": payload.number}


@jobs.job("quiet", Invoice)
async def quiet(context: JobContext, payload: Invoice) -> None: ...


@pytest_asyncio.fixture
async def topic(request: pytest.FixtureRequest) -> AsyncIterator[DestinationUnderTest]:
    async with open_destination(request.config.getoption("--broker")) as destination:
        yield destination


async def _sent(client: Client) -> bool:
    return not await client.events(tenant=ALL, state=EventState.WAITING)


async def _arrived(topic: DestinationUnderTest) -> list[Envelope]:
    return [Envelope.from_json(body) for body in await topic.arrived()]


async def test_ended_job_is_told_with_its_result(
    client: Client, topic: DestinationUnderTest
) -> None:
    async with carrying(client, publishing(topic.destination)), running(client, jobs):
        silent = await client.enqueue(quiet, Invoice(0), tenant="acme")
        told = await client.enqueue(invoice, Invoice(7), tenant="acme", correlation_id="r-1")
        await finished(client, silent.job_id)
        await finished(client, told.job_id)
        await until(lambda: _sent(client))
    (event,) = await _arrived(topic)
    assert (event.source, event.event, event.tenant) == ("billing", "invoice.succeeded", "acme")
    assert event.correlation_id == "r-1"
    assert event.data["job_id"] == told.job_id
    assert event.data["result"] == {"number": 7}


async def test_events_wait_in_the_database_while_the_broker_is_down(
    client: Client, topic: DestinationUnderTest
) -> None:
    async with carrying(client, publishing(topic.destination)), running(client, jobs):
        async with topic.unreachable():
            for number in range(3):
                submitted = await client.enqueue(invoice, Invoice(number), tenant="acme")
                await finished(client, submitted.job_id)
            await asyncio.sleep(0.1)  # Long enough for a send that fails.
            waiting = await client.events(tenant="acme", state=EventState.WAITING)
            assert len(waiting) == 3
        await until(lambda: _sent(client))
    # A receiver tells a repeated event by its id.
    assert {event.id for event in await _arrived(topic)} == {event.id for event in waiting}


async def test_events_of_one_key_arrive_in_the_order_of_their_jobs(
    client: Client, topic: DestinationUnderTest
) -> None:
    async with running(client, jobs):
        for number in range(6):
            submitted = await client.enqueue(
                invoice, Invoice(number), tenant="acme", ordering_key="account-1"
            )
        await finished(client, submitted.job_id)
    first, second = publishing(topic.destination), publishing(topic.destination)
    async with carrying(client, first), carrying(client, second):
        await until(lambda: _sent(client))
    results = [event.data["result"] for event in await _arrived(topic)]
    assert results == [{"number": number} for number in range(6)]
