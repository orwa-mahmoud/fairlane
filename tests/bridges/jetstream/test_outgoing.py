"""What JetStream does that other brokers do not when events go out."""

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from uuid import uuid4

import pytest
import pytest_asyncio
from nats.js.api import DiscardPolicy

from fairlane import (
    ALL,
    Bridge,
    Client,
    Envelope,
    EventState,
    Intake,
    JobContext,
    JobRegistry,
    Publish,
    Route,
)
from fairlane.brokers import JetStreamSubject, MemoryBroker, MemoryQueue
from fairlane.domain.bridges.brokers import Delivery, OutgoingEvent
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.jetstream.connection import connect
from fairlane.infrastructure.brokers.jetstream.outgoing import JetStreamPublisher
from support.bridges import carrying, publishing, stored
from support.brokers import open_destination
from support.brokers.jetstream.outgoing import Destination, direct
from support.workers import finished, running, until

jobs = JobRegistry()


@dataclass(frozen=True)
class Invoice:
    number: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None: ...


@dataclass(frozen=True)
class _Held:
    destination: JetStreamSubject
    stream: str


@pytest_asyncio.fixture
async def topic(request: pytest.FixtureRequest) -> AsyncIterator[Destination]:
    async with open_destination(request.config.getoption("--broker")) as destination:
        assert isinstance(destination, Destination)
        yield destination


def _event(name: str, *, event_id: str = "evt-1", body: bytes = b"{}") -> OutgoingEvent:
    return OutgoingEvent(id=event_id, name=name, order="acme/1", headers={}, body=body)


@asynccontextmanager
async def _publisher(destination: JetStreamSubject) -> AsyncIterator[JetStreamPublisher]:
    publisher = JetStreamPublisher(destination)
    try:
        yield publisher
    finally:
        await publisher.close()


@asynccontextmanager
async def _stream(
    topic: Destination,
    *,
    duplicate_window: float = 2.0,
    max_msgs: int = -1,
    max_msg_size: int = -1,
    discard: DiscardPolicy = DiscardPolicy.OLD,
    prefix: str | None = None,
    subjects: Sequence[str] | None = None,
) -> AsyncIterator[_Held]:
    prefix = prefix or f"e{uuid4().hex}"
    stream = f"E{uuid4().hex}"
    keeper = await connect(direct(topic.url))
    try:
        await keeper.jsm().add_stream(
            name=stream,
            subjects=list(subjects) if subjects is not None else [f"{prefix}.>"],
            storage="memory",
            duplicate_window=duplicate_window,
            max_msgs=max_msgs,
            max_msg_size=max_msg_size,
            discard=discard,
        )
        yield _Held(JetStreamSubject(server=topic.destination.server, prefix=prefix), stream)
    finally:
        try:
            await keeper.jsm().delete_stream(stream)
        finally:
            await keeper.close()


async def test_event_name_that_cannot_be_a_subject_is_refused(topic: Destination) -> None:
    async with _publisher(topic.destination) as publisher:
        report = await publisher.publish(
            [_event("invoice.succeeded"), _event("bad name.succeeded", event_id="evt-2")]
        )
    assert list(report.confirmed) == ["evt-1"]
    assert "evt-2" in report.refused
    assert len(await topic.arrived()) == 1


async def test_repeated_id_after_the_window_is_stored_twice_and_makes_one_job(
    client: Client, topic: Destination
) -> None:
    async with _stream(topic, duplicate_window=1.0) as held:
        body = Envelope(
            source="billing",
            id="evt-1",
            event="invoice.succeeded",
            tenant="acme",
            data={"number": 7},
        ).to_json()
        event = _event("invoice.succeeded", body=body)
        async with _publisher(held.destination) as publisher:
            first = await publisher.publish([event])
            assert list(first.confirmed) == ["evt-1"]

            async def stored_twice() -> bool:
                again = await publisher.publish([event])
                arrived = await topic.arrived(held.stream)
                return list(again.confirmed) == ["evt-1"] and len(arrived) == 2

            await until(stored_twice, timeout_seconds=5)
        bodies = await topic.arrived(held.stream)

    broker = MemoryBroker()
    for stored_body in bodies:
        broker.put("events", stored_body)
    route = Route(
        source="billing",
        event="invoice.succeeded",
        job=jobs.kind("invoice", 1),
        tenants=["acme"],
    )
    intake = Intake(
        name="events",
        queue=MemoryQueue(broker=broker, name="events"),
        routes=[route],
        read=_invoice,
    )
    async with carrying(client, Bridge(intakes=[intake])):

        async def taken() -> bool:
            return broker.kept("events") == 0

        await until(taken)
    found = await stored(client)
    assert len(found) == 1
    assert found[0].submission.idempotency_key == "billing/evt-1"


async def test_missing_stream_is_reported_and_jobs_still_run(
    client: Client, topic: Destination
) -> None:
    destination = JetStreamSubject(server=topic.destination.server, prefix=f"missing{uuid4().hex}")
    async with carrying(client, publishing(destination)), running(client, jobs):
        submitted = await client.enqueue(invoice, Invoice(1), tenant="acme")
        done = await finished(client, submitted.job_id)
        assert done.state.name == "SUCCEEDED"

        async def waiting() -> bool:
            events = await client.events(tenant="acme", state=EventState.WAITING)
            return len(events) == 1

        await until(waiting)
    waiting_events = await client.events(tenant=ALL, state=EventState.WAITING)
    assert len(waiting_events) == 1
    async with _publisher(destination) as publisher:
        with pytest.raises(BrokerError, match=destination.prefix):
            await publisher.publish([_event("invoice.succeeded")])


async def test_uncovered_subject_does_not_hide_a_stored_neighbour(topic: Destination) -> None:
    prefix = f"e{uuid4().hex}"
    async with _stream(topic, prefix=prefix, subjects=[f"{prefix}.invoice.>"]) as held:
        async with _publisher(held.destination) as publisher:
            report = await publisher.publish(
                [
                    _event("invoice.succeeded"),
                    _event("payment.succeeded", event_id="evt-2"),
                ]
            )
        assert list(report.confirmed) == ["evt-1"]
        assert report.refused == {}
        assert len(await topic.arrived(held.stream)) == 1


async def test_full_stream_keeps_the_event_waiting(topic: Destination) -> None:
    async with _stream(topic, max_msgs=1, discard=DiscardPolicy.NEW) as held:
        async with _publisher(held.destination) as publisher:
            first = await publisher.publish([_event("invoice.succeeded")])
            second = await publisher.publish([_event("invoice.failed", event_id="evt-2")])
        assert list(first.confirmed) == ["evt-1"]
        assert list(second.confirmed) == []
        assert second.refused == {}


async def test_event_above_the_stream_limit_is_refused(topic: Destination) -> None:
    async with _stream(topic, max_msg_size=128) as held:
        async with _publisher(held.destination) as publisher:
            small = await publisher.publish([_event("invoice.succeeded", body=b"{}")])
            large = await publisher.publish(
                [_event("invoice.failed", event_id="evt-2", body=b"x" * 256)]
            )
        assert list(small.confirmed) == ["evt-1"]
        assert "evt-2" in large.refused
        assert list(large.confirmed) == []


async def test_one_refused_event_does_not_hide_the_stored_ones(topic: Destination) -> None:
    async with _stream(topic, max_msg_size=128) as held:
        async with _publisher(held.destination) as publisher:
            report = await publisher.publish(
                [
                    _event("invoice.succeeded", body=b"{}"),
                    _event("invoice.failed", event_id="evt-2", body=b"x" * 256),
                ]
            )
        assert list(report.confirmed) == ["evt-1"]
        assert "evt-2" in report.refused


def _invoice(delivery: Delivery) -> Envelope:
    envelope = Envelope.from_json(delivery.body)
    return replace(envelope, data={"number": 7})
