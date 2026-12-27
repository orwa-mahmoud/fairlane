"""What JetStream does that other brokers do not when events go out."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from uuid import uuid4

import pytest
import pytest_asyncio
from nats.js.api import DiscardPolicy
from nats.js.errors import NotFoundError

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


@pytest_asyncio.fixture
async def topic(request: pytest.FixtureRequest) -> AsyncIterator[Destination]:
    async with open_destination(request.config.getoption("--broker")) as destination:
        assert isinstance(destination, Destination)
        yield destination


def _event(name: str, *, event_id: str = "evt-1", body: bytes = b"{}") -> OutgoingEvent:
    return OutgoingEvent(id=event_id, name=name, order="acme/1", headers={}, body=body)


@asynccontextmanager
async def _stream(
    topic: Destination,
    *,
    duplicate_window: float = 2.0,
    max_msgs: int = -1,
    max_msg_size: int = -1,
    max_age: float = 0,
    discard: DiscardPolicy = DiscardPolicy.OLD,
) -> AsyncIterator[JetStreamSubject]:
    prefix = f"e{uuid4().hex}"
    stream = f"E{uuid4().hex}"
    keeper = await connect(direct(topic.url))
    try:
        await keeper.jsm().add_stream(
            name=stream,
            subjects=[f"{prefix}.>"],
            storage="memory",
            duplicate_window=duplicate_window,
            max_msgs=max_msgs,
            max_msg_size=max_msg_size,
            max_age=max_age,
            discard=discard,
        )
        yield JetStreamSubject(server=topic.destination.server, prefix=prefix)
    finally:
        try:
            await keeper.jsm().delete_stream(stream)
        finally:
            await keeper.close()


async def test_event_name_that_cannot_be_a_subject_is_refused(topic: Destination) -> None:
    publisher = JetStreamPublisher(topic.destination)
    try:
        report = await publisher.publish(
            [_event("invoice.succeeded"), _event("bad name.succeeded", event_id="evt-2")]
        )
    finally:
        await publisher.close()
    assert list(report.confirmed) == ["evt-1"]
    assert "evt-2" in report.refused
    assert len(await topic.arrived()) == 1


async def test_two_event_names_never_share_a_subject(topic: Destination) -> None:
    publisher = JetStreamPublisher(topic.destination)
    try:
        report = await publisher.publish(
            [_event("invoice.succeeded"), _event("invoice.failed", event_id="evt-2")]
        )
    finally:
        await publisher.close()
    assert set(report.confirmed) == {"evt-1", "evt-2"}
    keeper = await connect(direct(topic.url))
    try:
        info = await keeper.jsm().stream_info(topic.stream, subjects_filter=">")
        subjects = info.state.subjects or {}
    finally:
        await keeper.close()
    assert set(subjects) == {
        f"{topic.prefix}.invoice.succeeded",
        f"{topic.prefix}.invoice.failed",
    }


async def test_repeated_id_after_the_window_is_stored_twice_and_makes_one_job(
    client: Client, topic: Destination
) -> None:
    async with _stream(topic, duplicate_window=1.0) as destination:
        publisher = JetStreamPublisher(destination)
        body = Envelope(
            source="billing",
            id="evt-1",
            event="invoice.succeeded",
            tenant="acme",
            data={"number": 7},
        ).to_json()
        event = _event("invoice.succeeded", body=body)
        try:
            first = await publisher.publish([event])
            assert list(first.confirmed) == ["evt-1"]

            async def stored_twice() -> bool:
                again = await publisher.publish([event])
                arrived = await _bodies(topic, destination)
                return list(again.confirmed) == ["evt-1"] and len(arrived) == 2

            await until(stored_twice, timeout_seconds=5)
        finally:
            await publisher.close()
        bodies = await _bodies(topic, destination)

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


async def test_lost_acknowledgement_outside_the_window_leaves_a_detectable_replay(
    topic: Destination,
) -> None:
    async with _stream(topic, duplicate_window=1.0) as destination:
        publisher = JetStreamPublisher(destination)
        event = _event(
            "invoice.succeeded",
            body=Envelope(
                source="billing", id="evt-1", event="invoice.succeeded", tenant="acme"
            ).to_json(),
        )
        try:
            await publisher.publish([event])

            async def stored_twice() -> bool:
                await publisher.publish([event])
                return len(await _bodies(topic, destination)) == 2

            await until(stored_twice, timeout_seconds=5)
        finally:
            await publisher.close()
        bodies = await _bodies(topic, destination)
    assert [Envelope.from_json(body).id for body in bodies] == ["evt-1", "evt-1"]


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
    publisher = JetStreamPublisher(destination)
    try:
        with pytest.raises(BrokerError, match=destination.prefix):
            await publisher.publish([_event("invoice.succeeded")])
    finally:
        await publisher.close()


async def test_full_stream_keeps_the_event_waiting(topic: Destination) -> None:
    async with _stream(topic, max_msgs=1, discard=DiscardPolicy.NEW) as destination:
        publisher = JetStreamPublisher(destination)
        try:
            first = await publisher.publish([_event("invoice.succeeded")])
            second = await publisher.publish([_event("invoice.failed", event_id="evt-2")])
        finally:
            await publisher.close()
        assert list(first.confirmed) == ["evt-1"]
        assert list(second.confirmed) == []
        assert second.refused == {}


async def test_event_above_the_stream_limit_is_refused(topic: Destination) -> None:
    async with _stream(topic, max_msg_size=128) as destination:
        publisher = JetStreamPublisher(destination)
        try:
            small = await publisher.publish([_event("invoice.succeeded", body=b"{}")])
            large = await publisher.publish(
                [_event("invoice.failed", event_id="evt-2", body=b"x" * 256)]
            )
        finally:
            await publisher.close()
        assert list(small.confirmed) == ["evt-1"]
        assert "evt-2" in large.refused
        assert list(large.confirmed) == []


async def test_one_refused_event_does_not_hide_the_stored_ones(topic: Destination) -> None:
    async with _stream(topic, max_msg_size=128) as destination:
        publisher = JetStreamPublisher(destination)
        try:
            report = await publisher.publish(
                [
                    _event("invoice.succeeded", body=b"{}"),
                    _event("invoice.failed", event_id="evt-2", body=b"x" * 256),
                ]
            )
        finally:
            await publisher.close()
        assert list(report.confirmed) == ["evt-1"]
        assert "evt-2" in report.refused


async def test_events_stay_when_nobody_is_reading(topic: Destination) -> None:
    publisher = JetStreamPublisher(topic.destination)
    try:
        report = await publisher.publish([_event("invoice.succeeded")])
    finally:
        await publisher.close()
    assert list(report.confirmed) == ["evt-1"]
    assert len(await topic.arrived()) == 1


async def test_expired_event_can_be_stored_again(topic: Destination) -> None:
    async with _stream(topic, max_age=1.0, duplicate_window=1.0) as destination:
        publisher = JetStreamPublisher(destination)
        event = _event("invoice.succeeded")
        try:
            await publisher.publish([event])
            assert len(await _bodies(topic, destination)) == 1

            async def gone_then_stored() -> bool:
                if await _bodies(topic, destination):
                    return False
                again = await publisher.publish([event])
                arrived = await _bodies(topic, destination)
                return list(again.confirmed) == ["evt-1"] and len(arrived) == 1

            await until(gone_then_stored, timeout_seconds=5)
        finally:
            await publisher.close()


def _invoice(delivery: Delivery) -> Envelope:
    envelope = Envelope.from_json(delivery.body)
    return replace(envelope, data={"number": 7})


async def _bodies(topic: Destination, destination: JetStreamSubject) -> list[bytes]:
    keeper = await connect(direct(topic.url))
    try:
        manager = keeper.jsm()
        name = await manager.find_stream_name_by_subject(f"{destination.prefix}.invoice.succeeded")
        info = await manager.stream_info(name)
        if info.state.messages == 0:
            return []
        bodies: list[bytes] = []
        for sequence in range(info.state.first_seq, info.state.last_seq + 1):
            try:
                message = await manager.get_msg(name, seq=sequence)
            except NotFoundError:
                continue
            if message.data is not None:
                bodies.append(message.data)
        return bodies
    finally:
        await keeper.close()
