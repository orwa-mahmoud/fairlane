"""What only Kafka has to get right when it is told what happened to jobs."""

import asyncio
from uuid import uuid4

import pytest
import pytest_asyncio

from fairlane import ALL, Bridge, Client, Envelope, Intake, RefusalReason, Route
from fairlane.brokers import Kafka, KafkaTopic, MemoryBroker, MemoryQueue
from fairlane.domain.bridges.brokers import OutgoingEvent
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.outgoing import MAX_REQUEST_BYTES, KafkaPublisher
from support.bridges import carrying, stored
from support.brokers import DestinationUnderTest, open_destination
from support.brokers.kafka.outgoing import read_records
from support.jobs import reply
from support.workers import until


def _event(number: int, *, order: str = "acme/account-1", schema: int = 1) -> OutgoingEvent:
    envelope = Envelope(
        source="billing",
        id=f"event-{number}",
        event="invoice.succeeded",
        schema=schema,
        tenant="acme",
        ordering_key="account-1",
        correlation_id=f"r-{number}",
        data={"text": "hi"},
    )
    return OutgoingEvent(
        id=envelope.id,
        name=envelope.event,
        order=order,
        headers={
            "fairlane-source": envelope.source,
            "fairlane-event": envelope.event,
            "correlation-id": envelope.correlation_id or "",
        },
        body=envelope.to_json(),
    )


@pytest_asyncio.fixture
async def topic(request: pytest.FixtureRequest) -> DestinationUnderTest:
    async with open_destination(request.config.getoption("--broker")) as destination:
        yield destination


async def test_produce_timeout_retries_with_the_same_id_and_keeps_order(
    topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fairlane.infrastructure.brokers.kafka.outgoing.PUBLISH_SECONDS", 1.0)
    publisher = KafkaPublisher(topic.destination)
    events = [_event(number) for number in range(3)]
    try:
        async with topic.unreachable():
            with pytest.raises(BrokerError):
                await publisher.publish(events)
        report = await publisher.publish(events)
    finally:
        await publisher.close()
    assert list(report.confirmed) == [event.id for event in events]
    records = await read_records(list(topic.destination.cluster.servers), topic.destination.name)
    arrived = [Envelope.from_json(record.value) for record in records]
    assert [event.id for event in arrived] == [event.id for event in events]
    assert [record.key for record in records] == [event.order.encode() for event in events]
    assert [dict(record.headers)["fairlane-id"] for record in records] == [
        event.id.encode() for event in events
    ]
    assert [dict(record.headers)["correlation-id"] for record in records] == [
        f"r-{number}".encode() for number in range(3)
    ]


async def test_old_schema_with_a_route_becomes_a_job_and_one_without_is_kept(
    client: Client, topic: DestinationUnderTest
) -> None:
    publisher = KafkaPublisher(topic.destination)
    current, old = _event(1, schema=1), _event(2, schema=2)
    try:
        report = await publisher.publish([current, old])
    finally:
        await publisher.close()
    assert set(report.confirmed) == {current.id, old.id}

    broker = MemoryBroker()
    queue = MemoryQueue(broker=broker, name="events")
    for body in await topic.arrived():
        broker.put("events", body)
    intake = Intake(
        name="events",
        queue=queue,
        routes=[
            Route(
                source="billing",
                event="invoice.succeeded",
                job=reply,
                tenants=["acme"],
                schema=1,
            )
        ],
    )
    async with carrying(client, Bridge(intakes=[intake])):

        async def both_left() -> bool:
            return broker.kept("events") == 0

        await until(both_left)
    found = await stored(client)
    assert [job.submission.idempotency_key for job in found] == ["billing/event-1"]
    (refused,) = await client.refused_messages(tenant=ALL)
    assert refused.reason is RefusalReason.NO_ROUTE
    assert refused.body == old.body


async def test_event_too_large_for_kafka_is_refused_and_the_next_one_is_sent(
    topic: DestinationUnderTest,
) -> None:
    publisher = KafkaPublisher(topic.destination)
    huge = OutgoingEvent(
        id="too-big",
        name="invoice.succeeded",
        order="acme/account-1",
        headers={},
        body=b"x" * (MAX_REQUEST_BYTES + 1),
    )
    kept = _event(1)
    try:
        report = await publisher.publish([huge, kept])
    finally:
        await publisher.close()
    assert list(report.confirmed) == [kept.id]
    assert huge.id in report.refused
    arrived = [Envelope.from_json(body) for body in await topic.arrived()]
    assert [event.id for event in arrived] == [kept.id]


async def test_missing_topic_is_named_and_the_next_send_connects_again(
    topic: DestinationUnderTest,
) -> None:
    missing = KafkaTopic(
        cluster=Kafka(servers=list(topic.destination.cluster.servers)),
        name=f"fairlane-missing-{uuid4()}",
    )
    publisher = KafkaPublisher(missing)
    try:
        with pytest.raises(BrokerError, match=missing.name):
            await publisher.publish([_event(1)])
    finally:
        await publisher.close()
    ready = KafkaPublisher(topic.destination)
    try:
        report = await ready.publish([_event(2)])
    finally:
        await ready.close()
    assert list(report.confirmed) == ["event-2"]


async def test_close_returns_when_the_cluster_does_not_answer(
    topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fairlane.infrastructure.brokers.kafka.outgoing.PUBLISH_SECONDS", 1.0)
    publisher = KafkaPublisher(topic.destination)
    async with topic.unreachable():
        with pytest.raises(BrokerError):
            await publisher.publish([_event(1)])
        async with asyncio.timeout(6):
            await publisher.close()
