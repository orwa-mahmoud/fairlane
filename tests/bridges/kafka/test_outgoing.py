"""What only Kafka has to get right when it is told what happened to jobs."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaProducer

from fairlane import ALL, Bridge, Client, Envelope, Intake, RefusalReason, Route
from fairlane.brokers import KafkaTopic, MemoryBroker, MemoryQueue
from fairlane.domain.bridges.brokers import OutgoingEvent
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.outgoing import KafkaPublisher
from support.bridges import carrying, stored
from support.brokers import open_destination
from support.brokers.kafka.outgoing import Destination, read_records
from support.jobs import reply
from support.workers import until

_HOLD = "acme/hold"
_SMALL_TOPIC_BYTES = 4096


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
            "fairlane-id": envelope.id,
            "correlation-id": envelope.correlation_id or "",
        },
        body=envelope.to_json(),
    )


class _HoldOneOrder:
    """A producer whose records for one ordering key never receive an answer."""

    def __init__(self, **options: Any) -> None:
        self._producer = AIOKafkaProducer(**options)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._producer, name)

    async def send(self, topic: str, **options: Any) -> asyncio.Future[object]:
        future: asyncio.Future[object] = await self._producer.send(topic, **options)
        if options.get("key") == _HOLD.encode():
            return asyncio.get_running_loop().create_future()
        return future


@pytest_asyncio.fixture
async def topic(request: pytest.FixtureRequest) -> AsyncIterator[Destination]:
    async with open_destination(request.config.getoption("--broker")) as destination:
        assert isinstance(destination, Destination)
        yield destination


async def test_produce_timeout_retries_with_the_same_id_and_keeps_order(
    topic: Destination, monkeypatch: pytest.MonkeyPatch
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


async def test_one_silent_partition_still_confirms_the_others(
    topic: Destination, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fairlane.infrastructure.brokers.kafka.outgoing.PUBLISH_SECONDS", 1.0)
    monkeypatch.setattr(
        "fairlane.infrastructure.brokers.kafka.outgoing.AIOKafkaProducer", _HoldOneOrder
    )
    held = _event(1, order=_HOLD)
    kept = [_event(2, order="acme/account-2"), _event(3, order="acme/account-3")]
    publisher = KafkaPublisher(topic.destination)
    try:
        report = await publisher.publish([held, *kept])
    finally:
        await publisher.close()
    assert held.id not in report.confirmed
    assert held.id not in report.refused
    assert set(report.confirmed) == {event.id for event in kept}
    arrived = [Envelope.from_json(body) for body in await topic.arrived()]
    assert {event.id for event in arrived} >= {event.id for event in kept}


async def test_old_schema_with_a_route_becomes_a_job_and_one_without_is_kept(
    client: Client, topic: Destination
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


async def test_event_too_large_for_the_topic_is_refused_and_neighbours_arrive(
    topic: Destination,
) -> None:
    small = await topic.make_topic(max_message_bytes=_SMALL_TOPIC_BYTES)
    publisher = KafkaPublisher(small)
    huge = OutgoingEvent(
        id="too-big",
        name="invoice.succeeded",
        order="acme/account-1",
        headers={"fairlane-id": "too-big"},
        body=b"x" * (_SMALL_TOPIC_BYTES + 1),
    )
    neighbour = _event(1)
    other = _event(2, order="acme/other-3")
    try:
        report = await publisher.publish([huge, neighbour, other])
        arrived = [
            Envelope.from_json(record.value)
            for record in await read_records(list(small.cluster.servers), small.name)
        ]
    finally:
        await publisher.close()
        await topic.remove_topic(small.name)
    assert huge.id in report.refused
    assert set(report.confirmed) == {neighbour.id, other.id}
    assert {event.id for event in arrived} == {neighbour.id, other.id}


async def test_missing_topic_is_named_and_the_same_publisher_goes_on(
    topic: Destination,
) -> None:
    missing = KafkaTopic(
        cluster=topic.destination.cluster,
        name=f"fairlane-missing-{uuid4()}",
    )
    publisher = KafkaPublisher(missing)
    event = _event(1)
    try:
        with pytest.raises(BrokerError, match=missing.name):
            await publisher.publish([event])
        created = await topic.make_topic(missing.name)
        report = await publisher.publish([event])
        arrived = [
            Envelope.from_json(record.value)
            for record in await read_records(list(created.cluster.servers), created.name)
        ]
    finally:
        await publisher.close()
        await topic.remove_topic(missing.name)
    assert list(report.confirmed) == [event.id]
    assert [item.id for item in arrived] == [event.id]


async def test_close_returns_when_the_cluster_does_not_answer(
    topic: Destination, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fairlane.infrastructure.brokers.kafka.outgoing.PUBLISH_SECONDS", 1.0)
    publisher = KafkaPublisher(topic.destination)
    async with topic.unreachable():
        with pytest.raises(BrokerError):
            await publisher.publish([_event(1)])
        async with asyncio.timeout(6):
            await publisher.close()
