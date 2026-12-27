"""What SQS has to get right when it is told how jobs ended."""

import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from fairlane import ALL, Client, EventState, JobContext, JobRegistry, Publish
from fairlane.brokers import SqsQueue
from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.sqs.outgoing import MESSAGE_BYTES, SqsPublisher
from support.bridges import carrying, publishing
from support.brokers import DestinationUnderTest
from support.brokers.sqs.outgoing import opened, opened_standard
from support.workers import finished, running, until


@pytest_asyncio.fixture
async def topic() -> AsyncIterator[DestinationUnderTest]:
    async with opened(os.environ["FAIRLANE_TEST_SQS_URL"]) as destination:
        yield destination


def _event(
    number: int, *, order: str = "acme/account-1", body: bytes | None = None
) -> OutgoingEvent:
    ident = str(uuid4())
    payload = body if body is not None else f'{{"n":{number}}}'.encode()
    return OutgoingEvent(
        id=ident,
        name="invoice.succeeded",
        order=order,
        headers={"fairlane-id": ident, "fairlane-event": "invoice.succeeded"},
        body=payload,
    )


async def test_partial_batch_failure_retries_only_the_failed_entries(
    topic: DestinationUnderTest,
) -> None:
    publisher = SqsPublisher(topic.destination)
    events = [_event(1), _event(2, order="acme/account-2")]
    held = events[0].id
    try:
        client = await publisher._client_now()
        real = client.send_message_batch
        first = True

        async def partial(**asked: Any) -> Any:
            nonlocal first
            entries = asked["Entries"]
            if first and len(entries) >= 2:
                first = False
                kept = [entry for entry in entries if entry["MessageDeduplicationId"] != held]
                answer = dict(await real(QueueUrl=asked["QueueUrl"], Entries=kept))
                failed = next(
                    entry["Id"] for entry in entries if entry["MessageDeduplicationId"] == held
                )
                answer["Failed"] = [
                    {
                        "Id": failed,
                        "Code": "InternalError",
                        "SenderFault": False,
                        "Message": "try later",
                    }
                ]
                return answer
            return await real(**asked)

        client.send_message_batch = partial
        report = await publisher.publish(events)
        assert events[1].id in report.confirmed
        assert events[0].id not in report.confirmed
        assert events[0].id not in report.refused
        again = await publisher.publish([events[0]])
        assert list(again.confirmed) == [events[0].id]
    finally:
        await publisher.close()
    assert len(await topic.arrived()) == 2


async def test_sqs_itself_can_fail_one_entry_of_a_batch(topic: DestinationUnderTest) -> None:
    publisher = SqsPublisher(topic.destination)
    events = [_event(1), _event(2, order="acme/account-2")]
    try:
        client = await publisher._client_now()
        real = client.send_message_batch

        async def spoil(**asked: Any) -> Any:
            entries = [dict(entry) for entry in asked["Entries"]]
            entries[0]["MessageGroupId"] = "not a group"
            return await real(QueueUrl=asked["QueueUrl"], Entries=entries)

        client.send_message_batch = spoil
        report = await publisher.publish(events)
        assert events[1].id in report.confirmed
        assert events[0].id in report.refused
        assert events[0].id not in report.confirmed
    finally:
        await publisher.close()
    assert len(await topic.arrived()) == 1


async def test_an_event_too_large_for_sqs_is_refused_without_asking(
    topic: DestinationUnderTest,
) -> None:
    publisher = SqsPublisher(topic.destination)
    huge = _event(1, body=b"x" * (MESSAGE_BYTES + 1))
    asked = False
    try:
        client = await publisher._client_now()

        async def watch(**_asked_batch: Any) -> Any:
            nonlocal asked
            asked = True
            raise AssertionError("SQS was asked to take an event that cannot fit.")

        client.send_message_batch = watch
        report = await publisher.publish([huge])
        assert huge.id in report.refused
        assert not asked
    finally:
        await publisher.close()
    assert await topic.arrived() == []


async def test_two_long_orders_keep_different_fifo_groups(topic: DestinationUnderTest) -> None:
    publisher = SqsPublisher(topic.destination)
    shared = "a" * 128
    first = _event(1, order=shared + "-one")
    second = _event(2, order=shared + "-two")
    groups: list[str] = []
    try:
        client = await publisher._client_now()
        real = client.send_message_batch

        async def remember(**asked: Any) -> Any:
            groups.extend(entry["MessageGroupId"] for entry in asked["Entries"])
            return await real(**asked)

        client.send_message_batch = remember
        report = await publisher.publish([first, second])
        assert set(report.confirmed) == {first.id, second.id}
    finally:
        await publisher.close()
    assert len(groups) == 2
    assert groups[0] != groups[1]
    assert all(len(group) <= 128 for group in groups)


async def test_headers_sqs_cannot_carry_are_left_out_and_the_event_is_sent(
    topic: DestinationUnderTest,
) -> None:
    publisher = SqsPublisher(topic.destination)
    event = OutgoingEvent(
        id=str(uuid4()),
        name="invoice.succeeded",
        order="acme/account-1",
        headers={
            "fairlane-id": "kept",
            "bad name": "no",
            "empty": "",
            "AWS.trace": "no",
        },
        body=b'{"ok":true}',
    )
    try:
        report = await publisher.publish([event])
        assert list(report.confirmed) == [event.id]
    finally:
        await publisher.close()
    assert await topic.arrived() == [b'{"ok":true}']


async def test_a_standard_queue_receives_published_events() -> None:
    async with opened_standard(os.environ["FAIRLANE_TEST_SQS_URL"]) as topic:
        publisher = SqsPublisher(topic.destination)
        event = _event(1)
        try:
            report = await publisher.publish([event])
            assert list(report.confirmed) == [event.id]
        finally:
            await publisher.close()
        assert await topic.arrived() == [event.body]


async def test_a_missing_queue_says_what_to_check_without_the_address(
    topic: DestinationUnderTest,
) -> None:
    destination = topic.destination
    missing = SqsQueue(service=destination.service, url=destination.url + "-missing")
    publisher = SqsPublisher(missing)
    try:
        with pytest.raises(BrokerError, match="Check the region") as raised:
            await publisher.publish([_event(1)])
        text = str(raised.value)
        assert "http" not in text
        assert destination.url not in text
    finally:
        await publisher.close()


async def test_bridge_retries_only_the_event_a_batch_did_not_take(
    client: Client, topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    registry = JobRegistry()

    @dataclass(frozen=True)
    class Invoice:
        number: int

    @registry.job("invoice", Invoice, publish=Publish.OUTCOME)
    async def invoice(context: JobContext, payload: Invoice) -> None: ...

    sent: list[tuple[str, ...]] = []
    held_back: list[str] = []
    original = SqsPublisher.publish
    first = True

    async def once_partial(self: SqsPublisher, events: Any) -> SendReport:
        nonlocal first
        report = await original(self, events)
        sent.append(tuple(report.confirmed))
        if first and len(report.confirmed) >= 2:
            first = False
            held_back.append(next(iter(report.confirmed)))
            return SendReport(
                confirmed=[event_id for event_id in report.confirmed if event_id != held_back[0]],
                refused=report.refused,
            )
        return report

    monkeypatch.setattr(SqsPublisher, "publish", once_partial)
    async with running(client, registry):
        for number in range(2):
            submitted = await client.enqueue(invoice, Invoice(number), tenant="acme")
            await finished(client, submitted.job_id)
    waiting = await client.events(tenant=ALL, state=EventState.WAITING)
    assert len(waiting) == 2
    async with carrying(client, publishing(topic.destination)):
        await until(lambda: _none_waiting(client))
    assert len(sent) >= 2
    assert len(sent[0]) == 2
    assert sent[1] == (held_back[0],)
    assert len(await topic.arrived()) == 2


async def _none_waiting(client: Client) -> bool:
    return not await client.events(tenant=ALL, state=EventState.WAITING)
