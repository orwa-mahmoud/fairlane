"""What SQS has to get right when it is told how jobs ended."""

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from botocore.exceptions import ClientError

from fairlane.brokers import Sqs, SqsQueue
from fairlane.domain.bridges.brokers import Destination, OutgoingEvent
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.sqs import outgoing
from fairlane.infrastructure.brokers.sqs.connection import MESSAGES_PER_REQUEST as BATCH
from fairlane.infrastructure.brokers.sqs.outgoing import MESSAGE_BYTES, SqsPublisher
from support.brokers import DestinationUnderTest
from support.brokers.sqs.outgoing import opened
from support.brokers.sqs.server import answering

_QUEUE_BYTES = 1024
"""The smallest MaximumMessageSize AWS accepts."""


@pytest_asyncio.fixture
async def topic() -> AsyncIterator[DestinationUnderTest]:
    async with opened(os.environ["FAIRLANE_TEST_SQS_URL"]) as destination:
        yield destination


@asynccontextmanager
async def _publishing(destination: Destination) -> AsyncIterator[SqsPublisher]:
    publisher = SqsPublisher(destination)
    try:
        yield publisher
    finally:
        await publisher.close()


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


def _refused(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, "SendMessageBatch")


async def test_partial_batch_failure_retries_only_the_failed_entries(
    topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    events = [_event(1), _event(2, order="acme/account-2")]
    held = events[0].id
    first = True

    async def partial(send: Any, **asked: Any) -> Any:
        nonlocal first
        entries = asked["Entries"]
        if first and len(entries) >= 2:
            first = False
            kept = [entry for entry in entries if entry["Id"] != held]
            answer = dict(await send(QueueUrl=asked["QueueUrl"], Entries=kept))
            answer["Failed"] = [
                {
                    "Id": held,
                    "Code": "InternalError",
                    "SenderFault": False,
                    "Message": "try later",
                }
            ]
            return answer
        return await send(**asked)

    answering(monkeypatch, "send_message_batch", partial)
    async with _publishing(topic.destination) as publisher:
        report = await publisher.publish(events)
        assert events[1].id in report.confirmed
        assert events[0].id not in report.confirmed
        assert events[0].id not in report.refused
        again = await publisher.publish([events[0]])
        assert list(again.confirmed) == [events[0].id]
    assert len(await topic.arrived()) == 2


async def test_an_event_too_large_for_the_queue_is_refused_and_the_rest_are_sent(
    topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    small = _event(1)
    large = _event(2, order="acme/account-2", body=b"L" * (_QUEUE_BYTES + 1))

    async def limited(send: Any, **asked: Any) -> Any:
        too_big = [
            entry for entry in asked["Entries"] if len(entry["MessageBody"].encode()) > _QUEUE_BYTES
        ]
        if too_big:
            raise _refused("InvalidParameterValue")
        return await send(**asked)

    # ElasticMQ does not keep MaximumMessageSize. This answers as AWS documents.
    answering(monkeypatch, "send_message_batch", limited)
    async with _publishing(topic.destination) as publisher:
        report = await publisher.publish([small, large])
        assert list(report.confirmed) == [small.id]
        assert large.id in report.refused
        assert small.id not in report.refused
    assert await topic.arrived() == [small.body]


async def test_events_that_sqs_took_stay_confirmed_when_another_request_hangs(
    topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(outgoing, "PUBLISH_SECONDS", 1.0)
    events = [_event(number, order=f"acme/{number}") for number in range(BATCH + 1)]

    async def hanging(send: Any, **asked: Any) -> Any:
        if len(asked["Entries"]) == 1:
            await asyncio.Event().wait()
        return await send(**asked)

    answering(monkeypatch, "send_message_batch", hanging)
    async with _publishing(topic.destination) as publisher:
        report = await publisher.publish(events)
    assert set(report.confirmed) == {event.id for event in events[:BATCH]}
    assert not report.refused


async def test_an_event_too_large_for_sqs_is_refused_without_asking(
    topic: DestinationUnderTest,
) -> None:
    huge = _event(1, body=b"x" * (MESSAGE_BYTES + 1))
    sibling = _event(2, order="acme/account-2")
    async with _publishing(topic.destination) as publisher:
        report = await publisher.publish([huge, sibling])
        assert huge.id in report.refused
        assert list(report.confirmed) == [sibling.id]
    assert await topic.arrived() == [sibling.body]


async def test_characters_sqs_refuses_set_that_event_aside_and_send_the_rest(
    topic: DestinationUnderTest,
) -> None:
    bad = _event(1, body=b'{"n":1}\x00')
    good = _event(2, order="acme/account-2")
    async with _publishing(topic.destination) as publisher:
        report = await publisher.publish([bad, good])
        assert bad.id in report.refused
        assert list(report.confirmed) == [good.id]
    assert await topic.arrived() == [good.body]


async def test_two_long_orders_keep_different_fifo_groups(
    topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    shared = "a" * 128
    first = _event(1, order=shared + "-one")
    second = _event(2, order=shared + "-two")
    groups: list[str] = []

    async def remember(send: Any, **asked: Any) -> Any:
        groups.extend(entry["MessageGroupId"] for entry in asked["Entries"])
        return await send(**asked)

    answering(monkeypatch, "send_message_batch", remember)
    async with _publishing(topic.destination) as publisher:
        report = await publisher.publish([first, second])
        assert set(report.confirmed) == {first.id, second.id}
    assert len(groups) == 2
    assert groups[0] != groups[1]
    assert all(len(group) <= 128 for group in groups)


async def test_a_standard_queue_receives_published_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    had_group = False

    async def remember(send: Any, **asked: Any) -> Any:
        nonlocal had_group
        had_group = had_group or any("MessageGroupId" in entry for entry in asked["Entries"])
        return await send(**asked)

    answering(monkeypatch, "send_message_batch", remember)
    async with opened(os.environ["FAIRLANE_TEST_SQS_URL"], fifo=False) as topic:
        event = _event(1)
        async with _publishing(topic.destination) as publisher:
            report = await publisher.publish([event])
            assert list(report.confirmed) == [event.id]
        assert await topic.arrived() == [event.body]
    assert not had_group


async def test_a_missing_queue_says_what_to_check_without_the_address(
    topic: DestinationUnderTest,
) -> None:
    destination = topic.destination
    missing = SqsQueue(service=destination.service, url=destination.url + "-missing")
    async with _publishing(missing) as publisher:
        with pytest.raises(BrokerError, match="QueueDoesNotExist") as raised:
            await publisher.publish([_event(1)])
        text = str(raised.value)
        assert "http" not in text
        assert destination.url not in text


async def test_an_endpoint_that_cannot_be_read_is_a_configuration_error() -> None:
    destination = SqsQueue(
        service=Sqs(region="us-east-1", endpoint="not a url"),
        url="https://sqs.us-east-1.amazonaws.com/123456789012/events",
    )
    async with _publishing(destination) as publisher:
        with pytest.raises(ConfigurationError, match="endpoint cannot be read"):
            await publisher.publish([_event(1)])


async def test_missing_credentials_say_where_they_are_looked_for(
    topic: DestinationUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", os.devnull)
    monkeypatch.setenv("AWS_CONFIG_FILE", os.devnull)
    async with _publishing(topic.destination) as publisher:
        with pytest.raises(BrokerError, match="environment") as raised:
            await publisher.publish([_event(1)])
        text = str(raised.value)
        assert "shared" in text
        assert "role" in text
        assert "http" not in text
    monkeypatch.undo()
