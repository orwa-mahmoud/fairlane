"""Publishes events to one Amazon SQS queue."""

import asyncio
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from hashlib import sha256
from typing import Any, Final

from botocore.exceptions import ClientError

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.sqs.connection import aws_errors, connect, queue_name
from fairlane.infrastructure.brokers.sqs.settings import SqsQueue

BATCH_ENTRIES: Final = 10
"""The most messages SQS takes in one request."""
MESSAGE_BYTES: Final = 1_048_576
"""The most one message, and one batch, may weigh, counting the body and the attributes."""
BATCHES_AT_ONCE: Final = 4
"""How many requests one publish may have in flight."""
_FORBIDDEN: Final = re.compile("[^\t\n\r\u0020-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")
"""Characters SQS refuses in a body or an attribute. A tenant or a result can hold them."""
_NEVER: Final = frozenset(
    {
        "InvalidAddress",
        "InvalidAttributeName",
        "InvalidAttributeValue",
        "InvalidBatchEntryId",
        "InvalidMessageContents",
        "InvalidParameterValue",
        "UnsupportedOperation",
    }
)
"""One entry that SQS will not take as it is. Any other failed entry is sent again."""
_WHOLE_CONTENT: Final = frozenset(
    {
        "BatchRequestTooLong",
        "InvalidAttributeValue",
        "InvalidMessageContents",
        "InvalidParameterValue",
    }
)
"""The whole request was refused because of its content. Each event is then sent alone."""


@dataclass(frozen=True, slots=True)
class _Ready:
    event: OutgoingEvent
    entry: dict[str, Any]
    size: int


@dataclass(slots=True)
class _Answers:
    """What SQS said about the events of one publish."""

    confirmed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    lost: BrokerError | None = None


class SqsPublisher:
    """Sends events to one SQS queue, in batches, and reports what the queue took."""

    def __init__(self, queue: SqsQueue) -> None:
        self._queue = queue
        self._name = queue_name(queue.url)
        self._opened: Any = None
        self._client: Any = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        """Send events and wait until SQS has answered for each, or the time is up."""
        if not events:
            return SendReport()
        ready: list[_Ready] = []
        refused: dict[str, str] = {}
        for event in events:
            prepared = _ready(event, fifo=self._queue.is_fifo)
            if isinstance(prepared, str):
                refused[event.id] = prepared
            else:
                ready.append(prepared)
        if not ready:
            return SendReport(refused=refused)
        answers = await self._send(ready)
        refused.update(answers.refused)
        if answers.lost is not None and not answers.confirmed and not refused:
            await self.close()
            raise answers.lost
        return SendReport(confirmed=answers.confirmed, refused=refused)

    async def close(self) -> None:
        """Leave SQS. A later publish opens a client again."""
        opened, self._opened, self._client = self._opened, None, None
        if opened is not None:
            with aws_errors(queue=self._name):
                await opened.__aexit__(None, None, None)

    async def _send(self, ready: Sequence[_Ready]) -> _Answers:
        client = await self._client_now()
        answers = _Answers()
        room = asyncio.Semaphore(BATCHES_AT_ONCE)

        async def one(batch: Sequence[_Ready]) -> None:
            async with room:
                try:
                    report = await _send_batch(client, self._queue.url, batch)
                except BrokerError as exc:
                    answers.lost = exc
                    return
                answers.confirmed.extend(report.confirmed)
                answers.refused.update(report.refused)

        async with asyncio.TaskGroup() as group:
            for batch in _batches(ready):
                group.create_task(one(batch))
        return answers

    async def _client_now(self) -> Any:
        if self._client is None:
            opened = connect(self._queue.service)
            with aws_errors(queue=self._name):
                self._client = await opened.__aenter__()
            self._opened = opened
        return self._client


def _ready(event: OutgoingEvent, *, fifo: bool) -> _Ready | str:
    body = event.body.decode()
    if _FORBIDDEN.search(body):
        return "The event holds characters that SQS does not take."
    attributes = {
        name: {"DataType": "String", "StringValue": value}
        for name, value in event.headers.items()
        if value and not _FORBIDDEN.search(value)
    }
    size = len(event.body) + sum(
        len(name.encode()) + len(attribute["DataType"]) + len(attribute["StringValue"].encode())
        for name, attribute in attributes.items()
    )
    if size > MESSAGE_BYTES:
        return (
            f"The event is {size} bytes with its attributes, and SQS takes at most {MESSAGE_BYTES}."
        )
    entry: dict[str, Any] = {"Id": event.id, "MessageBody": body}
    if attributes:
        entry["MessageAttributes"] = attributes
    if fifo:
        # A digest keeps two long ordering keys apart, and uses only characters SQS takes.
        entry["MessageGroupId"] = sha256(event.order.encode()).hexdigest()
        entry["MessageDeduplicationId"] = event.id
    return _Ready(event, entry, size)


def _batches(ready: Sequence[_Ready]) -> list[list[_Ready]]:
    batches: list[list[_Ready]] = []
    current: list[_Ready] = []
    size = 0
    for item in ready:
        if current and (len(current) == BATCH_ENTRIES or size + item.size > MESSAGE_BYTES):
            batches.append(current)
            current, size = [], 0
        current.append(item)
        size += item.size
    if current:
        batches.append(current)
    return batches


async def _send_batch(client: Any, queue_url: str, batch: Sequence[_Ready]) -> SendReport:
    with aws_errors(queue=queue_name(queue_url)):
        try:
            answer = await client.send_message_batch(
                QueueUrl=queue_url, Entries=[item.entry for item in batch]
            )
        except ClientError as exc:
            code = str(exc.response["Error"]["Code"])
            if code not in _WHOLE_CONTENT:
                raise
            if len(batch) == 1:
                return SendReport(refused={batch[0].event.id: _reason(code)})
            return await _each_alone(client, queue_url, batch)
        ids = {item.event.id for item in batch}
        confirmed = [entry["Id"] for entry in answer.get("Successful") or [] if entry["Id"] in ids]
        refused = {
            entry["Id"]: _reason(str(entry.get("Code") or "unknown"))
            for entry in answer.get("Failed") or []
            if entry["Id"] in ids and str(entry.get("Code") or "") in _NEVER
        }
        return SendReport(confirmed=confirmed, refused=refused)


async def _each_alone(client: Any, queue_url: str, batch: Sequence[_Ready]) -> SendReport:
    confirmed: list[str] = []
    refused: dict[str, str] = {}
    for item in batch:
        try:
            one = await _send_batch(client, queue_url, [item])
        except BrokerError:
            if confirmed or refused:
                return SendReport(confirmed=confirmed, refused=refused)
            raise
        confirmed.extend(one.confirmed)
        refused.update(one.refused)
    return SendReport(confirmed=confirmed, refused=refused)


def _reason(code: str) -> str:
    return f"SQS will not take this event ({code}). Repair it, then send it again."
