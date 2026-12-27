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
from fairlane.infrastructure.brokers.sqs.connection import (
    MESSAGES_PER_REQUEST,
    SqsClient,
    aws_errors,
)
from fairlane.infrastructure.brokers.sqs.settings import SqsQueue

MESSAGE_BYTES: Final = 1_048_576
"""The most one message, and one batch, may weigh, counting the body and the attributes."""
PUBLISH_SECONDS: Final = 25.0
"""Shorter than the bridge waits, so that events SQS has confirmed can still be noted."""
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
        self._client = SqsClient(queue)

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        """Send events and wait until SQS has answered for each, or the time is up."""
        answers = _Answers()
        ready: list[_Ready] = []
        for event in events:
            prepared = _ready(event, fifo=self._queue.is_fifo)
            if isinstance(prepared, str):
                answers.refused[event.id] = prepared
            else:
                ready.append(prepared)
        try:
            async with asyncio.timeout(PUBLISH_SECONDS):
                await self._send_all(ready, answers)
        except TimeoutError:
            answers.lost = answers.lost or BrokerError("Amazon SQS did not answer in time.")
        if answers.lost is not None:
            await self.close()
            if not answers.confirmed and not answers.refused:
                raise answers.lost
        return SendReport(confirmed=answers.confirmed, refused=answers.refused)

    async def close(self) -> None:
        """Leave SQS. A later publish opens a client again."""
        await self._client.close()

    async def _send_all(self, ready: Sequence[_Ready], answers: _Answers) -> None:
        client = await self._client.open()
        at_once = asyncio.Semaphore(BATCHES_AT_ONCE)

        async def send(batch: Sequence[_Ready]) -> None:
            async with at_once:
                await self._send(client, batch, answers)

        async with asyncio.TaskGroup() as group:
            for batch in _batches(ready):
                group.create_task(send(batch))

    async def _send(self, client: Any, batch: Sequence[_Ready], answers: _Answers) -> None:
        """Send one batch and note what became of each event."""
        try:
            with aws_errors(self._queue):
                answer = await client.send_message_batch(
                    QueueUrl=self._queue.url, Entries=[item.entry for item in batch]
                )
        except BrokerError as exc:
            code = _code(exc.__cause__)
            if code not in _WHOLE_CONTENT:
                answers.lost = exc
            elif len(batch) == 1:
                answers.refused[batch[0].event.id] = _reason(code)
            else:
                for item in batch:
                    await self._send(client, [item], answers)
            return
        answers.confirmed += [entry["Id"] for entry in answer.get("Successful", [])]
        answers.refused |= {
            entry["Id"]: _reason(entry["Code"])
            for entry in answer.get("Failed", [])
            if entry["Code"] in _NEVER
        }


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
        if current and (len(current) == MESSAGES_PER_REQUEST or size + item.size > MESSAGE_BYTES):
            batches.append(current)
            current, size = [], 0
        current.append(item)
        size += item.size
    if current:
        batches.append(current)
    return batches


def _code(error: BaseException | None) -> str:
    """Return the code with which SQS refused a request, if it answered at all."""
    return str(error.response["Error"]["Code"]) if isinstance(error, ClientError) else ""


def _reason(code: str) -> str:
    return f"SQS will not take this event ({code}). Repair it, then send it again."
