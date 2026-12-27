"""Publishes events to one Amazon SQS queue."""

import asyncio
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from typing import Any, Final

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.sqs.connection import connect
from fairlane.infrastructure.brokers.sqs.settings import SqsQueue

BATCH_ENTRIES: Final = 10
"""The most messages SQS takes in one request."""
MESSAGE_BYTES: Final = 1_048_576
"""The most one message, and one batch, may weigh, counting the body and the attributes."""
ATTRIBUTES_AT_MOST: Final = 100
"""The most attributes SQS keeps on one message."""
FIFO_TOKEN_LENGTH: Final = 128
"""The longest group or deduplication id SQS accepts."""
BATCHES_AT_ONCE: Final = 4
"""How many requests one publish may have in flight."""
_FIFO_TOKEN: Final = re.compile(r"[A-Za-z0-9!\"#$%&'()*+,\-./:;<=>?@\[\\\]^_`{|}~]{1,128}")
_BATCH_ID: Final = re.compile(r"[A-Za-z0-9_-]{1,80}")
_ATTRIBUTE_NAME: Final = re.compile(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*")
_ATTRIBUTE_NAME_LENGTH: Final = 256
_FIRST_TEXT: Final = 0x20
_LAST_BMP: Final = 0xD7FF
_FIRST_PRIVATE: Final = 0xE000
_LAST_PRIVATE: Final = 0xFFFD
_FIRST_ASTRAL: Final = 0x10000
_LAST_UNICODE: Final = 0x10FFFF
_CLIENT_ERRORS: Final = ("botocore.", "aiobotocore.", "aiohttp.")
_AWAY: Final = (
    "Amazon SQS cannot be reached. Check the region, the endpoint, the queue URL and the rights "
    "to send to that queue."
)
_RETRY: Final = frozenset(
    {
        "InternalError",
        "InternalFailure",
        "KmsThrottled",
        "OverLimit",
        "RequestThrottled",
        "RequestTimeout",
        "ServiceUnavailable",
        "SlowDown",
        "Throttling",
        "ThrottlingException",
    }
)
"""Failures that can succeed later with the same content."""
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
"""Failures that the same content will meet again."""


@dataclass(frozen=True, slots=True)
class _Ready:
    """One event as SQS will take it, or the reason it never will."""

    event: OutgoingEvent
    entry: dict[str, Any]
    size: int
    refused: str | None = None


class SqsPublisher:
    """Sends events to one SQS queue, in batches, and reports what the queue took."""

    def __init__(self, queue: SqsQueue) -> None:
        self._queue = queue
        self._opened: Any = None
        self._client: Any = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        """Send events and wait until SQS has answered for each, or the time is up."""
        if not events:
            return SendReport()
        ready, refused = _prepared(events, fifo=self._queue.is_fifo)
        if not ready:
            return SendReport(refused=refused)
        client = await self._client_now()
        try:
            confirmed, failed, lost = await _send_all(client, self._queue.url, _batches(ready))
        except BrokerError:
            await self.close()
            raise
        if lost is not None:
            await self.close()
            if not confirmed and not failed:
                raise lost
        refused.update(failed)
        return SendReport(confirmed=confirmed, refused=refused)

    async def close(self) -> None:
        """Leave SQS. A later publish opens a client again."""
        opened, self._opened, self._client = self._opened, None, None
        if opened is not None:
            await opened.__aexit__(None, None, None)

    async def _client_now(self) -> Any:
        if self._client is None:
            self._opened = connect(self._queue.service)
            self._client = await self._opened.__aenter__()
        return self._client


def _prepared(
    events: Sequence[OutgoingEvent], *, fifo: bool
) -> tuple[list[_Ready], dict[str, str]]:
    ready: list[_Ready] = []
    refused: dict[str, str] = {}
    for event in events:
        prepared = _ready(event, fifo=fifo)
        if prepared.refused is not None:
            refused[event.id] = prepared.refused
        else:
            ready.append(prepared)
    return ready, refused


def _ready(event: OutgoingEvent, *, fifo: bool) -> _Ready:
    try:
        body = event.body.decode()
    except UnicodeDecodeError:
        return _refuse(event, "The event is not UTF-8 text, which SQS requires.")
    if not body:
        return _refuse(event, "The event is empty, and SQS takes no empty message.")
    if not _allowed_text(body):
        return _refuse(event, "The event holds characters that SQS does not take.")
    attributes = _attributes(event.headers)
    size = _size(body, attributes)
    if size > MESSAGE_BYTES:
        return _refuse(
            event,
            f"The event is {size} bytes with its attributes, and SQS takes at most "
            f"{MESSAGE_BYTES}.",
        )
    return _Ready(event, _entry(event, body, attributes, fifo=fifo), size)


def _refuse(event: OutgoingEvent, why: str) -> _Ready:
    return _Ready(event, {}, 0, why)


def _entry(
    event: OutgoingEvent, body: str, attributes: dict[str, Any], *, fifo: bool
) -> dict[str, Any]:
    entry: dict[str, Any] = {"Id": _batch_id(event.id), "MessageBody": body}
    if attributes:
        entry["MessageAttributes"] = attributes
    # A group on a standard queue turns on fair queues, which keep one tenant from holding the rest.
    entry["MessageGroupId"] = sha256(event.order.encode()).hexdigest()
    if fifo:
        entry["MessageDeduplicationId"] = _fifo_token(event.id)
    return entry


def _batch_id(event_id: str) -> str:
    if _BATCH_ID.fullmatch(event_id):
        return event_id
    return sha256(event_id.encode()).hexdigest()


def _fifo_token(value: str) -> str:
    """Return a token SQS accepts. Distinct values stay distinct: shortening would join them."""
    if len(value) <= FIFO_TOKEN_LENGTH and _FIFO_TOKEN.fullmatch(value):
        return value
    return sha256(value.encode()).hexdigest()


def _attributes(headers: Mapping[str, str]) -> dict[str, Any]:
    kept: dict[str, Any] = {}
    for name, value in headers.items():
        if len(kept) == ATTRIBUTES_AT_MOST:
            break
        if not value or not _attribute_name(name) or not _allowed_text(value):
            continue
        kept[name] = {"DataType": "String", "StringValue": value}
    return kept


def _attribute_name(name: str) -> bool:
    if not name or len(name) > _ATTRIBUTE_NAME_LENGTH:
        return False
    if name.lower().startswith(("aws.", "amazon.")):
        return False
    return _ATTRIBUTE_NAME.fullmatch(name) is not None


def _allowed_text(text: str) -> bool:
    return all(_allowed_character(character) for character in text)


def _allowed_character(character: str) -> bool:
    code = ord(character)
    return (
        character in "\t\n\r"
        or _FIRST_TEXT <= code <= _LAST_BMP
        or _FIRST_PRIVATE <= code <= _LAST_PRIVATE
        or _FIRST_ASTRAL <= code <= _LAST_UNICODE
    )


def _size(body: str, attributes: Mapping[str, Any]) -> int:
    total = len(body.encode())
    for name, attribute in attributes.items():
        total += len(name.encode())
        total += len(str(attribute["DataType"]).encode())
        total += len(str(attribute["StringValue"]).encode())
    return total


def _batches(ready: Sequence[_Ready]) -> list[list[_Ready]]:
    batches: list[list[_Ready]] = []
    current: list[_Ready] = []
    size = 0
    for item in ready:
        if current and (len(current) == BATCH_ENTRIES or size + item.size > MESSAGE_BYTES):
            batches.append(current)
            current = []
            size = 0
        current.append(item)
        size += item.size
    if current:
        batches.append(current)
    return batches


async def _send_all(
    client: Any, queue_url: str, batches: Sequence[Sequence[_Ready]]
) -> tuple[list[str], dict[str, str], BrokerError | None]:
    limit = asyncio.Semaphore(BATCHES_AT_ONCE)

    async def one(batch: Sequence[_Ready]) -> tuple[list[str], dict[str, str]]:
        async with limit:
            return await _send_batch(client, queue_url, batch)

    confirmed: list[str] = []
    refused: dict[str, str] = {}
    unreachable: BrokerError | None = None
    for outcome in await asyncio.gather(*[one(batch) for batch in batches], return_exceptions=True):
        if isinstance(outcome, BrokerError):
            unreachable = outcome
            continue
        if isinstance(outcome, BaseException):
            raise outcome
        taken, failed = outcome
        confirmed += taken
        refused.update(failed)
    return confirmed, refused, unreachable


async def _send_batch(
    client: Any, queue_url: str, batch: Sequence[_Ready]
) -> tuple[list[str], dict[str, str]]:
    by_batch_id = {item.entry["Id"]: item.event.id for item in batch}
    try:
        answer = await client.send_message_batch(
            QueueUrl=queue_url, Entries=[item.entry for item in batch]
        )
    except Exception as exc:
        # Client errors are named by module, so this file stays typed without botocore stubs.
        if isinstance(exc, OSError) or type(exc).__module__.startswith(_CLIENT_ERRORS):
            raise BrokerError(_AWAY) from exc
        raise
    confirmed = [
        by_batch_id[entry["Id"]]
        for entry in answer.get("Successful") or []
        if entry["Id"] in by_batch_id
    ]
    refused: dict[str, str] = {}
    for entry in answer.get("Failed") or []:
        event_id = by_batch_id.get(entry["Id"])
        if event_id is None:
            continue
        if _never(entry):
            refused[event_id] = _reason(entry)
    return confirmed, refused


def _never(entry: Mapping[str, Any]) -> bool:
    code = str(entry.get("Code") or "").rsplit(".", 1)[-1]
    if code in _RETRY:
        return False
    return code in _NEVER


def _reason(entry: Mapping[str, Any]) -> str:
    code = str(entry.get("Code") or "unknown")
    return f"SQS will not take this event ({code}). Repair it, then send it again."
