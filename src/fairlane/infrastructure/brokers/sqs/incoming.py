"""Takes messages from one Amazon SQS queue."""

import asyncio
from collections.abc import Sequence
from typing import Any, Final
from uuid import uuid4

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.sqs.connection import (
    LONGEST_POLL_SECONDS,
    aws_errors,
    connect,
    queue_name,
)
from fairlane.infrastructure.brokers.sqs.settings import SqsQueue

MESSAGES_PER_CALL: Final = 10
"""SQS returns at most this many messages in one receive."""
FILLS_AT_ONCE: Final = 9
"""The first receive may wait. These fill the rest of a hundred without waiting."""
VISIBILITY_SECONDS: Final = 30
"""The SQS default. A batch is stored in seconds, and a crash shows the messages again soon."""
EXTEND_EVERY_SECONDS: Final = 10
"""Renew visibility while messages are still in hand, well before the thirty seconds run out."""
GIVE_BACK_SECONDS: Final = 5
"""How long close waits to show held messages again, so a FIFO group is not blocked."""


class SqsMessages:
    """The messages of one standard or FIFO queue."""

    def __init__(self, queue: SqsQueue) -> None:
        self._queue = queue
        self._name = queue_name(queue.url)
        self._opened: Any = None
        self._client: Any = None
        self._held: dict[Delivery, str] = {}
        self._renewal: asyncio.Task[None] | None = None

    async def receive(self, room: int) -> Sequence[Delivery]:
        if room < 1:
            return []
        try:
            arrived = await self._receive(room)
        except BrokerError:
            await self._drop()
            raise
        self._held.update(arrived)
        self._keep_alive()
        return list(arrived)

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        await self._each_ten(deliveries, delete=True)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        await self._each_ten(deliveries, delete=False)

    async def close(self) -> None:
        held = list(self._held)
        await self._stop_renewal()
        if held:
            try:
                async with asyncio.timeout(GIVE_BACK_SECONDS):
                    await self.give_back(held)
            except (BrokerError, TimeoutError):
                pass
        await self._drop()

    async def _receive(self, room: int) -> dict[Delivery, str]:
        arrived = await self._pull(min(MESSAGES_PER_CALL, room), wait=LONGEST_POLL_SECONDS)
        if arrived and len(arrived) < room:
            arrived.update(await self._fill(room - len(arrived)))
        return arrived

    async def _fill(self, room: int) -> dict[Delivery, str]:
        """Ask again without waiting, so one message does not wait for empty answers."""
        sizes = _sizes(room)
        if not sizes:
            return {}
        try:
            async with asyncio.TaskGroup() as group:
                pulls = [group.create_task(self._pull(size, wait=0)) for size in sizes]
        except* BrokerError as errors:
            # When one call fails, the messages of the others come again after the visibility time.
            raise errors.exceptions[0] from errors
        except* ConfigurationError as errors:
            raise errors.exceptions[0] from errors
        arrived: dict[Delivery, str] = {}
        for pull in pulls:
            arrived.update(pull.result())
        return arrived

    async def _pull(self, count: int, *, wait: int) -> dict[Delivery, str]:
        params: dict[str, Any] = {
            "QueueUrl": self._queue.url,
            "MaxNumberOfMessages": count,
            "WaitTimeSeconds": wait,
            "VisibilityTimeout": VISIBILITY_SECONDS,
            "MessageAttributeNames": ["All"],
            "MessageSystemAttributeNames": ["All"],
        }
        if self._queue.is_fifo:
            # The client repeats a lost call with this same id. A new call gets a new one.
            params["ReceiveRequestAttemptId"] = uuid4().hex
        client = await self._client_now()
        with aws_errors(queue=self._name):
            answer = await client.receive_message(**params)
        return dict(self._as_held(message) for message in answer.get("Messages") or [])

    def _as_held(self, message: dict[str, Any]) -> tuple[Delivery, str]:
        attributes = message.get("Attributes") or {}
        order = attributes.get("MessageGroupId") if self._queue.is_fifo else None
        delivery = Delivery(
            body=message["Body"].encode(),
            position=f"{self._name} {message['MessageId']}",
            headers=_headers(message.get("MessageAttributes") or {}),
            order=order,
        )
        return delivery, message["ReceiptHandle"]

    async def _each_ten(self, deliveries: Sequence[Delivery], *, delete: bool) -> None:
        held = [
            (delivery, self._held[delivery]) for delivery in deliveries if delivery in self._held
        ]
        if not held:
            return
        try:
            for start in range(0, len(held), MESSAGES_PER_CALL):
                batch = held[start : start + MESSAGES_PER_CALL]
                if delete:
                    await self._delete(batch)
                else:
                    await self._change_visibility(batch, 0)
        except BrokerError:
            await self._drop()
            raise
        for delivery, _receipt in held:
            self._held.pop(delivery, None)
        if not self._held:
            await self._stop_renewal()

    async def _delete(self, batch: Sequence[tuple[Delivery, str]]) -> None:
        entries = [
            {"Id": str(index), "ReceiptHandle": receipt}
            for index, (_delivery, receipt) in enumerate(batch)
        ]
        client = await self._client_now()
        with aws_errors(queue=self._name):
            # A failed entry needs no second try: the message comes again and finds its job.
            await client.delete_message_batch(QueueUrl=self._queue.url, Entries=entries)

    async def _change_visibility(self, batch: Sequence[tuple[Delivery, str]], seconds: int) -> None:
        entries = [
            {
                "Id": str(index),
                "ReceiptHandle": receipt,
                "VisibilityTimeout": seconds,
            }
            for index, (_delivery, receipt) in enumerate(batch)
        ]
        client = await self._client_now()
        with aws_errors(queue=self._name):
            # A failed entry needs no second try: the message comes again and finds its job.
            await client.change_message_visibility_batch(QueueUrl=self._queue.url, Entries=entries)

    async def _client_now(self) -> Any:
        if self._client is None:
            opened = connect(self._queue.service)
            with aws_errors(queue=self._name):
                self._client = await opened.__aenter__()
            self._opened = opened
        return self._client

    def _keep_alive(self) -> None:
        if self._held and (self._renewal is None or self._renewal.done()):
            self._renewal = asyncio.create_task(self._renew())

    async def _renew(self) -> None:
        while self._held:
            await asyncio.sleep(EXTEND_EVERY_SECONDS)
            held = list(self._held.items())
            if not held:
                return
            try:
                for start in range(0, len(held), MESSAGES_PER_CALL):
                    batch = held[start : start + MESSAGES_PER_CALL]
                    await self._change_visibility(batch, VISIBILITY_SECONDS)
            except BrokerError:
                return

    async def _stop_renewal(self) -> None:
        task = self._renewal
        self._renewal = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def _drop(self) -> None:
        await self._stop_renewal()
        self._held.clear()
        opened, self._opened, self._client = self._opened, None, None
        if opened is not None:
            with aws_errors(queue=self._name):
                await opened.__aexit__(None, None, None)


def _headers(attributes: dict[str, Any]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for name, value in attributes.items():
        kind = str(value.get("DataType", ""))
        text = value.get("StringValue")
        if text is None or kind.split(".", 1)[0] not in {"String", "Number"}:
            continue
        headers[name] = text
    return headers


def _sizes(room: int) -> list[int]:
    sizes: list[int] = []
    left = room
    while left and len(sizes) < FILLS_AT_ONCE:
        take = min(MESSAGES_PER_CALL, left)
        sizes.append(take)
        left -= take
    return sizes
