"""Takes messages from one Amazon SQS queue."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager, suppress
from itertools import batched
from typing import Any, Final
from uuid import uuid4

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.sqs.connection import (
    LONGEST_POLL_SECONDS,
    MESSAGES_PER_REQUEST,
    SqsClient,
    aws_errors,
)
from fairlane.infrastructure.brokers.sqs.settings import SqsQueue

HIDDEN_SECONDS: Final = 30
"""How long SQS hides a message from others. After a crash it comes again that soon."""
RENEW_SECONDS: Final = 10
"""How often that time starts again while messages are being stored."""
GIVE_BACK_SECONDS: Final = 5
"""How long closing may take to give messages back."""


class SqsMessages:
    """The messages of one standard or FIFO queue."""

    def __init__(self, queue: SqsQueue) -> None:
        self._queue = queue
        self._client = SqsClient(queue)
        self._held: dict[Delivery, str] = {}
        """The messages in hand, each with the receipt that answers it."""
        self._renewal: asyncio.Task[None] | None = None

    async def receive(self, room: int) -> Sequence[Delivery]:
        """Wait for messages, and ask again at once while the queue has more."""
        wait = LONGEST_POLL_SECONDS
        async with self._leaving_on_trouble():
            while len(self._held) < room:
                most = min(MESSAGES_PER_REQUEST, room - len(self._held))
                if await self._take(most, wait) < most:
                    break
                wait = 0
        if self._held:
            self._renewal = asyncio.create_task(self._renew())
        return list(self._held)

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        async with self._leaving_on_trouble():
            await self._stop_renewal()
            await self._tell("delete_message_batch", self._let_go(deliveries))

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        async with self._leaving_on_trouble():
            await self._stop_renewal()  # It would hide them again.
            await self._hide(self._let_go(deliveries), seconds=0)

    async def close(self) -> None:
        """Give back what is in hand and leave. Without an answer, it comes again by itself."""
        await self._stop_renewal()
        with suppress(BrokerError, TimeoutError):
            async with asyncio.timeout(GIVE_BACK_SECONDS):
                await self._hide(self._let_go(list(self._held)), seconds=0)
        await self._client.close()

    async def _take(self, most: int, wait: int) -> int:
        """Ask for messages once, and return how many came."""
        asked: dict[str, Any] = {
            "QueueUrl": self._queue.url,
            "MaxNumberOfMessages": most,
            "WaitTimeSeconds": wait,
            "VisibilityTimeout": HIDDEN_SECONDS,
            "MessageAttributeNames": ["All"],
            "MessageSystemAttributeNames": ["MessageGroupId"],
        }
        if self._queue.is_fifo:
            # When an answer is lost, the client asks again with this id and gets the same messages.
            asked["ReceiveRequestAttemptId"] = uuid4().hex
        client = await self._client.open()
        with aws_errors(self._queue):
            answer = await client.receive_message(**asked)
        arrived = answer.get("Messages", [])
        for message in arrived:
            self._held[self._delivery(message)] = message["ReceiptHandle"]
        return len(arrived)

    def _delivery(self, message: dict[str, Any]) -> Delivery:
        group = message.get("Attributes", {}).get("MessageGroupId")
        return Delivery(
            body=message["Body"].encode(),
            position=f"{self._queue.name} {message['MessageId']}",
            headers={
                name: attribute["StringValue"]
                for name, attribute in message.get("MessageAttributes", {}).items()
                if "StringValue" in attribute
            },
            order=group if self._queue.is_fifo else None,
        )

    def _let_go(self, deliveries: Sequence[Delivery]) -> list[str]:
        """Stop holding messages, and return their receipts."""
        return [self._held.pop(each) for each in deliveries if each in self._held]

    async def _hide(self, receipts: Sequence[str], *, seconds: int) -> None:
        """Hide messages from others for so long from now. With 0 they come again at once."""
        await self._tell("change_message_visibility_batch", receipts, VisibilityTimeout=seconds)

    async def _tell(self, request: str, receipts: Sequence[str], **about_each: int) -> None:
        """Answer messages. One that SQS does not take note of comes again and finds its job."""
        for some in batched(receipts, MESSAGES_PER_REQUEST):
            entries = [
                {"Id": str(number), "ReceiptHandle": receipt, **about_each}
                for number, receipt in enumerate(some)
            ]
            client = await self._client.open()
            with aws_errors(self._queue):
                await getattr(client, request)(QueueUrl=self._queue.url, Entries=entries)

    async def _renew(self) -> None:
        """Keep messages hidden from others for as long as it takes to store them."""
        while True:
            await asyncio.sleep(RENEW_SECONDS)
            with suppress(BrokerError):  # The next time may work. At worst a message comes twice.
                await self._hide(list(self._held.values()), seconds=HIDDEN_SECONDS)

    async def _stop_renewal(self) -> None:
        renewal, self._renewal = self._renewal, None
        if renewal is not None:
            renewal.cancel()
            await asyncio.wait([renewal])

    @asynccontextmanager
    async def _leaving_on_trouble(self) -> AsyncIterator[None]:
        """Close after an error or a stop, so that no message stays in hand unseen."""
        try:
            yield
        except (BrokerError, asyncio.CancelledError):
            await self.close()
            raise
