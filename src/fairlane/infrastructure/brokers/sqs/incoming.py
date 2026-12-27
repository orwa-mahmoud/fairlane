"""Takes messages from one Amazon SQS queue."""

import asyncio
import contextlib
from collections.abc import Sequence
from typing import Any, Final
from urllib.parse import urlsplit
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.sqs.connection import LONGEST_POLL_SECONDS, connect
from fairlane.infrastructure.brokers.sqs.settings import SqsQueue

MESSAGES_PER_CALL: Final = 10
"""SQS returns at most this many messages in one receive."""
CALLS_AT_ONCE: Final = 10
"""Ten receives of ten fill the hundred messages an intake may hold."""
VISIBILITY_SECONDS: Final = 30
"""The SQS default. A batch is stored in seconds, and a crash shows the messages again soon."""
EXTEND_EVERY_SECONDS: Final = 10
"""Renew visibility while messages are still in hand, well before the thirty seconds run out."""
SERVER_ERROR_STATUS: Final = 500
PASSED_OVER: Final = frozenset({"ReceiptHandleIsInvalid", "InvalidIdFormat", "MessageNotInflight"})
"""The receipt belongs to another delivery by now, or the message is already gone."""


class SqsMessages:
    """The messages of one standard or FIFO queue."""

    def __init__(self, queue: SqsQueue) -> None:
        self._queue = queue
        self._name = _queue_name(queue.url)
        self._opening: Any = None
        self._client: Any = None
        self._held: dict[int, tuple[Delivery, str]] = {}
        self._attempt: str | None = None
        self._heartbeat: asyncio.Task[None] | None = None

    async def receive(self, room: int) -> Sequence[Delivery]:
        try:
            arrived = await self._receive(room)
        except asyncio.CancelledError:
            await asyncio.shield(self._abandon())
            raise
        except BrokerError:
            await self._drop()
            raise
        self._watch()
        return arrived

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        try:
            await self._delete(self._handles(deliveries))
        except BrokerError:
            await self._drop()
            raise
        self._forget(deliveries)
        self._watch()

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        try:
            await self._set_visibility(self._handles(deliveries), 0)
        except BrokerError:
            await self._drop()
            raise
        self._forget(deliveries)
        self._watch()

    async def close(self) -> None:
        await self._stop_heartbeat()
        try:
            if self._held:
                await self.give_back([delivery for delivery, _ in self._held.values()])
        finally:
            await self._drop()

    async def _receive(self, room: int) -> list[Delivery]:
        if self._held:
            await self._set_visibility(list(self._held.values()), VISIBILITY_SECONDS)
        taken: list[tuple[Delivery, str]] = []
        try:
            taken = await self._pull(min(MESSAGES_PER_CALL, room), wait=LONGEST_POLL_SECONDS)
            if taken and len(taken) < room:
                taken += await self._fill(room - len(taken))
            extra = taken[room:]
            kept = [self._keep(message) for message in taken[:room]]
            if extra:
                await self._set_visibility(extra, 0)
        except BaseException:
            pending = [item for item in taken if id(item[0]) not in self._held]
            if pending:
                with contextlib.suppress(BrokerError, asyncio.CancelledError):
                    await asyncio.shield(self._set_visibility(pending, 0))
            raise
        return kept

    async def _fill(self, room: int) -> list[tuple[Delivery, str]]:
        """Ask again without waiting, so one message does not wait for empty answers."""
        pulls = [asyncio.create_task(self._pull(size, wait=0)) for size in _sizes(room)]
        try:
            await asyncio.wait(pulls)
        except asyncio.CancelledError:
            await asyncio.shield(asyncio.wait(pulls))
            returned = _finished(pulls)
            if returned:
                with contextlib.suppress(BrokerError, asyncio.CancelledError):
                    await asyncio.shield(self._set_visibility(returned, 0))
            raise
        taken: list[tuple[Delivery, str]] = []
        failed: BaseException | None = None
        for pull in pulls:
            error = pull.exception()
            if error is not None:
                failed = error
            else:
                taken += pull.result()
        if failed is not None:
            if taken:
                await self._set_visibility(taken, 0)
            raise failed
        return taken

    async def _pull(self, count: int, *, wait: int) -> list[tuple[Delivery, str]]:
        params: dict[str, Any] = {
            "QueueUrl": self._queue.url,
            "MaxNumberOfMessages": count,
            "WaitTimeSeconds": wait,
            "VisibilityTimeout": VISIBILITY_SECONDS,
            "MessageAttributeNames": ["All"],
            "MessageSystemAttributeNames": ["All"],
        }
        if self._queue.is_fifo:
            params["ReceiveRequestAttemptId"] = self._attempt_id(wait)
        answer = await self._call("receive_message", **params)
        if self._queue.is_fifo and wait:
            self._attempt = None
        return [self._as_held(message) for message in answer.get("Messages") or []]

    def _attempt_id(self, wait: int) -> str:
        """Reuse the last FIFO attempt after a lost answer, so the group is not blocked."""
        if wait and self._attempt is not None:
            return self._attempt
        attempt = uuid4().hex
        if wait:
            self._attempt = attempt
        return attempt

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

    def _keep(self, held: tuple[Delivery, str]) -> Delivery:
        delivery, receipt = held
        self._held[id(delivery)] = (delivery, receipt)
        return delivery

    def _handles(self, deliveries: Sequence[Delivery]) -> list[tuple[Delivery, str]]:
        found = []
        for delivery in deliveries:
            held = self._held.get(id(delivery))
            if held is not None:
                found.append(held)
        return found

    def _forget(self, deliveries: Sequence[Delivery]) -> None:
        for delivery in deliveries:
            self._held.pop(id(delivery), None)

    async def _delete(self, held: Sequence[tuple[Delivery, str]]) -> None:
        failed = await self._delete_once(held)
        if failed:
            await self._delete_once(failed)

    async def _delete_once(
        self, held: Sequence[tuple[Delivery, str]]
    ) -> list[tuple[Delivery, str]]:
        leftover: list[tuple[Delivery, str]] = []
        for batch in _batches(held):
            leftover += await self._delete_batch(batch)
        return leftover

    async def _delete_batch(
        self, batch: Sequence[tuple[Delivery, str]]
    ) -> list[tuple[Delivery, str]]:
        if not batch:
            return []
        entries = [
            {"Id": str(index), "ReceiptHandle": receipt} for index, (_, receipt) in enumerate(batch)
        ]
        answer = await self._call("delete_message_batch", QueueUrl=self._queue.url, Entries=entries)
        return _failed(batch, answer)

    async def _set_visibility(self, held: Sequence[tuple[Delivery, str]], seconds: int) -> None:
        for batch in _batches(held):
            await self._visibility_batch(batch, seconds)

    async def _visibility_batch(self, batch: Sequence[tuple[Delivery, str]], seconds: int) -> None:
        if not batch:
            return
        leftover = await self._visibility_once(batch, seconds)
        if leftover:
            leftover = await self._visibility_once(leftover, seconds)
        if leftover:
            raise BrokerError(
                f"Amazon SQS did not change visibility for queue {self._name!r}. Try again."
            )

    async def _visibility_once(
        self, batch: Sequence[tuple[Delivery, str]], seconds: int
    ) -> list[tuple[Delivery, str]]:
        entries = [
            {"Id": str(index), "ReceiptHandle": receipt, "VisibilityTimeout": seconds}
            for index, (_, receipt) in enumerate(batch)
        ]
        answer = await self._call(
            "change_message_visibility_batch", QueueUrl=self._queue.url, Entries=entries
        )
        return _failed(batch, answer)

    async def _call(self, method: str, **params: Any) -> dict[str, Any]:
        client = await self._ensure()
        try:
            answer: dict[str, Any] = await getattr(client, method)(**params)
        except (BotoCoreError, ClientError, OSError) as exc:
            raise _broker_error(self._name, exc) from exc
        return answer

    async def _ensure(self) -> Any:
        if self._client is None:
            opening = connect(self._queue.service)
            self._client = await opening.__aenter__()
            self._opening = opening
        return self._client

    async def _drop(self) -> None:
        opening = self._opening
        self._opening = None
        self._client = None
        if opening is not None:
            await opening.__aexit__(None, None, None)

    def _watch(self) -> None:
        if not self._held:
            if self._heartbeat is not None:
                self._heartbeat.cancel()
            return
        if self._heartbeat is None or self._heartbeat.done():
            self._heartbeat = asyncio.create_task(self._keep_invisible())

    async def _keep_invisible(self) -> None:
        try:
            while self._held:
                await asyncio.sleep(EXTEND_EVERY_SECONDS)
                if self._held:
                    await self._set_visibility(list(self._held.values()), VISIBILITY_SECONDS)
        except asyncio.CancelledError:
            raise
        except BrokerError:
            return

    async def _stop_heartbeat(self) -> None:
        task = self._heartbeat
        self._heartbeat = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def _abandon(self) -> None:
        """Give back what is in hand and drop the client, even while this call is cancelled."""
        await self._release_held()
        await self._drop()

    async def _release_held(self) -> None:
        if not self._held:
            return
        try:
            await self.give_back([delivery for delivery, _ in self._held.values()])
        except BrokerError:
            return


def _queue_name(url: str) -> str:
    return urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1]


def _headers(attributes: dict[str, Any]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for name, value in attributes.items():
        kind = str(value.get("DataType", ""))
        text = value.get("StringValue")
        if text is None or kind.split(".", 1)[0] not in {"String", "Number"}:
            continue
        headers[name] = text
    return headers


def _finished(
    pulls: Sequence[asyncio.Task[list[tuple[Delivery, str]]]],
) -> list[tuple[Delivery, str]]:
    taken: list[tuple[Delivery, str]] = []
    for pull in pulls:
        if pull.done() and not pull.cancelled() and pull.exception() is None:
            taken += pull.result()
    return taken


def _sizes(room: int) -> list[int]:
    sizes: list[int] = []
    left = room
    while left and len(sizes) < CALLS_AT_ONCE - 1:
        take = min(MESSAGES_PER_CALL, left)
        sizes.append(take)
        left -= take
    return sizes


def _batches(
    held: Sequence[tuple[Delivery, str]],
) -> list[Sequence[tuple[Delivery, str]]]:
    return [
        held[index : index + MESSAGES_PER_CALL] for index in range(0, len(held), MESSAGES_PER_CALL)
    ]


def _failed(
    batch: Sequence[tuple[Delivery, str]], answer: dict[str, Any]
) -> list[tuple[Delivery, str]]:
    leftover: list[tuple[Delivery, str]] = []
    for failure in answer.get("Failed") or []:
        if failure.get("Code") in PASSED_OVER:
            continue
        leftover.append(batch[int(failure["Id"])])
    return leftover


def _broker_error(queue: str, exc: Exception) -> BrokerError:
    if isinstance(exc, ClientError):
        code = str(exc.response.get("Error", {}).get("Code", ""))
        status = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))
        busy = code in {"RequestThrottled", "ThrottlingException", "OverLimit"}
        if busy or status >= SERVER_ERROR_STATUS:
            return BrokerError(
                f"Amazon SQS is busy or did not answer for queue {queue!r}. Try again."
            )
        return BrokerError(
            f"Amazon SQS refused queue {queue!r}. Check the queue URL, the region, "
            "the endpoint and the credentials."
        )
    return BrokerError(
        f"Amazon SQS cannot be reached for queue {queue!r}. Check that it runs, the region, "
        "the endpoint and the credentials."
    )
