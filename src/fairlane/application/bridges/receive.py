"""Turns the messages of one queue into jobs."""

import asyncio
import logging
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Final

from fairlane.application.bridges.stopping import Stopping, Trouble
from fairlane.domain.bridges.brokers import Delivery, IncomingMessages
from fairlane.domain.bridges.refusals import MessageRefusedError, RefusalReason
from fairlane.domain.bridges.routes import Intake
from fairlane.domain.jobs.entities import ALL, JobState
from fairlane.domain.jobs.ports import JobStore
from fairlane.errors import BrokerError, IdempotencyConflictError, StoreError

logger = logging.getLogger("fairlane.bridge")

MESSAGES_AT_ONCE: Final = 100
"""The most messages that an intake holds."""
STORED_AT_ONCE: Final = 4
"""How many of them it stores side by side, each through a connection of its own."""
FULL_PAUSE_SECONDS: Final = 1.0
"""How often a full queue is looked at."""
RETRY_LOOK_SECONDS: Final = 5.0
"""How often to look for refused messages that an operator wants to try again."""
ROOM_AROUND_PAYLOAD: Final = 8 * 1024
"""Bytes that a message may have beside its data, such as names and headers."""


@dataclass(slots=True)
class _Stored:
    """What became of the messages of one round."""

    safe: list[Delivery] = field(default_factory=list)
    """The database has the job or the refusal, so the broker may forget them."""
    left: list[Delivery] = field(default_factory=list)
    """They were not stored and have to come again."""
    problem: StoreError | None = None


class Receiver:
    """Stores each message as a job before the broker may forget it.

    A message that comes twice finds the job of its first arrival by its idempotency key. One that
    cannot become a job is kept for an operator, so that it does not stop those behind it.
    """

    def __init__(
        self,
        intake: Intake,
        messages: IncomingMessages,
        store: JobStore,
        *,
        max_payload_bytes: int,
        stopping: Stopping,
        wake: Callable[[], None],
    ) -> None:
        self._intake = intake
        self._messages = messages
        self._store = store
        self._max_payload_bytes = max_payload_bytes
        self._stopping = stopping
        self._wake = wake
        self._side_by_side = asyncio.Semaphore(STORED_AT_ONCE)

    async def run(self) -> None:
        """Take messages until the bridge stops."""
        broker = Trouble(f"take messages for intake {self._intake.name!r}", self._stopping)
        database = Trouble(f"store messages of intake {self._intake.name!r}", self._stopping)
        while not self._stopping.asked:
            try:
                room = await self._room()
                if not room:
                    await self._stopping.wait(FULL_PAUSE_SECONDS)
                    continue
                arrived = await self._stopping.unless_asked(self._messages.receive(room))
                problem = await self._take(arrived) if arrived else None
            except BrokerError as exc:
                await broker.wait(exc)
                continue
            except StoreError as exc:
                await database.wait(exc)
                continue
            broker.over()
            if problem is not None:
                await database.wait(problem)
            else:
                database.over()

    async def run_again(self) -> None:
        """Look again at refused messages, whenever an operator asked for it."""
        doing = f"look again at the refused messages of intake {self._intake.name!r}"
        database = Trouble(doing, self._stopping)
        while not self._stopping.asked:
            try:
                await self._try_again()
            except StoreError as exc:
                await database.wait(exc)
                continue
            database.over()
            await self._stopping.wait(RETRY_LOOK_SECONDS)

    async def _room(self) -> int:
        """Return how many messages may be taken now, so that jobs do not pile up without end."""
        most = self._intake.most_waiting_jobs
        counts = await self._store.counts(tenant=ALL, owner=None, stop_at=most)
        return min(MESSAGES_AT_ONCE, most - counts[JobState.WAITING])

    async def _take(self, arrived: Sequence[Delivery]) -> StoreError | None:
        """Store messages, then tell the broker which ones it may forget."""
        stored = _Stored()
        in_order: dict[object, list[Delivery]] = defaultdict(list)
        for delivery in arrived:
            # Messages with no order may be stored side by side. The others keep their order.
            key = delivery if delivery.order is None else delivery.order
            in_order[key].append(delivery)
        async with asyncio.TaskGroup() as group:
            for deliveries in in_order.values():
                group.create_task(self._store_in_order(deliveries, stored))
        if stored.safe:
            self._wake()
            await self._messages.confirm(stored.safe)
        if stored.left:
            await self._messages.give_back(stored.left)
        return stored.problem

    async def _store_in_order(self, deliveries: Sequence[Delivery], stored: _Stored) -> None:
        """Store messages one after another. Behind one that was not stored, none is."""
        async with self._side_by_side:
            for place, delivery in enumerate(deliveries):
                try:
                    await self._store_one(delivery)
                except StoreError as exc:
                    stored.problem = exc
                    stored.left += deliveries[place:]
                    return
                stored.safe.append(delivery)

    async def _store_one(self, delivery: Delivery) -> None:
        """Store the job of a message, or why it has none."""
        try:
            await self._enqueue(delivery)
        except MessageRefusedError as refusal:
            await self._refuse(delivery, refusal)

    async def _enqueue(self, delivery: Delivery) -> None:
        if not self._may_be_read(delivery):
            raise MessageRefusedError(
                RefusalReason.TOO_LARGE,
                f"The message has more than {self._largest} bytes, so it was neither read nor "
                "kept. Send a reference to the data, or raise max_payload_bytes.",
            )
        submission = self._intake.submission(delivery, max_bytes=self._max_payload_bytes)
        try:
            await self._store.enqueue(submission)
        except IdempotencyConflictError as exc:
            raise MessageRefusedError(
                RefusalReason.CONFLICT,
                "An earlier message with the same source and id had other content.",
                tenant=submission.tenant,
            ) from exc

    async def _refuse(self, delivery: Delivery, refusal: MessageRefusedError) -> None:
        name = self._intake.name
        keep = self._may_be_read(delivery)
        await self._store.refuse(name, delivery, refusal, keep_content=keep)
        logger.warning(
            "Intake %r refused the message at %s: %s", name, delivery.position, refusal.reason
        )

    async def _try_again(self) -> None:
        for message in await self._store.messages_to_try(self._intake.name, limit=MESSAGES_AT_ONCE):
            if self._stopping.asked:
                return
            try:
                await self._enqueue(message.delivery)
            except MessageRefusedError as refusal:
                await self._refuse(message.delivery, refusal)
            else:
                await self._store.forget_message(message.id, tenant=message.tenant)
                self._wake()

    @property
    def _largest(self) -> int:
        # As JSON, text may take twice the room in the message that it takes in the payload.
        return 2 * self._max_payload_bytes + ROOM_AROUND_PAYLOAD

    def _may_be_read(self, delivery: Delivery) -> bool:
        around = sum(len(name) + len(value) for name, value in delivery.headers.items())
        return len(delivery.body) + around <= self._largest
