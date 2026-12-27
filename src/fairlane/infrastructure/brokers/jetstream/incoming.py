"""Takes messages from a durable JetStream pull consumer."""

import asyncio
from collections.abc import Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Final

from nats.aio.msg import Msg
from nats.errors import Error, MsgAlreadyAckdError, NotJSMessageError
from nats.js import api
from nats.js.client import JetStreamContext
from nats.js.errors import FetchDisconnectedError, NotFoundError

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.jetstream.connection import connect
from fairlane.infrastructure.brokers.jetstream.settings import JetStreamConsumer

if TYPE_CHECKING:
    from nats.aio.client import Client

FETCH_SECONDS: Final = 1.0
ACK_WAIT_SECONDS: Final = 30.0
ACK_SECONDS: Final = 5.0
PROGRESS_SECONDS: Final = 10.0  # Reset AckWait while a batch is still being stored.
MAX_ACK_PENDING: Final = 200  # Two bridges of 100 messages. The server default is 1,000.
MAX_DELIVER: Final = -1  # A long database outage must not make the server give a message up.
AWAY: Final = "NATS cannot be reached. Check that it runs, its address and how to sign in."
SETTLED: Final = (MsgAlreadyAckdError, NotJSMessageError)
AWAY_ERRORS: Final = (Error, OSError, TimeoutError)


class JetStreamMessages:
    """The messages of one durable pull consumer."""

    def __init__(self, queue: JetStreamConsumer) -> None:
        self._queue = queue
        self._client: Client | None = None
        self._subscription: JetStreamContext.PullSubscription | None = None
        self._held: dict[int, Msg] = {}
        self._progress: asyncio.Task[None] | None = None

    async def receive(self, room: int) -> Sequence[Delivery]:
        if room < 1:
            return []
        try:
            await self._ready()
            arrived = await self._fetch(room)
        except AWAY_ERRORS as exc:
            await self._drop()
            raise BrokerError(AWAY) from exc
        deliveries = [self._delivery(message) for message in arrived]
        for delivery, message in zip(deliveries, arrived, strict=True):
            self._held[id(delivery)] = message
        self._keep_alive()
        return deliveries

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        await self._answer(deliveries, ack=True)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        await self._answer(deliveries, ack=False)

    async def close(self) -> None:
        held = list(self._held.values())
        self._held.clear()
        await self._stop_progress()
        if held and self._connected():
            with suppress(*AWAY_ERRORS):
                await asyncio.gather(*(self._nak(message) for message in held))
        await self._drop()

    async def _fetch(self, need: int) -> list[Msg]:
        subscription = self._subscription
        if subscription is None:
            raise BrokerError(AWAY)
        try:
            # nats-py drains its pending queue first. If that queue already holds
            # ``need`` messages, a batch of ``need`` asks the server for 0.
            if subscription.pending_msgs >= need:
                taken: list[Msg] = []
                try:
                    while len(taken) < need:
                        taken += await subscription.fetch(batch=1, timeout=FETCH_SECONDS)
                except FetchDisconnectedError:
                    raise
                except TimeoutError:
                    return taken
                return taken
            return list(await subscription.fetch(batch=need, timeout=FETCH_SECONDS))
        except FetchDisconnectedError:
            raise
        except TimeoutError:
            return []

    async def _ready(self) -> None:
        if self._connected() and self._subscription is not None:
            return
        await self._drop()
        self._client = await connect(self._queue.server)
        jetstream = self._client.jetstream()
        try:
            await jetstream.stream_info(self._queue.stream)
        except NotFoundError as exc:
            raise ConfigurationError(
                f"The stream {self._queue.stream!r} does not exist. Create it before the bridge "
                "starts."
            ) from exc
        await self._require_consumer(jetstream)
        self._subscription = await jetstream.pull_subscribe_bind(
            self._queue.name, stream=self._queue.stream, pending_msgs_limit=MAX_ACK_PENDING
        )

    async def _require_consumer(self, jetstream: JetStreamContext) -> None:
        try:
            info = await jetstream.consumer_info(self._queue.stream, self._queue.name)
        except NotFoundError as exc:
            if not self._queue.create_for:
                raise ConfigurationError(
                    f"The consumer {self._queue.name!r} does not exist on stream "
                    f"{self._queue.stream!r}. Create a durable pull consumer with explicit "
                    "acknowledgement, or name the subjects in create_for."
                ) from exc
            info = await self._create_consumer(jetstream)
        config = info.config
        durable = bool(config.durable_name or config.name)
        pull = config.deliver_subject is None
        explicit = config.ack_policy == api.AckPolicy.EXPLICIT
        if durable and pull and explicit:
            return
        raise ConfigurationError(
            f"The consumer {self._queue.name!r} on stream {self._queue.stream!r} must be a "
            "durable pull consumer with explicit acknowledgement, or messages would be lost."
        )

    async def _create_consumer(self, jetstream: JetStreamContext) -> api.ConsumerInfo:
        subjects = list(self._queue.create_for)
        config = api.ConsumerConfig(
            name=self._queue.name,
            durable_name=self._queue.name,
            ack_policy=api.AckPolicy.EXPLICIT,
            deliver_policy=api.DeliverPolicy.ALL,
            ack_wait=ACK_WAIT_SECONDS,
            max_ack_pending=MAX_ACK_PENDING,
            max_deliver=MAX_DELIVER,
            filter_subject=subjects[0] if len(subjects) == 1 else None,
            filter_subjects=subjects if len(subjects) > 1 else None,
        )
        try:
            created: api.ConsumerInfo = await jetstream.add_consumer(
                self._queue.stream, config=config
            )
        except Error:
            created = await jetstream.consumer_info(self._queue.stream, self._queue.name)
        return created

    def _delivery(self, message: Msg) -> Delivery:
        metadata = message.metadata
        headers = {
            name: value
            for name, value in (message.headers or {}).items()
            if name != api.Header.STATUS
        }
        return Delivery(
            body=message.data,
            position=f"{metadata.stream}/{metadata.sequence.stream}",
            headers=headers,
            order=message.subject,
        )

    async def _answer(self, deliveries: Sequence[Delivery], *, ack: bool) -> None:
        messages = self._release(deliveries)
        if not messages:
            return
        try:
            if ack:
                async with asyncio.timeout(ACK_SECONDS):
                    await asyncio.gather(*(self._ack(message) for message in messages))
            else:
                await asyncio.gather(*(self._nak(message) for message in messages))
        except AWAY_ERRORS as exc:
            await self._drop()
            raise BrokerError(AWAY) from exc

    def _release(self, deliveries: Sequence[Delivery]) -> list[Msg]:
        messages: list[Msg] = []
        for delivery in deliveries:
            message = self._held.pop(id(delivery), None)
            if message is not None:
                messages.append(message)
        if not self._held and self._progress is not None and not self._progress.done():
            self._progress.cancel()
        return messages

    async def _ack(self, message: Msg) -> None:
        with suppress(*SETTLED):
            await message.ack_sync(timeout=ACK_SECONDS)

    async def _nak(self, message: Msg) -> None:
        with suppress(*SETTLED):
            await message.nak()

    def _keep_alive(self) -> None:
        if self._held and (self._progress is None or self._progress.done()):
            self._progress = asyncio.create_task(self._tell_progress())

    async def _tell_progress(self) -> None:
        while self._held:
            await asyncio.sleep(PROGRESS_SECONDS)
            for message in list(self._held.values()):
                try:
                    await message.in_progress()
                except AWAY_ERRORS:
                    return

    async def _stop_progress(self) -> None:
        task = self._progress
        self._progress = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    def _connected(self) -> bool:
        client = self._client
        return client is not None and client.is_connected and not client.is_closed

    async def _drop(self) -> None:
        await self._stop_progress()
        self._held.clear()
        subscription, client = self._subscription, self._client
        self._subscription = None
        self._client = None
        if subscription is not None:
            with suppress(Error, OSError, ValueError):
                await subscription.unsubscribe()
        if client is not None and not client.is_closed:
            await client.close()
