"""Takes messages from a durable JetStream pull consumer."""

import asyncio
from collections.abc import Sequence
from contextlib import suppress
from typing import TYPE_CHECKING, Final

from nats.aio.msg import Msg
from nats.errors import ConnectionClosedError, Error
from nats.js import api
from nats.js.client import JetStreamContext
from nats.js.errors import APIError, FetchDisconnectedError, NotFoundError

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.jetstream.connection import connect
from fairlane.infrastructure.brokers.jetstream.settings import JetStreamConsumer

if TYPE_CHECKING:
    from nats.aio.client import Client

FETCH_SECONDS: Final = 1.0
"""How long ``receive`` waits for a message before it returns nothing."""
ACK_WAIT_SECONDS: Final = 30.0
"""How long the server waits for an acknowledgement. The JetStream default."""
ANSWER_SECONDS: Final = 5.0
"""How long the server may take to confirm that a message is acknowledged or given back."""
MAX_ACK_PENDING: Final = 200
"""Two bridges of 100 messages. The server default is 1,000."""
MAX_DELIVER: Final = -1
"""A long database outage must not make the server give a message up."""
STREAM_NOT_FOUND: Final = 10059
"""JetStream answers this when the stream is missing. The consumer call tells both cases apart."""
CONSUMER_NOT_FOUND: Final = 10014
"""JetStream answers this when the stream is there and the consumer is not."""
AWAY: Final = "NATS cannot be reached. Check that it runs, its address and how to sign in."
_FAILURES: Final = (Error, OSError, TimeoutError)


class JetStreamMessages:
    """The messages of one durable pull consumer."""

    def __init__(self, queue: JetStreamConsumer) -> None:
        self._queue = queue
        self._client: Client | None = None
        self._subscription: JetStreamContext.PullSubscription | None = None
        self._held: dict[Delivery, Msg] = {}
        self._progress: asyncio.Task[None] | None = None
        self._progress_seconds = ACK_WAIT_SECONDS / 3

    async def receive(self, room: int) -> Sequence[Delivery]:
        if room < 1:
            return []
        try:
            arrived = await self._fetch(await self._ready(), room)
        except (BrokerError, ConfigurationError):
            await self._drop()
            raise
        except APIError as exc:
            await self._drop()
            raise _answered(exc) from exc
        except _FAILURES as exc:
            await self._drop()
            raise BrokerError(AWAY) from exc
        deliveries = [self._delivery(message) for message in arrived]
        self._held.update(zip(deliveries, arrived, strict=True))
        self._keep_alive()
        return deliveries

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        await self._answer(deliveries, Msg.Ack.Ack)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        await self._answer(deliveries, Msg.Ack.Nak)

    async def close(self) -> None:
        held = list(self._held.values())
        self._held.clear()
        await self._stop_progress()
        if held and self._client is not None and self._client.is_connected:
            with suppress(*_FAILURES):
                await asyncio.gather(*(message.nak() for message in held))
        await self._drop()

    async def _fetch(self, subscription: JetStreamContext.PullSubscription, room: int) -> list[Msg]:
        # nats-py drains leftovers first. When that queue already holds as many
        # messages as were asked for, a batch of that size asks the server for none.
        batch = 1 if subscription.pending_msgs >= room else room
        try:
            return list(await subscription.fetch(batch=batch, timeout=FETCH_SECONDS))
        except FetchDisconnectedError:
            raise
        except TimeoutError:
            return []

    async def _ready(self) -> JetStreamContext.PullSubscription:
        if (
            self._subscription is not None
            and self._client is not None
            and self._client.is_connected
        ):
            return self._subscription
        await self._drop()
        client = await connect(self._queue.server)
        self._client = client
        jetstream = client.jetstream()
        info = await self._require_consumer(jetstream)
        wait = info.config.ack_wait
        self._progress_seconds = (ACK_WAIT_SECONDS if wait is None else wait) / 3
        subscription = await jetstream.pull_subscribe_bind(
            self._queue.name, stream=self._queue.stream, pending_msgs_limit=MAX_ACK_PENDING
        )
        self._subscription = subscription
        return subscription

    async def _require_consumer(self, jetstream: JetStreamContext) -> api.ConsumerInfo:
        try:
            found: api.ConsumerInfo = await jetstream.consumer_info(
                self._queue.stream, self._queue.name
            )
            info = found
        except NotFoundError as exc:
            info = await self._missing(jetstream, exc)
        config = info.config
        durable = bool(config.durable_name or config.name)
        pull = config.deliver_subject is None
        explicit = config.ack_policy == api.AckPolicy.EXPLICIT
        if durable and pull and explicit:
            return info
        raise ConfigurationError(
            f"The consumer {self._queue.name!r} on stream {self._queue.stream!r} must be a "
            "durable pull consumer with explicit acknowledgement, or messages would be lost."
        )

    async def _missing(self, jetstream: JetStreamContext, error: NotFoundError) -> api.ConsumerInfo:
        if error.err_code == STREAM_NOT_FOUND:
            raise BrokerError(
                f"The stream {self._queue.stream!r} does not exist. Create it, and the bridge "
                "goes on."
            ) from error
        if error.err_code != CONSUMER_NOT_FOUND:
            raise _answered(error) from error
        if not self._queue.create_for:
            raise BrokerError(
                f"The consumer {self._queue.name!r} does not exist on stream "
                f"{self._queue.stream!r}. Create a durable pull consumer with explicit "
                "acknowledgement, or name the subjects in create_for."
            ) from error
        return await self._create_consumer(jetstream)

    async def _create_consumer(self, jetstream: JetStreamContext) -> api.ConsumerInfo:
        subjects = list(self._queue.create_for)
        created: api.ConsumerInfo = await jetstream.add_consumer(
            self._queue.stream,
            config=api.ConsumerConfig(
                name=self._queue.name,
                durable_name=self._queue.name,
                ack_policy=api.AckPolicy.EXPLICIT,
                deliver_policy=api.DeliverPolicy.ALL,
                ack_wait=ACK_WAIT_SECONDS,
                max_ack_pending=MAX_ACK_PENDING,
                max_deliver=MAX_DELIVER,
                filter_subject=subjects[0] if len(subjects) == 1 else None,
                filter_subjects=subjects if len(subjects) > 1 else None,
            ),
        )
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

    async def _answer(self, deliveries: Sequence[Delivery], answer: bytes) -> None:
        messages = self._release(deliveries)
        if not messages:
            return
        try:
            await asyncio.gather(*(self._tell(message, answer) for message in messages))
        except APIError as exc:
            await self._drop()
            raise _answered(exc) from exc
        except _FAILURES as exc:
            await self._drop()
            raise BrokerError(AWAY) from exc

    async def _tell(self, message: Msg, answer: bytes) -> None:
        """Answer a message and wait until the server has acted on it.

        Without the wait, the next fetch may overtake messages that were given back, and bring
        later ones of the same order first.
        """
        if self._client is None:
            raise ConnectionClosedError
        await self._client.request(message.reply, answer, timeout=ANSWER_SECONDS)

    def _release(self, deliveries: Sequence[Delivery]) -> list[Msg]:
        messages = [self._held.pop(delivery) for delivery in deliveries if delivery in self._held]
        if not self._held and self._progress is not None and not self._progress.done():
            self._progress.cancel()
        return messages

    def _keep_alive(self) -> None:
        if self._held and (self._progress is None or self._progress.done()):
            self._progress = asyncio.create_task(self._tell_progress())

    async def _tell_progress(self) -> None:
        while self._held:
            await asyncio.sleep(self._progress_seconds)
            for message in list(self._held.values()):
                try:
                    await message.in_progress()
                except _FAILURES:
                    return

    async def _stop_progress(self) -> None:
        task = self._progress
        self._progress = None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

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


def _answered(error: APIError) -> BrokerError:
    detail = error.description or "no description"
    return BrokerError(f"NATS answered: {detail}.")
