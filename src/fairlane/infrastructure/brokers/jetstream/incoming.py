"""Takes messages from a durable JetStream pull consumer."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager, suppress
from typing import TYPE_CHECKING, Final

from nats.aio.msg import Msg
from nats.errors import Error
from nats.js import api
from nats.js.client import JetStreamContext
from nats.js.errors import APIError, FetchDisconnectedError, NotFoundError

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.jetstream.connection import connect, unreachable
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
_LOST_CONNECTION: Final = (Error, OSError)


class JetStreamMessages:
    """The messages of one durable pull consumer."""

    def __init__(self, queue: JetStreamConsumer) -> None:
        self._queue = queue
        self._client: Client | None = None
        self._subscription: JetStreamContext.PullSubscription | None = None
        self._held: dict[Delivery, Msg] = {}
        self._renewal: asyncio.Task[None] | None = None
        self._renew_seconds = ACK_WAIT_SECONDS / 3

    async def receive(self, room: int) -> Sequence[Delivery]:
        async with self._leaving_on_trouble():
            subscription = self._subscription or await self._connect()
            arrived = await _fetch(subscription, room)
        self._held = {_delivery(message): message for message in arrived}
        if self._held:
            self._renewal = asyncio.create_task(self._renew())
        return list(self._held)

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        await self._answer(deliveries, Msg.Ack.Ack)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        await self._answer(deliveries, Msg.Ack.Nak)

    async def close(self) -> None:
        """Give back what is in hand and leave. Without an answer, it comes again by itself."""
        await self._stop_renewal()
        held, self._held = self._held, {}
        client, self._client, self._subscription = self._client, None, None
        if client is not None:
            with suppress(*_LOST_CONNECTION):
                await asyncio.gather(*(message.nak() for message in held.values()))
            await client.close()

    async def _answer(self, deliveries: Sequence[Delivery], answer: bytes) -> None:
        """Answer messages and wait until the server has acted on each.

        Without the wait, the next fetch may overtake messages that were given back, and bring
        later ones of the same order first.
        """
        client = self._client
        if client is None:
            return
        async with self._leaving_on_trouble():
            await self._stop_renewal()
            messages = [self._held.pop(each) for each in deliveries if each in self._held]
            await asyncio.gather(
                *(client.request(each.reply, answer, timeout=ANSWER_SECONDS) for each in messages)
            )

    async def _connect(self) -> JetStreamContext.PullSubscription:
        self._client = await connect(self._queue.server)
        jetstream = self._client.jetstream()
        consumer = await self._consumer(jetstream)
        self._renew_seconds = (consumer.ack_wait or ACK_WAIT_SECONDS) / 3
        self._subscription = await jetstream.pull_subscribe_bind(
            self._queue.name, stream=self._queue.stream, pending_msgs_limit=MAX_ACK_PENDING
        )
        return self._subscription

    async def _consumer(self, jetstream: JetStreamContext) -> api.ConsumerConfig:
        """Find the consumer, or create it when the settings allow that."""
        stream, name = self._queue.stream, self._queue.name
        try:
            info = await jetstream.consumer_info(stream, name)
        except NotFoundError as exc:
            if exc.err_code == STREAM_NOT_FOUND:
                raise BrokerError(
                    f"The stream {stream!r} does not exist. Create it, and the bridge goes on."
                ) from exc
            if exc.err_code != CONSUMER_NOT_FOUND:
                raise
            if not self._queue.create_for:
                raise BrokerError(
                    f"The consumer {name!r} does not exist on stream {stream!r}. Create a durable "
                    "pull consumer with explicit acknowledgement, or name the subjects in "
                    "create_for."
                ) from exc
            info = await jetstream.add_consumer(stream, config=self._new_consumer())
        config: api.ConsumerConfig = info.config
        if (
            not (config.durable_name or config.name)
            or config.deliver_subject is not None
            or config.ack_policy != api.AckPolicy.EXPLICIT
        ):
            raise ConfigurationError(
                f"The consumer {name!r} on stream {stream!r} must be a durable pull consumer with "
                "explicit acknowledgement, or messages would be lost."
            )
        return config

    def _new_consumer(self) -> api.ConsumerConfig:
        subjects = list(self._queue.create_for)
        return api.ConsumerConfig(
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

    async def _renew(self) -> None:
        """Tell the server that messages are still being stored, for as long as it takes."""
        with suppress(*_LOST_CONNECTION):  # The next answer to a message reports it.
            while True:
                await asyncio.sleep(self._renew_seconds)
                for message in list(self._held.values()):
                    await message.in_progress()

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
        except APIError as exc:
            await self.close()
            raise BrokerError(f"NATS answered: {exc.description or 'no description'}.") from exc
        except _LOST_CONNECTION as exc:
            await self.close()
            raise unreachable() from exc
        except (BrokerError, ConfigurationError, asyncio.CancelledError):
            await self.close()
            raise


async def _fetch(subscription: JetStreamContext.PullSubscription, room: int) -> list[Msg]:
    # nats-py first hands out what came too late for the last fetch. When that is as much as was
    # asked for, it asks the server for none, which only a fetch of one message allows.
    batch = 1 if subscription.pending_msgs >= room else room
    try:
        return list(await subscription.fetch(batch=batch, timeout=FETCH_SECONDS))
    except FetchDisconnectedError:
        raise
    except TimeoutError:
        return []


def _delivery(message: Msg) -> Delivery:
    metadata = message.metadata
    return Delivery(
        body=message.data,
        position=f"{metadata.stream}/{metadata.sequence.stream}",
        headers={
            name: value
            for name, value in (message.headers or {}).items()
            if name != api.Header.STATUS
        },
        order=message.subject,
    )
