"""Connects the queue to message brokers."""

import asyncio
import logging
from collections.abc import AsyncIterator, Coroutine, Sequence
from contextlib import asynccontextmanager
from typing import Final

from fairlane._starting import end_starting_child
from fairlane.application.bridges.receive import Receiver
from fairlane.application.bridges.send import Sender
from fairlane.application.bridges.stopping import Stopping
from fairlane.bootstrap.brokers import open_destination, open_queue
from fairlane.domain.bridges.brokers import Destination, EventPublisher, IncomingMessages
from fairlane.domain.bridges.envelope import validate_source
from fairlane.domain.bridges.routes import Intake
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.sdk.client import Client

logger = logging.getLogger("fairlane.bridge")

DEFAULT_SOURCE: Final = "fairlane"


class Bridge:
    """Turns messages of brokers into jobs, and tells a broker what happened to jobs.

    It runs no jobs. Run it beside a worker or in a process of its own, and as many of them as you
    like. While a broker is down, workers go on, and events wait in the database.

    ``intakes`` are the queues to take messages from. ``publish_to`` is where events go about jobs
    whose kind has ``publish``. ``source`` names your application in these events.
    """

    def __init__(
        self,
        *,
        intakes: Sequence[Intake] = (),
        publish_to: Destination | None = None,
        source: str = DEFAULT_SOURCE,
    ) -> None:
        validate_source(source)
        if not intakes and publish_to is None:
            raise ConfigurationError("Give a bridge intakes, publish_to or both.")
        if len({intake.name for intake in intakes}) != len(intakes):
            raise ConfigurationError("Two intakes of a bridge have the same name.")
        self.intakes = tuple(intakes)
        self.publish_to = publish_to
        self.source = source
        self._stopping: Stopping | None = None

    async def run(self, client: Client) -> None:
        """Carry messages and events until ``stop`` is called.

        Cancelling it loses nothing either: what was not finished comes again.
        """
        end_starting_child("run a bridge")
        if self._stopping is not None:
            raise ConfigurationError("This bridge runs already. Create another one.")
        self._stopping = Stopping()
        try:
            await client.check_schema()
            async with self._opened() as (queues, publisher):
                await _all(self._work(client, self._stopping, queues, publisher))
        finally:
            self._stopping = None

    def stop(self) -> None:
        """Take no more messages. ``run`` returns once those in hand are stored."""
        if self._stopping is not None:
            self._stopping.ask()

    @asynccontextmanager
    async def _opened(
        self,
    ) -> AsyncIterator[tuple[Sequence[IncomingMessages], EventPublisher | None]]:
        queues = [open_queue(intake.queue) for intake in self.intakes]
        publisher = None if self.publish_to is None else open_destination(self.publish_to)
        try:
            yield queues, publisher
        finally:
            for queue in queues:
                await _close(queue)
            if publisher is not None:
                await _close(publisher)

    def _work(
        self,
        client: Client,
        stopping: Stopping,
        queues: Sequence[IncomingMessages],
        publisher: EventPublisher | None,
    ) -> list[Coroutine[object, object, None]]:
        work = []
        for intake, messages in zip(self.intakes, queues, strict=True):
            receiver = Receiver(
                intake,
                messages,
                client.store,
                max_payload_bytes=client.settings.max_payload_bytes,
                stopping=stopping,
                wake=client.wake,
            )
            work += [receiver.run(), receiver.run_again()]
        if publisher is not None:
            sender = Sender(
                publisher,
                client.store,
                source=self.source,
                poll_seconds=client.settings.poll_seconds,
                stopping=stopping,
            )
            work.append(sender.run())
        return work


async def _close(opened: IncomingMessages | EventPublisher) -> None:
    try:
        await opened.close()
    except BrokerError:
        logger.warning("A broker could not be left in good order.", exc_info=True)


async def _all(work: Sequence[Coroutine[object, object, None]]) -> None:
    """Run everything at once. The first error ends the others and is raised as it is."""
    tasks = [asyncio.create_task(each) for each in work]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
