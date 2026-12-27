"""Sends stored events to a broker."""

import asyncio
import logging
from typing import Final

from fairlane._jitter import between
from fairlane.application.bridges.stopping import Stopping, Trouble
from fairlane.domain.bridges.brokers import EventPublisher, SendReport
from fairlane.domain.bridges.events import ClaimedEvents, EventStore
from fairlane.domain.jobs.policies import RetryPolicy
from fairlane.errors import BrokerError, StoreError

logger = logging.getLogger("fairlane.bridge")

EVENTS_AT_ONCE: Final = 100
SEND_SECONDS: Final = 30.0
"""How long a broker may take to confirm events."""
CLAIM_SECONDS: Final = 2 * SEND_SECONDS
"""How long no other process sends the same events, which leaves time to store the answer."""
MOST_TRIES: Final = 20
"""How often an event is sent that the broker does not confirm, before it is set aside."""
NEXT_TRY: Final = RetryPolicy()


class Sender:
    """Sends each event until the broker has confirmed it.

    An event may arrive twice, when a process ends between the confirmation and the note about it.
    It has the same id then.
    """

    def __init__(
        self,
        publisher: EventPublisher,
        store: EventStore,
        *,
        source: str,
        poll_seconds: float,
        stopping: Stopping,
    ) -> None:
        self._publisher = publisher
        self._store = store
        self._source = source
        self._poll_seconds = poll_seconds
        self._stopping = stopping

    async def run(self) -> None:
        """Send events until the bridge stops."""
        broker = Trouble("send events to the broker", self._stopping)
        database = Trouble("read and store the state of events", self._stopping)
        while not self._stopping.asked:
            try:
                claimed = await self._store.claim_events(
                    limit=EVENTS_AT_ONCE, seconds=CLAIM_SECONDS
                )
                if claimed.events:
                    await self._send(claimed)
            except StoreError as exc:
                await database.wait(exc)
                continue
            except BrokerError as exc:
                await broker.wait(exc)
                continue
            database.over()
            if claimed.events:
                broker.over()
            else:
                await self._stopping.wait(self._poll_seconds)

    async def _send(self, claimed: ClaimedEvents) -> None:
        outgoing = [event.outgoing(self._source) for event in claimed.events]
        try:
            async with asyncio.timeout(SEND_SECONDS):
                report = await self._publisher.publish(outgoing)
        except BrokerError:  # Nobody answered, which says nothing about the events.
            await self._store.release_events(claimed)
            raise
        except TimeoutError as exc:
            await self._store.release_events(claimed)
            raise BrokerError("The broker did not confirm the events in time.") from exc
        await self._settle(claimed, report)

    async def _settle(self, claimed: ClaimedEvents, report: SendReport) -> None:
        set_aside: dict[str, str] = {}
        again_in: dict[str, float] = {}
        for event in claimed.events:
            if event.id in report.confirmed:
                continue
            tries = event.tries + 1
            if event.id in report.refused:
                set_aside[event.id] = report.refused[event.id]
            elif tries >= MOST_TRIES:
                set_aside[event.id] = f"The broker did not confirm it in {tries} tries."
            else:
                again_in[event.id] = NEXT_TRY.delay(tries, spread=between(0, 1))
        for event_id, why in set_aside.items():
            logger.warning("Event %s was set aside: %s", event_id, why)
        await self._store.settle_events(
            claimed, sent=report.confirmed, set_aside=set_aside, again_in=again_in
        )
