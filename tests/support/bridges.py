"""Running a bridge inside a test."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from fairlane import ALL, Bridge, Client, Envelope, Intake, Job, Route
from fairlane.domain.bridges.brokers import Destination, Queue
from support.jobs import reply
from support.workers import DEADLINE_SECONDS


@asynccontextmanager
async def carrying(client: Client, bridge: Bridge) -> AsyncIterator[None]:
    """Run a bridge for the length of a block, then let it finish what is in hand."""
    task = asyncio.create_task(bridge.run(client))
    try:
        yield
    finally:
        bridge.stop()
        async with asyncio.timeout(DEADLINE_SECONDS):
            await task


def replies(queue: Queue, *, most_waiting_jobs: int = 10_000) -> Intake:
    """Take the orders of a shop as jobs that reply."""
    route = Route(source="shop", event="order.paid", job=reply, tenants=["acme"])
    return Intake(name="orders", queue=queue, routes=[route], most_waiting_jobs=most_waiting_jobs)


def order(
    number: int, *, tenant: str = "acme", text: str = "hi", key: str | None = None
) -> Envelope:
    """Return the message of a shop that an order was paid."""
    return Envelope(
        source="shop",
        id=f"order-{number}",
        event="order.paid",
        tenant=tenant,
        ordering_key=key,
        data={"text": text},
    )


async def stored(client: Client) -> Sequence[Job]:
    """Return all jobs in the order in which they were stored."""
    return list(reversed(await client.jobs(tenant=ALL, limit=500)))


def publishing(destination: Destination) -> Bridge:
    return Bridge(publish_to=destination, source="billing")
