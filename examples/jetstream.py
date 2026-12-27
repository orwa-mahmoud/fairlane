"""Take paid orders from NATS JetStream as jobs, and tell NATS how each job ended.

docs/nats.md shows how to create the two streams and send an order.

export NATS_URL=nats://localhost:4222
python examples/jetstream.py
"""

import asyncio
import os
import sys
from dataclasses import dataclass

from fairlane import (
    Bridge,
    Client,
    EventState,
    Intake,
    JobContext,
    JobRegistry,
    Publish,
    Route,
    Worker,
)
from fairlane.brokers import JetStreamConsumer, JetStreamSubject, Nats

ORDERS = os.environ.get("ORDERS", "orders")
JOBS = os.environ.get("JOBS", "jobs")
jobs = JobRegistry()


@dataclass
class Order:
    number: int


@jobs.job("invoice", Order, publish=Publish.OUTCOME)
async def invoice(context: JobContext, order: Order) -> None:
    print(f"Invoice for order {order.number} of {context.tenant}")


async def first_outcome(client: Client) -> str:
    """Wait until the broker has the first event, and return its name."""
    while True:
        sent = await client.events(tenant="acme", state=EventState.SENT)
        if sent:
            return sent[0].name
        await asyncio.sleep(0.1)


async def main(path: str = "jobs.sqlite3") -> None:
    server = Nats(servers=[os.environ["NATS_URL"]])
    bridge = Bridge(
        source="billing",
        intakes=[
            Intake(
                name="orders",
                queue=JetStreamConsumer(
                    server=server, stream=ORDERS, name="fairlane", create_for=[f"{ORDERS}.>"]
                ),
                routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
            )
        ],
        publish_to=JetStreamSubject(server=server, prefix=JOBS),
    )
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            print(f"Told NATS: {await first_outcome(client)}")
            # A service runs on. The example ends here.
            bridge.stop()
            worker.stop()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
