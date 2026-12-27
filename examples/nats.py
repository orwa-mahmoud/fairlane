"""Take a paid order from JetStream, run it, and publish how it ended.

Create the two streams first, as docs/nats.md shows. Put a message on the
orders subject, then:

    export NATS_URL=nats://127.0.0.1:4222
    python examples/nats.py nats.sqlite3
"""

import asyncio
import os
import sys
from dataclasses import dataclass
from pathlib import Path

from fairlane import (
    ALL,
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

jobs = JobRegistry()


@dataclass
class Invoice:
    number: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> dict[str, int]:
    print(f"Invoice {payload.number} of {context.tenant}")
    return {"number": payload.number}


def _need(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if not value:
        raise SystemExit(f"Set {name}.")
    return value


def _keep_nats_package() -> None:
    """Running this file puts examples/ first, which hides the installed nats package."""
    examples = Path(__file__).resolve().parent
    if sys.path and Path(sys.path[0]).resolve() == examples:
        sys.path.pop(0)


async def main(path: str = "nats.sqlite3") -> None:
    _keep_nats_package()
    url = _need("NATS_URL")
    orders = _need("NATS_ORDERS_STREAM", "ORDERS")
    consumer = _need("NATS_CONSUMER", "fairlane")
    orders_filter = _need("NATS_ORDERS_FILTER", "orders.>")
    prefix = _need("NATS_JOBS_PREFIX", "jobs")
    server = Nats(servers=[url])
    bridge = Bridge(
        source="billing",
        intakes=[
            Intake(
                name="orders",
                queue=JetStreamConsumer(
                    server=server,
                    stream=orders,
                    name=consumer,
                    create_for=[orders_filter],
                ),
                routes=[
                    Route(
                        source="shop",
                        event="order.paid",
                        job=invoice,
                        tenants=["acme"],
                    )
                ],
            )
        ],
        publish_to=JetStreamSubject(server=server, prefix=prefix),
    )
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            while True:
                waiting = await client.events(tenant=ALL, state=EventState.WAITING)
                sent = await client.events(tenant=ALL, state=EventState.SENT)
                if sent and not waiting:
                    break
                await asyncio.sleep(0.05)
            bridge.stop()
            worker.stop()
    print(sent[0].name)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
