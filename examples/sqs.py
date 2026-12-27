"""Take paid orders from Amazon SQS as jobs, and tell another queue how each job ended.

The queues must already exist. docs/sqs.md has the rights and the limits.

export AWS_REGION=eu-west-1 ORDERS_URL=https://... JOBS_URL=https://...
python examples/sqs.py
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
from fairlane.brokers import Sqs, SqsQueue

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
    service = Sqs(region=os.environ["AWS_REGION"], endpoint=os.environ.get("AWS_ENDPOINT_URL"))
    bridge = Bridge(
        source="billing",
        intakes=[
            Intake(
                name="orders",
                queue=SqsQueue(service=service, url=os.environ["ORDERS_URL"]),
                routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
            )
        ],
        publish_to=SqsQueue(service=service, url=os.environ["JOBS_URL"]),
    )
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            print(f"Told SQS: {await first_outcome(client)}")
            # A service runs on. The example ends here.
            bridge.stop()
            worker.stop()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
