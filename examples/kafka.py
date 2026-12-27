"""Take paid orders from Apache Kafka as jobs, and tell Kafka how each job ended.

docs/kafka.md shows how to create the two topics and send an order.

export KAFKA_SERVERS=localhost:9092
python examples/kafka.py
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
from fairlane.brokers import Kafka, KafkaSubscription, KafkaTopic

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
    cluster = Kafka(servers=os.environ["KAFKA_SERVERS"].split(","))
    bridge = Bridge(
        source="billing",
        intakes=[
            Intake(
                name="orders",
                queue=KafkaSubscription(cluster=cluster, topics=[ORDERS], group="fairlane"),
                routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
            )
        ],
        publish_to=KafkaTopic(cluster=cluster, name=JOBS),
    )
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            print(f"Told Kafka: {await first_outcome(client)}")
            # A service runs on. The example ends here.
            bridge.stop()
            worker.stop()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
