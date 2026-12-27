"""Turn a RabbitMQ message into a job, and tell RabbitMQ how the job ended.

docs/rabbitmq.md shows how to send an order and read the event.

export RABBITMQ_URL=amqp://user:password@localhost/
python examples/rabbitmq.py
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
from fairlane.brokers import RabbitBinding, RabbitExchange, RabbitMQ, RabbitQueue

QUEUE = os.environ.get("ORDERS", "orders")
EXCHANGE = os.environ.get("EVENTS", "fairlane")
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
    server = RabbitMQ(url=os.environ["RABBITMQ_URL"])
    bridge = Bridge(
        source="billing",
        intakes=[
            Intake(
                name="orders",
                queue=RabbitQueue(
                    server=server,
                    name=QUEUE,
                    create=RabbitBinding(exchange=QUEUE, routing_keys=["order.paid"]),
                ),
                routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
            )
        ],
        publish_to=RabbitExchange(server=server, name=EXCHANGE, create=True),
    )
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            print(f"Told RabbitMQ: {await first_outcome(client)}")
            # A service runs on. The example ends here.
            bridge.stop()
            worker.stop()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
