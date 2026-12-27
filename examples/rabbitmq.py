"""Turn a RabbitMQ message into a job, and tell RabbitMQ how the job ended.

export FAIRLANE_RABBITMQ_URL='amqps://user:password@host/vhost'
python examples/rabbitmq.py jobs.sqlite3
"""

import asyncio
import os
import sys
from dataclasses import dataclass

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message

from fairlane import (
    Bridge,
    Client,
    Envelope,
    Intake,
    JobContext,
    JobRegistry,
    Publish,
    Route,
    Worker,
)
from fairlane.brokers import RabbitBinding, RabbitExchange, RabbitMQ, RabbitQueue

jobs = JobRegistry()
ROUTE = "order.paid"


@dataclass
class Order:
    number: int


@jobs.job("invoice", Order, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Order) -> None:
    print(f"Invoice for order {payload.number} of {context.tenant}")


def _url() -> str:
    url = os.environ.get("FAIRLANE_RABBITMQ_URL")
    if not url:
        raise SystemExit(
            "Set FAIRLANE_RABBITMQ_URL to the RabbitMQ address, "
            "such as amqps://user:password@host/vhost."
        )
    return url


def _name(variable: str, fallback: str) -> str:
    return os.environ.get(variable, fallback)


async def _publish(url: str, exchange: str, body: bytes) -> None:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        declared = await channel.get_exchange(exchange, ensure=False)
        await declared.publish(
            Message(body, delivery_mode=DeliveryMode.PERSISTENT, message_id="4711"),
            routing_key=ROUTE,
            mandatory=True,
        )
    finally:
        await connection.close()


async def _event(url: str, queue: str) -> Envelope:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        found = await channel.get_queue(queue)
        async with asyncio.timeout(10):
            while True:
                message = await found.get(fail=False, no_ack=True)
                if message is not None:
                    return Envelope.from_json(message.body)
                await asyncio.sleep(0.05)
    finally:
        await connection.close()


async def main(path: str = "rabbitmq.sqlite3") -> None:
    url = _url()
    incoming = _name("FAIRLANE_RABBITMQ_QUEUE", "orders")
    outgoing = _name("FAIRLANE_RABBITMQ_EXCHANGE", "fairlane")
    told = f"{outgoing}-events"
    server = RabbitMQ(url=url)
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        incoming_exchange = await channel.declare_exchange(
            incoming, ExchangeType.TOPIC, durable=True
        )
        incoming_queue = await channel.declare_queue(
            incoming, durable=True, arguments={"x-queue-type": "classic"}
        )
        await incoming_queue.bind(incoming_exchange, routing_key=ROUTE)
        exchange = await channel.declare_exchange(outgoing, ExchangeType.TOPIC, durable=True)
        queue = await channel.declare_queue(told, durable=True)
        await queue.bind(exchange, routing_key="#")
    finally:
        await connection.close()

    bridge = Bridge(
        source="billing",
        intakes=[
            Intake(
                name="orders",
                queue=RabbitQueue(
                    server=server,
                    name=incoming,
                    create=RabbitBinding(exchange=incoming, routing_keys=[ROUTE]),
                ),
                routes=[Route(source="shop", event=ROUTE, job=invoice, tenants=["acme"])],
            )
        ],
        publish_to=RabbitExchange(server=server, name=outgoing, create=True),
    )
    paid = Envelope(source="shop", id="4711", event=ROUTE, tenant="acme", data={"number": 4711})
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            await _publish(url, incoming, paid.to_json())
            event = await _event(url, told)
            bridge.stop()
            worker.stop()
    print(event.event)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
