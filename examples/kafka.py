"""Turn Kafka records into jobs, then publish how each job ended.

Create nothing by hand: the program makes its two topics if they are missing.

    export FAIRLANE_KAFKA=localhost:9092
    python examples/kafka.py kafka.sqlite3
"""

import asyncio
import os
import sys
from dataclasses import dataclass
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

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
from fairlane.brokers import Kafka, KafkaSubscription, KafkaTopic

jobs = JobRegistry()
SERVERS = os.environ["FAIRLANE_KAFKA"]
ORDERS = os.environ.get("FAIRLANE_KAFKA_ORDERS", "orders")
EVENTS = os.environ.get("FAIRLANE_KAFKA_EVENTS", "job-events")
GROUP = os.environ.get("FAIRLANE_KAFKA_GROUP", "fairlane-example")


@dataclass
class Invoice:
    order: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None:
    print(f"Invoice for order {payload.order} of {context.tenant}")


def paid(number: int) -> Envelope:
    return Envelope(
        source="shop",
        id=f"order-{number}",
        event="order.paid",
        tenant="acme",
        data={"order": number},
    )


async def ensure_topics() -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=SERVERS)
    await admin.start()
    try:
        listed = set(await admin.list_topics())
        missing = [NewTopic(name, 3, 1) for name in (ORDERS, EVENTS) if name not in listed]
        if missing:
            await admin.create_topics(missing)
        async with asyncio.timeout(10):
            while True:
                listed = set(await admin.list_topics())
                if ORDERS in listed and EVENTS in listed:
                    return
                await asyncio.sleep(0.05)
    finally:
        await admin.close()


async def send_orders() -> None:
    producer = AIOKafkaProducer(bootstrap_servers=SERVERS)
    await producer.start()
    try:
        for number in (4711, 4712):
            await producer.send_and_wait(ORDERS, paid(number).to_json())
        await producer.send_and_wait(ORDERS, paid(4711).to_json())
    finally:
        await producer.stop()


async def read_events(limit: int) -> list[str]:
    consumer = AIOKafkaConsumer(
        EVENTS,
        bootstrap_servers=SERVERS,
        group_id=f"fairlane-example-reader-{uuid4()}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    names: list[str] = []
    try:
        while len(names) < limit:
            batch = await consumer.getmany(timeout_ms=1_000)
            for records in batch.values():
                names.extend(Envelope.from_json(record.value).event for record in records)
        return names
    finally:
        await consumer.stop()


async def main(path: str = "kafka.sqlite3") -> None:
    await ensure_topics()
    await send_orders()
    cluster = Kafka(servers=SERVERS.split(","))
    bridge = Bridge(
        source="billing",
        intakes=[
            Intake(
                name="orders",
                queue=KafkaSubscription(cluster=cluster, topics=[ORDERS], group=GROUP),
                routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
            )
        ],
        publish_to=KafkaTopic(cluster=cluster, name=EVENTS),
    )
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            names = await read_events(2)
            bridge.stop()
            worker.stop()
    print(names)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
