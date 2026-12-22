---
order: 2
topic: reliability
label: "Transactional outbox"
title: "The transactional outbox pattern in Python"
description: "Publish an event only if the data was committed, and never lose one. Use a job as the outbox entry, with retries, ordering and history included."
answer: "Write a job in the same transaction as your change, and let its handler publish the event. The jobs table is the outbox, and the worker is the relay that empties it."
---

## The problem

You save an order and publish `order.placed`. Two systems cannot commit together. If you publish first, the order may roll back. If you
commit first, the program may die before it publishes.

The [outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html) stores the event as a row in the same transaction, and a separate process publishes it later. Written by hand,
that needs a table, a relay that polls it, locking between relays, retries and cleaning up.

## A job is an outbox entry

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class OrderPlaced:
    number: int


@jobs.job("publish-order-placed", OrderPlaced, max_attempts=20)
async def publish(context: JobContext, event: OrderPlaced) -> None:
    await broker.publish(
        "order.placed",
        {"number": event.number},
        message_id=context.operation_key("publish"),
    )


async with connection.transaction():
    await connection.execute("INSERT INTO orders ...")
    await client.enqueue(
        publish,
        OrderPlaced(number=7),
        tenant="shop",
        ordering_key="order-7",
        connection=connection,
    )
```

`broker` stands for your own broker's client, and `connection` is an asyncpg connection. [Other databases](/features/transactional-enqueue/) begin a
transaction differently.

- The event exists exactly when the order does.
- `ordering_key` publishes the events of one order in the order they were written.
- A failed attempt is repeated after a growing delay, up to 20 times here.

## Consumers must expect repeats

A worker can die after it published and before it recorded that. The event is then published again. Every attempt sends the same
`operation_key`, so a consumer can ignore an id it has already seen.

## Do you need the broker at all?

If the consumer is your own application, let it be the handler. The job then does the work itself, and there is one system less.
