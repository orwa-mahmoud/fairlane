# Connecting message brokers

Fairlane needs no broker. The database holds every job, and applications submit jobs to it directly.
Connect a broker when other systems already speak through one:

- **Messages in.** A message that another system sends becomes a job.
- **Events out.** When a job has ended, other systems are told.

A `Bridge` does both. It runs no jobs. When the broker is down, jobs run on, and events wait in the
database until it is back.

| Broker | Install | Take messages from | Send events to |
| --- | --- | --- | --- |
| [RabbitMQ](rabbitmq.md) | `fairlane[rabbitmq]` | `RabbitQueue` | `RabbitExchange` |
| [Apache Kafka](kafka.md) | `fairlane[kafka]` | `KafkaSubscription` | `KafkaTopic` |
| [Amazon SQS](sqs.md) | `fairlane[sqs]` | `SqsQueue` | `SqsQueue` |
| [NATS JetStream](nats.md) | `fairlane[nats]` | `JetStreamConsumer` | `JetStreamSubject` |

All of them come from `fairlane.brokers`. Each has a guide with a program to try, the rights it needs and
its limits: [RabbitMQ](rabbitmq.md), [Apache Kafka](kafka.md), [Amazon SQS](sqs.md) and
[NATS JetStream](nats.md).

## A first bridge

`MemoryBroker` lives inside one process. It shows how a bridge works without a server, and it is for
the tests of your application.

```python
import asyncio
from dataclasses import dataclass

from fairlane import Bridge, Client, Envelope, Intake, JobContext, JobRegistry, Publish, Route, Worker
from fairlane.brokers import MemoryBroker, MemoryQueue, MemoryTopic

jobs = JobRegistry()


@dataclass
class Invoice:
    order: int


@jobs.job("invoice", Invoice, publish=Publish.OUTCOME)
async def invoice(context: JobContext, payload: Invoice) -> None:
    print(f"Invoice for order {payload.order} of {context.tenant}")


broker = MemoryBroker()
bridge = Bridge(
    source="billing",
    intakes=[
        Intake(
            name="orders",
            queue=MemoryQueue(broker=broker, name="orders"),
            routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
        )
    ],
    publish_to=MemoryTopic(broker=broker),
)


async def main() -> None:
    paid = Envelope(source="shop", id="4711", event="order.paid", tenant="acme", data={"order": 4711})
    broker.put("orders", paid.to_json())
    broker.put("orders", paid.to_json())  # A broker may deliver a message twice.
    async with Client.connect("sqlite:///jobs.db") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        async with asyncio.TaskGroup() as group:
            group.create_task(bridge.run(client))
            group.create_task(worker.run())
            while not broker.events:
                await asyncio.sleep(0.1)
            bridge.stop()
            worker.stop()
    print([event.name for event in broker.events])


asyncio.run(main())
```

It prints one invoice, because the second message is the first one again, and then
`['invoice.succeeded']`.

With a real broker only `queue` and `publish_to` are different.

## Run it

`fairlane bridge app:bridge` runs the bridge `bridge` of the module `app` in a process of its own.
`await bridge.run(client)` runs it inside a program, beside a worker if you like. Run as many as you
want: they share the messages and the events.

The first signal to stop lets a bridge store what it holds. What was not stored comes again.

## Messages in

### The envelope

A message is JSON with these fields:

```json
{
  "fairlane": 1,
  "source": "shop",
  "id": "4711",
  "event": "order.paid",
  "schema": 1,
  "tenant": "acme",
  "ordering_key": "order-4711",
  "correlation_id": "req-81",
  "data": {"order": 4711}
}
```

`fairlane`, `source`, `id` and `event` are needed. `data` becomes the payload of the job.
Applications in Python write it with `Envelope(...).to_json()`.

For messages in a format of your own, give the intake a function that reads them:

```python
def read_order(delivery: Delivery) -> Envelope:
    order = json.loads(delivery.body)
    return Envelope(source="shop", id=order["uuid"], event="order.paid", data={"order": order["no"]})

Intake(name="orders", queue=..., routes=[...], read=read_order)
```

Take the `id` from the message and never make a new one, or a repeated message becomes a second job.

### Repeated messages

The job gets the idempotency key `source/id`, such as `shop/4711`. A message that comes again finds
its job. Cleaning up deletes such a key 30 days after the job was submitted. Keep keys longer when the
broker may repeat older messages: see [Clean up](operations.md#clean-up).

The broker is told that a message has arrived only when the database has stored it.

### Who may send what

A `Route` lets one event of one source become one kind of job, for the tenants it names.
`tenants=ALL` trusts the source with every tenant, and `tenants={None}` is for events without one.
Every message says itself who sent it and for whom. Let the broker decide who may write to the queue.

A new shape of `data` gets a new `schema` number and a route of its own. Keep the old route while old
messages can still arrive.

### Messages that do not become a job

Such a message does not stop those behind it. It is stored with the reason, and the broker may forget it.

| Reason | What to do |
| --- | --- |
| `unreadable` | Correct the sender, or the function that reads the message |
| `no_route` | Add a route for this source, event and schema |
| `tenant_not_allowed` | Add the tenant to the route, if the source may speak for it |
| `invalid_data` | Correct the sender, or the payload of the job |
| `conflict` | The sender used one id for two different messages. Correct it there |
| `too_large` | Send a reference to the data, or raise `FAIRLANE_MAX_PAYLOAD_BYTES`. The content was not kept |

```sh
fairlane messages list --all-tenants
fairlane messages list --all-tenants --content
fairlane messages try-again MESSAGE_ID
fairlane messages delete MESSAGE_ID
```

`try-again` lets the running bridge look at the message once more, for example after you have added a
route. For a message that has a tenant, name it with `--tenant`.

### When more arrives than the workers can do

An intake takes no messages while 10,000 jobs of the database wait to start. Set another number with
`most_waiting_jobs`. The rest stays at the broker. An intake holds at most 100 messages at once.

## Events out

A kind of job says whether others are told:

```python
@jobs.job("export", Export, publish=Publish.OUTCOME)
```

`Publish.OUTCOME` sends the id, the kind, the tenant, how the job ended and its error code.
`Publish.RESULT` adds the result and the text of the error, which can hold private data.

The event is an envelope like the one above. Its `event` is the kind and the end, such as
`export.succeeded`, and its `source` is the one of the bridge. The same names travel in the headers
`fairlane-source`, `fairlane-event`, `fairlane-id` and `fairlane-tenant`.

- The event is stored in the same transaction as the end of the job. There is no event without an end,
  and no end without its event.
- An event is sent until the broker has confirmed it. In rare cases it arrives twice, with the same `id`.
  Receivers pass over an `id` that they have seen.
- Events of one tenant with the same ordering key go out in the order in which their jobs ended.
- An event that the broker refuses, or does not confirm in 20 tries, is set aside, and those behind it go
  on. An outage does not count as a try.

```sh
fairlane events list --all-tenants --state set_aside
fairlane events send-again EVENT_ID --tenant acme
```

[Cleaning up](operations.md#clean-up) deletes sent events after 7 days, and refused messages and events
that were set aside after 30 days. It never deletes an event that still waits.

Turn on `publish` only when every worker runs a release that knows it. An older worker ends such a job
without an event.

## Test your application

Put messages into a `MemoryBroker` and look at its `events`, as in the first example. Set
`broker.reachable = False` to see what your application does while the broker is down.
