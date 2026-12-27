---
order: 7
topic: safety
label: Message brokers
title: "RabbitMQ, Kafka, SQS and NATS with Python jobs"
description: "Turn messages from RabbitMQ, Kafka, Amazon SQS or NATS JetStream into background jobs, and tell other systems how each job ended. A broker stays optional."
answer: "Run a Bridge. It stores each message as a job before the broker may forget it, and sends an event when a job has ended. Without a broker, Fairlane works as before."
---

## When you want one

Fairlane needs no broker: your application puts jobs into its database. Connect one when other systems already speak through it.

| Broker | Install |
| --- | --- |
| [RabbitMQ](/docs/rabbitmq/) | `fairlane[rabbitmq]` |
| [Apache Kafka](/docs/kafka/) | `fairlane[kafka]` |
| [Amazon SQS](/docs/sqs/) | `fairlane[sqs]` |
| [NATS JetStream](/docs/nats/) | `fairlane[nats]` |

## Messages become jobs

```python
from fairlane import Bridge, Intake, Route
from fairlane.brokers import RabbitMQ, RabbitQueue

server = RabbitMQ(url=os.environ["RABBITMQ_URL"])

bridge = Bridge(
    intakes=[
        Intake(
            name="orders",
            queue=RabbitQueue(server=server, name="orders"),
            routes=[Route(source="shop", event="order.paid", job=invoice, tenants=["acme"])],
        )
    ]
)
```

```sh
fairlane bridge app:bridge
```

- **A repeated message finds its job.** The id of the message is the [idempotency key](/features/idempotency-keys/) of the job.
- **A route says who may send what.** It names the source, the event and the tenants the source may speak for.
- **A bad message stops nothing.** It is stored with the reason. You look at it, correct the cause and let it be tried again.
- **A full queue slows the intake.** While too many jobs wait, messages stay at the broker.

## Others hear how a job ended

```python
@jobs.job("export", Export, publish=Publish.OUTCOME)
```

The event is stored in the same transaction as the end of the job, so neither exists without the other. It is sent until the broker has confirmed it. It can
arrive twice, always with the same id. The pattern has a name: [transactional outbox](/guides/transactional-outbox/).

## When the broker is down

Jobs run on. Events wait in the database and go out when it is back. Messages wait at the broker.

[The guide](/docs/brokers/) has a complete program that runs without a server, and explains routes, refused messages and events.
