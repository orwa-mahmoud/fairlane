# Apache Kafka

Fairlane needs no broker. Connect Kafka when other systems already write records to topics, or
when they read job events from a topic. The shared rules of envelopes, routes and refused
messages are in [Connecting message brokers](brokers.md). This page is only what Kafka adds.

Install the extra: `pip install 'fairlane[kafka]'`. A worker that never names Kafka does not
need it.

## Connect

```python
from fairlane.brokers import Kafka, KafkaSubscription, KafkaTopic

cluster = Kafka(servers=["kafka-1:9092", "kafka-2:9092"])
orders = KafkaSubscription(cluster=cluster, topics=["orders"], group="fairlane")
events = KafkaTopic(cluster=cluster, name="jobs")
```

`tls=True` encrypts and checks certificates as Python does. Give an `SSLContext` for a
certificate authority or a client certificate of your own. When the cluster asks for a user,
set `user` and `password`. The default mechanism is `SCRAM-SHA-512`. `PLAIN` and
`SCRAM-SHA-256` also work.

The topics have to exist. Fairlane does not create them.

## Try it

[examples/kafka.py](../examples/kafka.py) turns a paid order into a job and publishes how it
ended. Create the two topics, send an order, run the example, then read the event. These
commands are Kafka's own programs. Run them from the Kafka installation directory.

```sh
bin/kafka-topics.sh --create --topic orders --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic jobs --bootstrap-server localhost:9092
printf '%s\n' '{"fairlane": 1, "source": "shop", "id": "4711", "event": "order.paid", "schema": 1, "tenant": "acme", "data": {"number": 4711}}' | bin/kafka-console-producer.sh --topic orders --bootstrap-server localhost:9092
export KAFKA_SERVERS=localhost:9092
python examples/kafka.py
bin/kafka-console-consumer.sh --topic jobs --from-beginning --bootstrap-server localhost:9092 --max-messages 1 --timeout-ms 30000
```

## The smallest rights

Give the intake user:

- `READ` and `DESCRIBE` on each topic it reads
- `READ` and `DESCRIBE` on its consumer group

Give the publisher:

- `WRITE` and `DESCRIBE` on the topic it writes
- `IDEMPOTENT_WRITE` on the cluster, because the producer asks Kafka to keep a retried record
  from being stored twice in one producer session

Do not give `CREATE`. Fairlane never makes a topic.

## Messages in

A record becomes a delivery whose place is `topic/partition/offset`. Records with a key keep
order as `topic` and that key. A record without a key has no order. The job identity is still
the envelope `source` and `id`. A replay at a new offset finds the original job.

Bridges with the same `group` share the partitions of the topics. A partition is read by one
member of the group at a time. More bridges than partitions leave some of them idle.

Offsets commit only after the database has the job or the refusal, and only through the
contiguous confirmed range of each partition. A later offset never skips an earlier one that
is still held.

A record with no value is refused. The next record on that partition still becomes a job.

### When more arrives than the workers can do

An intake takes no records while the database already has `most_waiting_jobs` jobs waiting to
start. See [Connecting message brokers](brokers.md#when-more-arrives-than-the-workers-can-do).
The rest stays on the topic. The consumer stays in its group.

Lag of each partition is Kafka's own number: the end offset minus the committed offset of the
group. Read it with:

```sh
bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group fairlane
```

`LAG` is that difference. Fairlane adds no metric of its own for it.

`max_poll_interval_ms` is four weeks. A full intake can take no records for that long and still
keep its partitions. Kafka notices a process that has died by its missing heartbeats, long
before that.

### After a long outage

Keep records on the topic longer than the longest outage you plan for. Kafka's default
`retention.ms` is 7 days. If retention deletes records before they are stored, reading
continues at the earliest record left and the bridge logs one warning. Those records are gone.

Catch-up is bounded by `most_waiting_jobs` and by how fast workers finish jobs. Lag falls as
offsets commit. Do not raise the fetch sizes to catch up faster unless the process has memory
for it: each fetch can already hold 50 MiB.

## Events out

Each event is one record. The key is the ordering key of the event, so events that belong in
order go to the same partition. The body is the envelope. The headers carry the event id and
the correlation id. Kafka must acknowledge the write on every in-sync replica.

Kafka and the job database do not commit together. An event may arrive twice with the same
id. Receivers pass over an id they have seen.

While Kafka is away, events wait in the database. Jobs run on.

## Replay

A new group with no committed offset starts at the earliest record still on the topic. To read
the same group again, stop its bridges and set the offsets back, for example:

```sh
bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --group fairlane --topic orders --reset-offsets --to-earliest --execute
```

The records come again. A record whose job is already stored finds that job. Count the records
still on the topic, the jobs, and the refused messages: they fit together, and no job is
created twice.

How far back a replay goes is how long the topic keeps records, and how long Fairlane keeps
the idempotency key. Cleaning up deletes such a key 30 days after the job was submitted. See
[Clean up](operations.md#clean-up).

## Refused messages

A malformed record, a tenant the route does not allow, or a reused id with other content is
kept as a refused message and does not stop the records behind it. List and repair them as
[Connecting message brokers](brokers.md#messages-that-do-not-become-a-job) describes.

## Outage and recovery

When Kafka cannot be reached, the bridge logs the failure, waits, and connects again. Jobs
already stored do not depend on Kafka.

If the group coordinator is lost, the consumer leaves the group and joins again when the
coordinator is back. Records that were not committed come again. Nothing is skipped.

After a rebalance, a partition starts from its committed offset. A late confirmation for a
partition that has gone is passed over.

## Settings that matter

| Setting | Value | Why |
| --- | --- | --- |
| `most_waiting_jobs` | 10,000 unless you set another | The intake stops taking records at this many waiting jobs |
| Fetch from the cluster | 50 MiB | aiokafka's default `fetch_max_bytes` |
| Fetch from one partition | 1 MiB | aiokafka's default `max_partition_fetch_bytes` |
| Pause without leaving the group | four weeks | `max_poll_interval_ms` of the intake |
| Producer acknowledgement | every in-sync replica | A confirmed event is on those replicas |
| Topic retention | longer than the longest outage | A deleted record cannot become a job |
