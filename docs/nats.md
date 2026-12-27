# NATS JetStream

Fairlane takes messages from a durable pull consumer and publishes job events to subjects that a
stream covers. [Connecting message brokers](brokers.md) explains envelopes, routes, refused messages
and events. This page is only what is special about NATS.

Install the extra: `pip install 'fairlane[nats]'`. JetStream must be enabled on the server
(`nats-server -js`). Fairlane does not create a stream.


## Connect

```python
from fairlane.brokers import JetStreamConsumer, JetStreamSubject, Nats

server = Nats(servers=["tls://nats-1:4222", "tls://nats-2:4222"])
```

Use `tls://` outside a trusted network. For a certificate authority of your own, pass an
`SSLContext` as `tls`. A user and password, a token, or a `.creds` file signs in. Reading a
credentials file needs one more package: `pip install 'nats-py[nkeys]'`. Fairlane does not install
it.

The connection does not reconnect by itself. After an outage the next call opens a new one.

## Streams and a consumer

A stream for messages in, and a durable pull consumer with explicit acknowledgement:

```sh
nats stream add orders --subjects "orders.>" --storage file --retention limits --max-age 7d --defaults
nats consumer add orders fairlane --pull --ack explicit --deliver all --filter "orders.>" --defaults
```

A stream for events out. Cover every subject the prefix can publish:

```sh
nats stream add jobs --subjects "jobs.>" --storage file --retention limits --max-age 7d --defaults
```

```python
Intake(
    name="orders",
    queue=JetStreamConsumer(
        server=server,
        stream="orders",
        name="fairlane",
        create_for=["orders.>"],
    ),
    routes=[...],
)
publish_to = JetStreamSubject(server=server, prefix="jobs")
```

The stream always has to exist. Without `create_for`, the consumer has to exist too. With
`create_for`, Fairlane makes a missing consumer: durable, pull, explicit acknowledgement, from the
first message of the stream, acknowledgement wait 30 seconds, at most 200 unacknowledged messages,
and no limit on delivery tries. A consumer that already exists is used as it is. A push consumer, or
one without explicit acknowledgement, stops the bridge.

Each event goes to `<prefix>.<event name>`, such as `jobs.invoice.succeeded`. The name of the event
must be a NATS subject: letters, digits, dots, dashes and underscores, without spaces, `*` or `>`.

## Try it

[examples/jetstream.py](../examples/jetstream.py) turns a paid order into a job and publishes how it ended. With both streams
there, send an order and run it:

```sh
nats publish orders.paid '{"fairlane": 1, "source": "shop", "id": "4711", "event": "order.paid", "schema": 1, "tenant": "acme", "data": {"number": 4711}}'
export NATS_URL=nats://localhost:4222
python examples/jetstream.py
nats stream get jobs 1
```

## Rights

Permissions are subjects. A JetStream publish or API call is a request, so the user also needs
subscribe on `_INBOX.>`.

**Messages in.** Publish:

- `$JS.API.CONSUMER.INFO.orders.fairlane`
- `$JS.API.CONSUMER.MSG.NEXT.orders.fairlane`
- `$JS.ACK.orders.fairlane.>`
- with `create_for=["orders.>"]`: `$JS.API.CONSUMER.CREATE.orders.fairlane.orders.>`
- with more than one subject in `create_for`: `$JS.API.CONSUMER.CREATE.orders.fairlane`

Subscribe: `_INBOX.>`.

**Events out.** Publish: `jobs.>`. Subscribe: `_INBOX.>`.

`$JS.API.>` is wider than these users need. Grant the subjects above.

## Expiry and replay

A stream with Limits retention keeps a message until `max_msgs`, `max_bytes` or `max_age` removes
it, whether or not a consumer has read it. `max_age` is how far back a replay can go. After that
the message is gone at the broker. A job that was already stored stays. Cleaning up keeps an
idempotency key for 30 days by default, so a message that comes again inside that time still finds
its job. See [Clean up](operations.md#clean-up).

The default duplicate window is two minutes. Inside it the server stores one copy of a
`Nats-Msg-Id`. After it a retry is a second copy. Receivers treat the envelope `id` as the identity
of the event.

## Order

The stream stores messages of one subject in the order they arrive. A consumer does not keep that
order once a message is redelivered: while one message waits to come again, later ones are still
handed out, so the repeat can arrive after messages with higher sequence numbers. A lost
acknowledgement, a nak, or Ack Wait running out causes that redelivery. `MaxAckPending` of 1 keeps
strict order and costs throughput. Fairlane stores messages of one subject one after another in the
order it receives them.

## When something is missing

A missing stream, or a missing consumer without `create_for`, is logged by name. The bridge waits
and goes on, so jobs submitted to the database still run and events wait until the stream is there.

While NATS is down, messages stay in the stream and events wait in the database. After the outage
the next call connects again. A message that was not acknowledged comes again.

A message that cannot become a job is kept with the reason, as [Connecting message
brokers](brokers.md#messages-that-do-not-become-a-job) describes.

## Watch

```sh
nats stream info orders
nats consumer info orders fairlane
curl -s http://127.0.0.1:8222/jsz
nats subscribe '$JS.EVENT.ADVISORY.>'
```

`num_pending` on the consumer is how many stored messages it has not taken. Outstanding acks are
messages in flight. `/jsz` needs the monitoring port. Advisories report stream and consumer
problems as they happen.

## Settings that matter

| Setting | Default | Why |
| --- | --- | --- |
| `create_for` | empty | Without it the consumer must already exist |
| acknowledgement wait of a created consumer | 30 seconds | The JetStream default. Progress is sent every third of the consumer's own wait |
| `max_ack_pending` of a created consumer | 200 | Two bridges of 100 messages |
| `max_deliver` of a created consumer | no limit | A long database outage must not drop a message |
| stream `max_age` | none | How long a message can still be replayed |
| stream discard | Discard Old | Discard New refuses a publish when the stream is full. Fairlane tries that event again |
