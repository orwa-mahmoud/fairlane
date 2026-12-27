# RabbitMQ

Fairlane needs no broker. Connect RabbitMQ when other systems already send messages through it.
[Connecting message brokers](brokers.md) explains envelopes, routes, refused messages and events.
This page is only what is special about RabbitMQ.

## Install

```sh
pip install 'fairlane[rabbitmq]'
```

`import fairlane` works without that extra. A bridge that is given a `RabbitQueue` or a
`RabbitExchange` then says to install `fairlane[rabbitmq]`.

## Connect

```python
from fairlane.brokers import RabbitBinding, RabbitExchange, RabbitMQ, RabbitQueue

server = RabbitMQ(url="amqps://user:password@host/vhost")
queue = RabbitQueue(
    server=server,
    name="orders",
    create=RabbitBinding(exchange="shop", routing_keys=["order.paid"]),
)
exchange = RabbitExchange(server=server, name="fairlane", create=True)
```

Use `amqps` outside a trusted network. The default port is 5671. Write `%40` for an `@` in the
password, and `%2F` for a `/`. For a certificate authority or a client certificate of your own,
give `RabbitMQ.tls` an `ssl.SSLContext`.

Do not use the default `guest` user from another host. RabbitMQ refuses that.

## Try it

[examples/rabbitmq.py](../examples/rabbitmq.py) turns a paid order into a job and publishes how it
ended. The example makes the intake queue and the exchange for events. Bind a queue for those
events, send an order, run the example, then read the event. These commands are `rabbitmqadmin`
of the management plugin. Inside a RabbitMQ container, run them there.

```sh
rabbitmqadmin exchanges declare --name orders --type topic --durable true
rabbitmqadmin queues declare --name orders --type classic --durable true
rabbitmqadmin bindings declare --source orders --destination-type queue --destination orders --routing-key order.paid
rabbitmqadmin exchanges declare --name fairlane --type topic --durable true
rabbitmqadmin queues declare --name fairlane-events --type classic --durable true
rabbitmqadmin bindings declare --source fairlane --destination-type queue --destination fairlane-events --routing-key '#'
rabbitmqadmin publish message --exchange orders --routing-key order.paid --payload '{"fairlane": 1, "source": "shop", "id": "4711", "event": "order.paid", "schema": 1, "tenant": "acme", "data": {"number": 4711}}'
export RABBITMQ_URL=amqp://user:password@localhost/
python examples/rabbitmq.py
rabbitmqadmin get messages --queue fairlane-events
```

## Rights

RabbitMQ checks `configure`, `write` and `read` on each queue and exchange. Each right is a
regular expression on the names.

| What Fairlane does | Without `create` | With `create` |
| --- | --- | --- |
| Take messages from a queue | `read` on the queue. A look that the queue exists needs at least one right on it | `configure` on the queue and the exchange, `write` on the queue and `read` on the exchange to bind, and `read` on the queue to take messages |
| Send events to an exchange | `write` on the exchange. A look that the exchange exists needs at least one right on it | `configure` and `write` on the exchange |

Give each direction its own user when you can. Bind a queue for each event name, or `#` for all of
them. Without a binding the event is set aside.

## Messages in

`RabbitQueue` reads a durable queue. Without `create`, the queue has to exist. If it does not,
the bridge logs an error that names the queue, waits, and takes messages once the queue is there.

With `create`, Fairlane makes a durable classic queue, a durable topic exchange, and one binding
for each routing key. Classic queues keep a message however often it is given back. A quorum queue
drops or dead-letters a message after 20 failed deliveries by default, and a lost connection counts
as one, so a database outage could throw work away.

A message stays on the queue until the database has the job or the refusal. Prefetch never exceeds
the room the bridge asked for, at most 100. After a cancel, after trouble and on close, RabbitMQ
puts every unacknowledged message back.

Every message of one queue is stored in the order it arrived. Messages of different keys on the
same queue wait for each other. Give each kind of message that must not wait a queue of its own.

## Events out

`RabbitExchange` publishes to a topic exchange. The routing key is the name of the event, such as
`invoice.succeeded`. The AMQP message id is the event id, so a receiver can drop a repeat. The
message is persistent JSON.

RabbitMQ must confirm the publish. A message that no queue takes is set aside. Bind a queue, then
send the event again. A body larger than `max_message_size` is set aside the same way. The default
is 16 MiB. A full queue that rejects publishes leaves the event waiting and counts a try.

A blocked broker does not confirm. Fairlane waits 20 seconds for the confirm, then tries the
events again. After the first failure it waits between a quarter of a second and half a second,
and longer after each further failure, up to 30 seconds.

## When RabbitMQ is away

Jobs that applications submit directly still run. Messages wait on the queue. Events wait in the
database and go out when RabbitMQ is back, in the order of each job.

## Replay

Once Fairlane has confirmed a message, RabbitMQ forgets it. There is no replay from the queue.

A producer that sends the same envelope `id` again finds the first job, as long as the idempotency
key is still stored. [Clean up](operations.md#clean-up) deletes such a key 30 days after the job
was submitted, unless you keep keys longer.

An event that was sent can be sent again with `fairlane events send-again`. It keeps its id.

## Messages that do not become a job

Fairlane stores the refusal, then tells RabbitMQ it may forget the message. The next message still
goes through. Look at refused messages as [Connecting message brokers](brokers.md#messages-that-do-not-become-a-job)
says.

A dead-letter exchange on the intake queue does not receive those messages, because Fairlane
acknowledges them. Give a message back only when it could not be stored; that puts it on the queue
again. A dead-letter exchange still helps for messages that expire or that a length limit drops.

## Settings that matter

| Setting | Default | Why it matters |
| --- | --- | --- |
| `create` | off | Off, Fairlane changes nothing on the server |
| `most_waiting_jobs` | 10,000 | The intake takes no more while this many jobs wait |
| `max_message_size` on the server | 16 MiB | A larger event is set aside |
| `FAIRLANE_MAX_PAYLOAD_BYTES` | 64 KiB | A larger message is refused as `too_large` |
