# Amazon SQS

Fairlane takes messages from one standard or FIFO queue and publishes job events to another.
[Connecting message brokers](brokers.md) explains envelopes, routes, refused messages and events.
This page is only what is special about SQS.

Install the extra: `pip install 'fairlane[sqs]'`. The queues must already exist. Fairlane does
not create them.

## Connect

```python
from fairlane.brokers import Sqs, SqsQueue

service = Sqs(region="eu-west-1")
orders = SqsQueue(service=service, url="https://sqs.eu-west-1.amazonaws.com/123456789012/orders")
events = SqsQueue(service=service, url="https://sqs.eu-west-1.amazonaws.com/123456789012/events.fifo")
```

`region` is required. `endpoint` is for a private URL or a simulator. Leave it unset for Amazon
SQS, which is reached over HTTPS. A FIFO queue URL ends in `.fifo`. The same settings type takes
messages from a queue and sends events to a queue.

Credentials are found as the AWS tools find them: in the environment (`AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` when the keys are temporary), in the shared AWS
files, or from the role of the machine.

## Try it

[examples/sqs.py](../examples/sqs.py) turns a paid order into a job and publishes how it ended. Create
two queues, send an order and run it:

```sh
export AWS_REGION=eu-west-1
export ORDERS_URL=$(aws sqs create-queue --queue-name orders --query QueueUrl --output text)
export JOBS_URL=$(aws sqs create-queue --queue-name jobs --query QueueUrl --output text)
aws sqs send-message --queue-url $ORDERS_URL --message-body '{"fairlane": 1, "source": "shop", "id": "4711", "event": "order.paid", "schema": 1, "tenant": "acme", "data": {"number": 4711}}'
python examples/sqs.py
aws sqs receive-message --queue-url $JOBS_URL
```

Without an AWS account, run a simulator first. Any credentials do:

```sh
docker run --detach --rm --publish 9324:9324 softwaremill/elasticmq-native
export AWS_ENDPOINT_URL=http://localhost:9324 AWS_ACCESS_KEY_ID=any AWS_SECRET_ACCESS_KEY=any
```

## Rights

Give each direction only the queue it uses. `SendMessageBatch` needs the same right as
`SendMessage`. `DeleteMessageBatch` and `ChangeMessageVisibilityBatch` need the same rights as
`DeleteMessage` and `ChangeMessageVisibility`.

Messages in:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:ChangeMessageVisibility"
      ],
      "Resource": "arn:aws:sqs:eu-west-1:123456789012:orders"
    }
  ]
}
```

Events out:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "sqs:SendMessage",
      "Resource": "arn:aws:sqs:eu-west-1:123456789012:events.fifo"
    }
  ]
}
```

A queue with server-side encryption needs KMS as well. The sender needs `kms:Decrypt` and
`kms:GenerateDataKey` on the key. The receiver needs `kms:Decrypt`. Name the full key ARN.

A dead-letter redrive is an operator action, not a right of the bridge. It needs
`sqs:StartMessageMoveTask`, `sqs:ReceiveMessage`, `sqs:DeleteMessage` and `sqs:GetQueueAttributes`
on the dead-letter queue, and `sqs:SendMessage` on the destination.

## Messages in

Each receive asks for at most 10 messages and may wait 20 seconds. After a receive that fills the
room, the next receive does not wait.

A received message is hidden from other consumers for 30 seconds. While Fairlane still holds it,
that time starts again every 10 seconds. After a crash the message comes again within 30 seconds.

The message is deleted only after the job, or the refusal, is stored. If the process ends before
the delete, SQS delivers the message again. Standard queues can also deliver a message twice.
The inbox keeps one job: the idempotency key is `source/id` of the envelope.

On a FIFO queue, `MessageGroupId` is the order in which Fairlane stores messages of that group.
The job's `ordering_key` still comes from the envelope. One group that is in hand does not stop
another group.

Give a message back by setting its visibility to 0. Closing tries to do that for every message
still in hand, for at most 5 seconds.

## Events out

Events wait in the database until SQS takes them. Sends go in batches of at most 10 messages and
at most 1 MiB. The size counts the body and the attributes.

On a FIFO queue the group is a digest of the tenant and the ordering key, or of the job id when
the job has no ordering key. The deduplication id is the event id. A standard queue is sent
without a group.

An event larger than 1 MiB, or one that holds a character SQS does not take, is set aside. The
others still go. A queue can have a lower `MaximumMessageSize` than 1 MiB. SQS then refuses the
whole request. Fairlane sends those events one by one, and sets aside one that is refused alone.

## Requests

Each receive, delete and send is a request. An idle bridge that takes messages makes one long
poll each 20 seconds. Empty polls still count. A finished job that is published is one more send
when it travels alone, or a share of a batch when several go together. Each 64 KB of a payload
counts as another request.

## Size

One message, counting the body and the attributes, is at most 1 MiB. Keep payloads smaller than
that, or send a reference to the data.

## Dead-letter queues

A dead-letter queue of the team holds messages that a consumer received too many times without
deleting them. Set `maxReceiveCount` high enough that a slow store does not send a good message
there. Redrive moves those messages back. A message that comes back still makes one job, because a
repeated envelope keeps its id.

That list is not Fairlane's list of refused messages. A message that cannot become a job is stored
in the database, and SQS may forget it. Look at it with `fairlane messages list`. An event that
SQS will never take, or that 20 reachable tries did not confirm, is set aside in the events list.

Do not use a dead-letter queue with a FIFO queue when the order of messages must hold. AWS says
that a dead-letter queue can break that order.

Retention is 4 days by default, and at most 14 days. Keep refused messages and set-aside events
at least that long if you may need them after the SQS copies are gone.

## When SQS is away

Jobs that are already in the database run on. New messages stay on the queue. Events wait in the
database and go out when SQS answers again, in the order of each ordering key.

## What the tests cover

Fairlane's tests run against ElasticMQ, a simulator of SQS, and never against Amazon SQS itself. They
cover messages, order, repeats, outages and dead-letter queues. The rights above, encrypted queues, and
the quotas and prices of an AWS account come from the documentation of AWS and are not tested.
