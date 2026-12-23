---
order: 4
topic: reliability
label: Avoid duplicate effects
title: Stop a retried job from sending an email twice
description: A worker can die after it sent an email and before it recorded that. Use a stable idempotency key, or mark the step so it is never repeated blindly.
answer: If the other service accepts an idempotency key, send context.operation_key(). If it does not, wrap the action in a step with repeatable=False, and a person decides about interrupted ones.
---

## The problem

A worker sends an email and dies before it can record that. The queue sees an unfinished job and runs it
again. From the outside nobody can tell whether the first email left, so a queue that always retries will
sometimes send two, and one that never retries will sometimes send none.

## When the change is in your own database

Make the change and end the job in one transaction:

```python
await context.finish(mark_paid, invoice.id)
```

Either both are stored or neither is. The page about
[changes that are made once](/features/finish-with-your-data/) has the details.

## When the service accepts a key

Payment providers and many other services ignore a repeated request that carries the same key. Fairlane
gives you one that stays the same in every attempt of the job:

```python
await payments.charge(amount, idempotency_key=context.operation_key("charge"))
```

## When it does not

Make the action a step that must not repeat:

```python
await context.step("send", lambda: mail.send(message), repeatable=False)
```

The step is recorded before it acts. If anything interrupts it, the job becomes `uncertain` and is not run
again until someone resolves it.

When you know that nothing happened, for example because the connection was refused, raise
`EffectNotAppliedError`. The job is then retried as usual.

The [page about uncertain jobs](/features/uncertain-jobs/#say-what-happened) shows the commands and the four possible answers.

## Submitting twice is a different problem

A web request that is sent twice would queue two jobs. An `idempotency_key` on `client.enqueue()` prevents
that: the same tenant, kind and key return the original job.

## Try it

The [complete program](/docs/examples/#recovery) loses the answer to a letter it sent, resolves the job and
prints that one letter was sent.
