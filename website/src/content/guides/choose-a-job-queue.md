---
order: 2
topic: choosing
label: "Compare job queues"
title: "How to choose a Python job queue"
description: "Celery, RQ, Dramatiq, arq, Taskiq, Procrastinate, Huey, PgQueuer, DBOS, Hatchet and Fairlane compared by storage, async support and recurring jobs."
answer: "Start with where the jobs should live. If you already run Redis or RabbitMQ, a broker queue fits. If you want jobs in the database, in the same transaction as your data, use a database queue."
---

## At a glance

| Library | Version | Keeps jobs in | Async handlers | Recurring jobs |
| --- | --- | --- | --- | --- |
| [Celery](https://github.com/celery/celery) | 5.7.0 | RabbitMQ, Redis, Amazon SQS and others | Its task guide describes normal functions | A separate scheduler process, celery beat |
| [RQ](https://github.com/rq/rq) | 3.1.0 | Redis or Valkey | Yes, each in an event loop of its own | Built in since 2.5 |
| [Dramatiq](https://github.com/Bogdanp/dramatiq) | 2.2.1 | RabbitMQ or Redis | With its AsyncIO middleware | It recommends APScheduler |
| [arq](https://github.com/python-arq/arq) | 0.28.0 | Redis | Yes | Built in |
| [Taskiq](https://github.com/taskiq-python/taskiq) | 0.13.0 | NATS, Redis, RabbitMQ and others | Yes | With its scheduler |
| [Procrastinate](https://github.com/procrastinate-org/procrastinate) | 3.12.0 | PostgreSQL | Yes | Built in |
| [Huey](https://github.com/coleifer/huey) | 3.5.5 | Redis, PostgreSQL, SQLite or files | Its documentation shows normal functions | Built in |
| [PgQueuer](https://github.com/janbjorge/pgqueuer) | 2.4.0 | PostgreSQL | Yes | Built in |
| [DBOS](https://github.com/dbos-inc/dbos-transact-py) | 3.9.0 | PostgreSQL or SQLite | Yes | Built in |
| [Hatchet](https://github.com/hatchet-dev/hatchet) | SDK 2.1.3 | A server of its own, built on PostgreSQL | Yes | Built in |
| Fairlane | 0.1.0 | PostgreSQL, MySQL, SQL Server or SQLite | Yes | Built in |

Taken from each project's own documentation on 22 December 2026, with the versions that were current on that day. arq describes itself as
being in maintenance only mode.

## Questions that decide it

**Must a job and your data be stored together?** Then the queue has to live in the same database.
Procrastinate, PgQueuer and DBOS can do that on PostgreSQL, and Fairlane on PostgreSQL, MySQL, SQL Server and SQLite. With a broker
you need an outbox table and a process that empties it.

**Do many customers share the queue?** Look at what happens when one of them submits thousands of jobs. Hatchet and DBOS can
divide work by a key that you configure. In Fairlane [tenants take turns](/features/tenant-fairness/) by default.

**Do jobs change things outside, such as payments or emails?** Find out what the queue does when a worker dies in the
middle. Fairlane [stops and asks](/features/uncertain-jobs/) before it repeats a step you marked.

**Do you need the highest throughput?** A broker in memory accepts more jobs a second than a database that stores each one
durably.

**Do you need a long track record?** Celery and RQ have been used for many years. Fairlane is at version 0.1.

## Try it with your own case

The [quickstart](/docs/quickstart/) needs only Python and a file. If you already use another queue, read
[moving from Celery](/guides/move-from-celery/) or [moving from arq](/guides/move-from-arq/).
