---
order: 4
topic: operation
label: Wake-ups
title: "Start jobs at once, with or without Redis"
description: "PostgreSQL wakes workers on commit. On MySQL, SQL Server and SQLite they poll once a second, or wake at once through optional Redis that may fail."
answer: "On PostgreSQL workers are woken by the database. On the other databases they look once a second, and optional Redis removes that wait. No job is ever kept in Redis."
---

## How a worker hears of a job

| The job comes from | PostgreSQL | MySQL, SQL Server and SQLite |
| --- | --- | --- |
| The worker's own process | At once | At once |
| Another process | At once | At the next poll, or at once with Redis |

An idle worker looks at the queue every second. `FAIRLANE_POLL_SECONDS` changes that. The
[measurements](/docs/performance/) show the start times with and without Redis.

## Add Redis

```python
client = Client.connect(url, redis_url="redis://localhost")
```

Set `FAIRLANE_REDIS_URL` for the command line. Processes that share a queue need the same `redis_namespace`.

## Redis may fail

A message says "look now" and holds no job data. If it is lost, the next poll finds the job. If it comes twice, the second one finds
nothing new. While Redis is down, submissions go on, workers poll, and the metric `fairlane_wakeups_degraded` is 1. Nothing has to be
repaired afterwards.

## After your own transaction

Fairlane cannot see your commit. If you passed it [your own connection](/features/transactional-enqueue/), tell the workers afterwards:

```python
client.wake()
```

PostgreSQL needs no call, because it delivers the notification with the commit.
