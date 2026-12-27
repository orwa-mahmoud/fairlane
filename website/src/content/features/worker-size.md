---
order: 4
topic: operation
label: Size of a worker
title: "How many background workers do you need?"
description: "One command reads what your jobs really did in the last hour and suggests how many should run at once, or how much CPU and memory the workers need."
answer: "Run fairlane capacity. It measures how often each kind of job comes and how long it runs, names what holds the queue back, and suggests a size. It changes nothing."
---

## Ask the queue

```sh
fairlane capacity
```

The report has four parts:

1. What each kind of job did: attempts a minute, how long they ran and how long they waited.
2. How full each worker is, with its database connections.
3. What limits the queue now, such as `Workers are full. export waits.`
4. A size for all workers together, as a number of jobs and as CPU and memory.

[The guide](/docs/operations/#choose-the-size-of-a-worker) shows a whole report and explains each part.

## How the size is found

A kind that comes twice a second and runs for three seconds keeps six places busy. The report adds this up for all kinds and leaves 20% free
on top. It uses the average time and not the typical one, because a few slow jobs take places too.

It says so when it does not know. A kind with fewer than 20 attempts gets a range and no typical time. The CPU of an async job is not
measured, because all of them share the process of the worker.

## Try a size before you deploy it

```sh
fairlane capacity --jobs-at-once 8
fairlane capacity --cpu-millicores 2000 --memory-mib 4096
```

You see what the workers would look like with that size. If one of your jobs could never start in it, the command refuses the size and names
the job.

## Ask on another computer

```sh
fairlane capacity --record demand.json
fairlane capacity --replay demand.json --jobs-at-once 8
```

The file holds sums and no tenant, job id or payload. The second command needs no database.
