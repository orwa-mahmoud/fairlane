---
order: 6
topic: operation
label: Graceful shutdown
title: "Graceful shutdown of a Python worker on SIGTERM"
description: "Deploy without killing jobs. What a Fairlane worker does on SIGTERM, how to set the grace period in Docker and Kubernetes, and what happens after it."
answer: "On SIGTERM the worker takes no new jobs and lets running ones finish for up to 30 seconds. Give the container a longer grace period than that, and no job is cut off."
---

## What the worker does

1. On SIGTERM or Ctrl-C it stops taking jobs.
2. Running jobs have up to `FAIRLANE_DRAIN_SECONDS` to finish, 30 by default.
3. Jobs that are still running are given back. That does not use up an attempt, and another worker can start them at once.

A second signal skips the wait.

## Docker

```sh
docker run --stop-timeout 45 my-app fairlane worker app:jobs
```

Docker waits 10 seconds by default and then kills the process, which is shorter than the worker's own wait. Start the worker directly,
as above, or with `exec` in a script. A shell in between does not pass the signal on.

## Kubernetes

```yaml
spec:
  terminationGracePeriodSeconds: 45
  containers:
    - name: worker
      image: my-app
      args: ["fairlane", "worker", "app:jobs"]
      env:
        - name: FAIRLANE_DRAIN_SECONDS
          value: "30"
```

The grace period has to be longer than the drain time, because the worker still has to hand back what is left.

## Jobs that take longer than any deployment

Do not raise the grace period to an hour. Split the work into steps, whose results are kept, or let one job submit the next. An
interrupted job then loses minutes and not hours.

If the process is killed anyway, [its jobs are recovered](/features/crash-recovery/) when their leases end.

## On Windows

Windows has no SIGTERM. Send Ctrl-Break to the worker's process group instead.
