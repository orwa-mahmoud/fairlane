---
order: 2
topic: operation
label: Job history
title: "Job history: who did what, and when"
description: "Every attempt that ended and every retry, cancellation and decision of a person is stored with its time, its actor and a reason, in your own database."
answer: "Run fairlane show with the job's id. It lists each ended attempt and each action of a person, with the time, the worker or the person, and the reason."
---

## Read it

```sh
fairlane show JOB_ID --tenant acme
```

After the state of the job comes its history:

```text
at                                event      attempt  actor     note
2026-12-22T18:02:09.662464+00:00  uncertain  1        worker-1  Outcome unknown during step 'send'. ConnectionResetError
2026-12-22T18:02:09.819214+00:00  resolved   1        orla      continue: found in the sent folder
2026-12-22T18:02:09.824924+00:00  succeeded  2        worker-1  -
```

The same from Python:

```python
for entry in await client.history(job_id, tenant="acme"):
    print(entry.at, entry.event, entry.actor, entry.note)
```

## What is recorded

- **Attempts:** succeeded, retrying, failed, uncertain, cancelled, handed back at shutdown, or taken from a worker that went silent.
- **People:** a request to cancel, a retry, and the answer to an uncertain job. Each needs an `actor` and may have a `reason`.

## Two people, one job

`show` also prints the job's `generation`. An action carries it back:

```sh
fairlane retry JOB_ID --tenant acme --generation 3 --actor orla --reason "server repaired"
```

If a colleague was faster, the job has changed and the command is refused. Nobody retries a job twice by accident.

## What stays private

Payloads and results appear only with `--content`. Of an exception only its type is stored, because its text may hold private data. The
text of a `JobFailedError` is stored as you wrote it. With `FAIRLANE_KEEP_ERROR_MESSAGES=true` the worker keeps the message of every
failed attempt. The page shows it to those who may see the job's data, and `show` with `--content`.

History is kept until you [clean up](/features/retention/), which removes entries older than 30 days unless you say otherwise.
