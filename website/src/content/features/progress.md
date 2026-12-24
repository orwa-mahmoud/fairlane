---
order: 2.5
topic: operation
label: Job progress
title: "Show the progress of a background job"
description: "Report a percent and a short text from a running Python job, and show it in your app, on the command line or on the admin page. Works in threads too."
answer: "Call context.progress(percent, text) in the job as often as you like. The worker saves the newest value at most once a second, and client.get returns it as job.progress."
---

## Report it

```python
@jobs.job("read-document", Document)
async def read_document(context: JobContext, document: Document) -> None:
    for number, page in enumerate(document.pages, start=1):
        await read_page(page)
        context.progress(100 * number / len(document.pages), f"Reading page {number}")
```

Give a percent from 0 to 100, a text of at most 200 characters, or both. Any other value raises an error in the handler. When nobody knows how much work there is, give only the text:

```python
context.progress(text="Reading the mailbox")
```

It is a plain call without `await`, so it also works in a thread and in a [compute job](/guides/cpu-bound-jobs/).

## Read it

```python
job = await client.get(job_id, tenant="acme")
if job and job.progress:
    print(job.progress.percent, job.progress.text)
```

`fairlane show JOB_ID` prints it, and the [admin page](/features/admin-page/) draws a bar. To show it to the user who started the job, put
the page [into your own app](/features/my-jobs/).

A [complete program](/docs/examples/#progress) starts a job and prints how far it is.

## What does it cost?

The handler only leaves the newest value with its worker. Once a second the worker saves the values of all its running jobs in one short
write. A job that calls it 10,000 times a second causes no more writes than one that calls it once.

## What happens when something fails?

- **The job is tried again:** the new attempt starts without progress.
- **The worker is lost:** the last saved value stays until another worker takes the job.
- **The progress cannot be saved:** the worker logs it and tries again a second later. The job goes on.
- **The job ends:** its last value is saved together with the result, so nothing it reported in the last second is lost.

## Keep private data out of it

The text is written for a screen. Everyone who may see the job can read it, also people who may not see its payload.
