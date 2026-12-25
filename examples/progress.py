"""Show how far a running job is.

python examples/progress.py progress.sqlite3
"""

import asyncio
import sys
from dataclasses import dataclass

from fairlane import Client, JobContext, JobRegistry, Worker

jobs = JobRegistry()


@dataclass
class Document:
    pages: int


@jobs.job("read-document", Document)
async def read_document(context: JobContext, document: Document) -> str:
    for number in range(1, document.pages + 1):
        await asyncio.sleep(0.25)  # The time that one page needs.
        context.progress(100 * number / document.pages, f"Read page {number}")
    return f"Read {document.pages} pages"


async def main(path: str = "progress.sqlite3") -> None:
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        running = asyncio.create_task(worker.run())

        submitted = await client.enqueue(read_document, Document(pages=12))
        finished = asyncio.create_task(client.wait(submitted.job_id))
        shown = None
        while not finished.done():
            await asyncio.sleep(0.2)
            job = await client.get(submitted.job_id)
            if job and job.progress and job.progress != shown:
                shown = job.progress
                print(f"{shown.percent:.0f}% {shown.text}")

        print(f"{finished.result().state}: {finished.result().outcome.result}")
        worker.stop()
        await running


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
