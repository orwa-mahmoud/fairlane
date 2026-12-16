"""Submit a job, run it and read its result back from the database.

Run it twice with the same file: the second run finds the first run's job.

    python quickstart.py jobs.sqlite3
"""

import asyncio
import sys
from dataclasses import dataclass

from fairlane import Client, JobContext, JobRegistry, Worker

jobs = JobRegistry()


@dataclass
class Greeting:
    name: str


@jobs.job("greet", Greeting)
async def greet(context: JobContext, payload: Greeting) -> str:
    await asyncio.sleep(0.1)  # Stands in for a call to another service.
    return f"Hello, {payload.name}! (attempt {context.attempt})"


async def main(path: str) -> None:
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        submitted = await client.enqueue(
            greet, Greeting("Ada"), tenant="acme", idempotency_key="greet-ada"
        )
        print("replayed" if submitted.replayed else "submitted", submitted.job_id)

        worker = Worker(client, jobs)
        running = asyncio.create_task(worker.run())
        job = await client.wait(submitted.job_id, tenant="acme", timeout_seconds=10)
        worker.stop()
        await running

        if job.outcome.result is not None:
            print(job.state, greet.results.decode(job.outcome.result))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
