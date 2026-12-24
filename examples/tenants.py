"""Let a second tenant pass a backlog of 100 jobs, on a worker with room for four.

python examples/tenants.py tenants.sqlite3
"""

import asyncio
import sys
import time
from dataclasses import dataclass

from fairlane import (
    Client,
    JobContext,
    JobRegistry,
    JobState,
    Settings,
    Worker,
)

jobs = JobRegistry()


@dataclass
class Export:
    number: int


@jobs.job("export", Export, cpu_millicores=250, memory_mib=256)
async def export(context: JobContext, data: Export) -> None:
    await asyncio.sleep(0.05)


async def main(path: str = "tenants.sqlite3") -> None:
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        for number in range(100):
            last = await client.enqueue(export, Export(number), tenant="acme")

        worker = Worker(client, jobs, settings=Settings(cpu_millicores=1000, memory_mib=1024))
        running = asyncio.create_task(worker.run())

        asked = time.monotonic()
        only = await client.enqueue(export, Export(1), tenant="globex")
        await client.wait(only.job_id, tenant="globex")
        print(f"globex: 1 job finished after {time.monotonic() - asked:.2f} s")
        waiting = await client.jobs(tenant="acme", states=[JobState.WAITING], limit=100)
        print(f"acme: {len(waiting)} of 100 jobs still wait")

        await client.wait(last.job_id, tenant="acme")
        print(f"acme: the last job finished after {time.monotonic() - asked:.2f} s")
        worker.stop()
        await running


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
