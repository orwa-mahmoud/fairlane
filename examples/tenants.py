"""Let a second tenant pass a backlog of 100 jobs, on a worker with four slots.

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
    Resources,
    Worker,
    WorkerBudget,
    WorkerRole,
)

jobs = JobRegistry()


@dataclass
class Export:
    number: int


@jobs.job("export", Export)
async def export(context: JobContext, data: Export) -> None:
    await asyncio.sleep(0.05)


async def main(path: str) -> None:
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        for number in range(100):
            last = await client.enqueue(export, Export(number), tenant="acme")

        four_slots = Resources(cpu_millicores=1000, memory_mib=1024, tasks=4)
        worker = Worker(client, jobs, role=WorkerRole.shared(WorkerBudget(limit=four_slots)))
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
    asyncio.run(main(sys.argv[1]))
