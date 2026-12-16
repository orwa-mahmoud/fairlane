"""Keep replies fast while CPU-heavy reports run, and repeat a report every minute.

python examples/reports.py reports.sqlite3
"""

import asyncio
import math
import sys
import time
from dataclasses import dataclass

from fairlane import (
    Client,
    ComputeContext,
    Deployment,
    JobContext,
    JobRegistry,
    Lane,
    Metrics,
    Profile,
    Resources,
    Worker,
    WorkerBudget,
    WorkerRole,
)

jobs = JobRegistry()


@dataclass
class Report:
    size: int


@dataclass
class Question:
    text: str


@jobs.job(
    "report",
    Report,
    profile=Profile.COMPUTE,
    lane=Lane.HEAVY,
    demand=Resources(cpu_millicores=1000, memory_mib=128, tasks=1, processes=1),
)
def build_report(context: ComputeContext, report: Report) -> float:
    """Run in a child process, where it cannot hold up the event loop."""
    return sum(math.sqrt(number) for number in range(report.size))


@jobs.job("reply", Question, lane=Lane.INTERACTIVE)
async def reply(context: JobContext, question: Question) -> str:
    return f"You asked: {question.text}"


async def main(path: str) -> None:
    limit = Resources(cpu_millicores=4000, memory_mib=2048, tasks=20, processes=2)
    role = WorkerRole.shared(WorkerBudget(limit=limit))
    host = Resources(cpu_millicores=4000, memory_mib=4096)
    Deployment(host=host, workers=[(role, 1)]).require_room_for(jobs.demands)

    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        await client.schedule(
            build_report,
            Report(1000),
            name="every-minute",
            tenant="acme",
            rule="* * * * *",
            zone="UTC",
        )
        metrics = Metrics()
        worker = Worker(client, jobs, role=role, observers=[metrics])
        running = asyncio.create_task(worker.run())

        report = await client.enqueue(build_report, Report(20_000_000), tenant="acme")
        await asyncio.sleep(0.3)  # Long enough for the report to keep its process busy.
        asked = time.monotonic()
        question = await client.enqueue(reply, Question("how long?"), tenant="globex")
        await client.wait(question.job_id, tenant="globex")
        print(f"reply after {time.monotonic() - asked:.2f} s, while the report runs")
        done = await client.wait(report.job_id, tenant="acme")
        print("report:", done.state)
        worker.stop()
        await running
        attempts = [line for line in metrics.prometheus().splitlines() if "attempts_total{" in line]
        print("\n".join(attempts))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
