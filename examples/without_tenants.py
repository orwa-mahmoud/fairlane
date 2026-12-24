"""Mix jobs of the system itself with jobs of companies and users.

python examples/without_tenants.py jobs.sqlite3
"""

import asyncio
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from fairlane import ALL, Client, Job, JobContext, JobRegistry, Worker

jobs = JobRegistry()


@dataclass
class CleanFiles:
    days: int


@dataclass
class Report:
    name: str


@jobs.job("clean-files", CleanFiles)
async def clean_files(context: JobContext, clean: CleanFiles) -> None:
    print(f"clean files older than {clean.days} days, for {context.tenant or 'the system'}")


@jobs.job("report", Report)
async def report(context: JobContext, wanted: Report) -> None:
    print(f"write the {wanted.name} report, for {context.tenant or 'the system'}")


def kinds(found: Sequence[Job]) -> str:
    return ", ".join(job.submission.kind for job in found)


async def main(path: str = "jobs.sqlite3") -> None:
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        await client.schedule(
            clean_files, CleanFiles(days=7), name="clean-files", rule="0 3 * * *", zone="UTC"
        )
        cleaning = await client.enqueue(clean_files, CleanFiles(days=7))
        sales = await client.enqueue(report, Report("sales"), tenant="acme", owner="user-17")

        worker = Worker(client, jobs)
        running = asyncio.create_task(worker.run())
        await client.wait(cleaning.job_id)
        await client.wait(sales.job_id, tenant="acme")
        worker.stop()
        await running

        print("without a tenant:", kinds(await client.jobs()))
        print("of acme:", kinds(await client.jobs(tenant="acme")))
        print("of user-17:", kinds(await client.jobs(tenant=ALL, owner="user-17")))
        print("of everybody:", kinds(await client.jobs(tenant=ALL)))
        print("the report, asked for without its tenant:", await client.get(sales.job_id))


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
