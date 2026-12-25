"""Repair a failed job, and settle one whose effect is unknown.

python examples/recovery.py recovery.sqlite3
"""

import asyncio
import logging
import sys
from dataclasses import dataclass

from fairlane import Client, JobContext, JobRegistry, Resolution, Worker
from fairlane.errors import JobFailedError

jobs = JobRegistry()


@dataclass
class Message:
    text: str


class Outside:
    """Stands in for services that this program does not control."""

    printer_works = False
    letters_sent = 0


@jobs.job("print", Message, max_attempts=1)
async def print_message(context: JobContext, message: Message) -> str:
    if not Outside.printer_works:
        raise JobFailedError("the printer is out of paper")
    return "printed"


@jobs.job("post", Message)
async def post_letter(context: JobContext, message: Message) -> str:
    async def send() -> None:
        await asyncio.sleep(0.01)  # The time the post office needs.
        Outside.letters_sent += 1
        raise ConnectionResetError  # The letter went out, but no answer came back.

    await context.step("send", send, repeatable=False)
    return "posted"


async def main(path: str = "recovery.sqlite3") -> None:
    logging.disable(logging.ERROR)  # The failures below are the point of this example.
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        running = asyncio.create_task(worker.run())

        submitted = await client.enqueue(print_message, Message("hello"), tenant="acme")
        failed = await client.wait(submitted.job_id, tenant="acme")
        print(f"{failed.state}: {failed.outcome.error}")
        Outside.printer_works = True
        await client.retry(failed, actor="orla", reason="added paper")
        print("after the retry:", (await client.wait(failed.id, tenant="acme")).state)

        submitted = await client.enqueue(post_letter, Message("hello"), tenant="acme")
        uncertain = await client.wait(submitted.job_id, tenant="acme")
        print(f"{uncertain.state}: {uncertain.outcome.error}")
        # The post office confirms that the letter arrived, so the job goes on without sending.
        await client.resolve(uncertain, Resolution.CONTINUE, actor="orla")
        settled = await client.wait(uncertain.id, tenant="acme")
        print(f"after resolving: {settled.state}, letters sent: {Outside.letters_sent}")

        for entry in await client.history(uncertain.id, tenant="acme"):
            print(f"  {entry.event} (attempt {entry.attempt})")
        worker.stop()
        await running


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
