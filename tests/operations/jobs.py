"""Jobs that write outside the database, so a restore can be checked against that record."""

import asyncio
from dataclasses import dataclass
from pathlib import Path

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Letter:
    sent: str
    hold: str = ""


@jobs.job("send-once", Letter)
async def send_once(context: JobContext, payload: Letter) -> str:
    async def send() -> None:
        await asyncio.to_thread(_append, payload.sent, context.job_id)
        if payload.hold:
            await asyncio.Event().wait()

    await context.step("send", send, repeatable=False)
    return "sent"


def sent_ids(path: str) -> list[str]:
    file = Path(path)
    return file.read_text().splitlines() if file.exists() else []


def _append(path: str, job_id: str) -> None:
    with Path(path).open("a", encoding="utf-8") as sent:
        sent.write(f"{job_id}\n")
