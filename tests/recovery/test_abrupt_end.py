"""A program that ends around a worker without stopping it."""

import asyncio
import threading

import pytest

from fairlane import Client, JobContext, JobRegistry, Worker
from support.databases import Database
from support.jobs import Message
from support.workers import DEADLINE_SECONDS

TURNS = 8
"""More turns of the event loop than lie between the end of a handler and the write of it."""


@pytest.mark.engine("sqlite")
def test_program_that_ends_while_a_job_does_is_not_held_up(database: Database) -> None:
    """The write of a result can be cancelled before it has begun."""
    for turns in range(TURNS):
        program = threading.Thread(target=_end_after_a_job, args=(database.url, turns), daemon=True)
        program.start()
        program.join(DEADLINE_SECONDS)
        assert not program.is_alive(), f"It hangs when it ends {turns} turns after the handler."


def _end_after_a_job(url: str, turns: int) -> None:
    jobs = JobRegistry()

    @jobs.job("last", Message)
    async def last(context: JobContext, payload: Message) -> None:
        _stop_in(turns)

    async def main() -> None:
        async with Client.connect(url) as client:
            await client.migrate()
            await client.enqueue(last, Message("hi"))
            await Worker(client, jobs).run()

    with pytest.raises(RuntimeError, match="stopped before"):
        asyncio.run(main())


def _stop_in(turns: int) -> None:
    loop = asyncio.get_running_loop()
    if turns == 0:
        loop.stop()
    else:
        loop.call_soon(_stop_in, turns - 1)
