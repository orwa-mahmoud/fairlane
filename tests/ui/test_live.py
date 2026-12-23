"""How an open page hears about changed jobs."""

import asyncio
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlencode

import pytest

from fairlane import Client, JobState
from fairlane.application import changes
from fairlane.domain.jobs.changes import JobChange
from fairlane.domain.jobs.entities import All
from fairlane.errors import ConfigurationError, StoreBusyError
from fairlane.ui import Action, Live, Request, fairlane_ui, live
from support.jobs import Message, reply

type Whose = str | All | None

CHANGED = "data: changed"
SECONDS_BETWEEN_LOOKS = 0.05
LOOKS = 10
"""As many as one watcher takes in the time that a test counts them."""


@pytest.fixture(autouse=True)
def quick_looks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(changes, "SECONDS_BETWEEN_LOOKS", SECONDS_BETWEEN_LOOKS)
    monkeypatch.setattr(changes, "LONGEST_OUTAGE_PAUSE_SECONDS", SECONDS_BETWEEN_LOOKS)


async def anybody(_request: Request, _action: Action, _tenant: Whose, _owner: Whose) -> str:
    return "orla"


async def only_acme(_request: Request, _action: Action, tenant: Whose, _owner: Whose) -> str | None:
    return "ada" if tenant == "acme" else None


class Page:
    """One open page, as a web server passes its request on."""

    def __init__(self) -> None:
        self.status = 0
        self.headers: dict[str, str] = {}
        self.body = ""
        self.heard = asyncio.Queue[str]()
        self.left = asyncio.Event()

    async def receive(self) -> dict[str, Any]:
        await self.left.wait()
        return {"type": "http.disconnect"}

    async def send(self, message: Any) -> None:
        if message["type"] == "http.response.start":
            self.status = message["status"]
            self.headers = {name.decode(): value.decode() for name, value in message["headers"]}
        elif message.get("more_body"):
            self.heard.put_nowait(message["body"].decode().strip())
        else:
            self.body = message["body"].decode()

    async def hears(self) -> str:
        async with asyncio.timeout(5):
            return await self.heard.get()

    async def hears_nothing(self) -> bool:
        await asyncio.sleep(5 * SECONDS_BETWEEN_LOOKS)
        return self.heard.empty()


async def answer(client: Client, page: Page, guard: Any, setting: Live, **query: Any) -> None:
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/api/changes",
        "query_string": urlencode(query).encode(),
        "headers": [(b"host", b"jobs.example.com")],
    }
    await fairlane_ui(client, guard=guard, live=setting)(scope, page.receive, page.send)


@asynccontextmanager
async def opened(client: Client, guard: Any = anybody, **query: Any) -> AsyncIterator[Page]:
    """Open a page and wait until it was told to load."""
    page = Page()
    answering = asyncio.create_task(answer(client, page, guard, Live.SSE, **query))
    try:
        assert await page.hears() == CHANGED
        yield page
    finally:
        page.left.set()
        async with asyncio.timeout(5):
            await answering


async def test_page_hears_only_about_the_work_that_it_shows(client: Client) -> None:
    async with (
        opened(client, all_tenants="true") as every,
        opened(client, only_acme, tenant="acme") as acme,
        opened(client, tenant="acme", owner="user-17") as mine,
    ):
        assert every.headers["content-type"] == "text/event-stream"
        await client.enqueue(reply, Message("secret"), tenant="acme", owner="user-3")
        assert (await every.hears(), await acme.hears()) == (CHANGED, CHANGED)
        await client.enqueue(reply, Message("secret"), tenant="globex")
        assert await every.hears() == CHANGED
        assert await acme.hears_nothing()
        assert await mine.hears_nothing()


async def test_changes_are_told_at_most_once_per_look(client: Client) -> None:
    async with opened(client, all_tenants="true") as page:
        begin = time.monotonic()
        await asyncio.gather(*(client.enqueue(reply, Message("a")) for _ in range(100)))
        assert await page.hears() == CHANGED
        await page.hears_nothing()
        told = 1 + page.heard.qsize()
        looks = (time.monotonic() - begin) / SECONDS_BETWEEN_LOOKS
    assert told <= looks + 1


async def test_hundred_pages_need_the_connections_and_queries_of_one(client: Client) -> None:
    async def looks() -> int:
        before = client.store.pool_usage().lent
        await asyncio.sleep(LOOKS * SECONDS_BETWEEN_LOOKS)
        return client.store.pool_usage().lent - before

    async with opened(client) as first:
        async with asyncio.TaskGroup() as group:
            done = asyncio.Event()
            ready = [asyncio.Event() for _ in range(99)]

            async def another(is_open: asyncio.Event) -> None:
                async with opened(client):
                    is_open.set()
                    await done.wait()

            for is_open in ready:
                group.create_task(another(is_open))
            for is_open in ready:
                await is_open.wait()
            crowded = await looks()
            assert client.store.pool_usage().in_use <= 1
            done.set()
        assert 0 < crowded <= LOOKS + 1
        assert first.heard.empty()
    assert await looks() == 0


async def test_page_loads_again_after_an_outage(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    away = asyncio.Event()
    new_finder = client.store.change_finder

    class Finder:
        def __init__(self) -> None:
            self.finder = new_finder()

        async def find(self) -> Sequence[JobChange]:
            if away.is_set():
                raise StoreBusyError("The database is away.")
            return await self.finder.find()

    monkeypatch.setattr(client.store, "change_finder", Finder)
    async with opened(client) as page:
        away.set()
        assert await page.hears_nothing()
        away.clear()
        assert await page.hears() == CHANGED
        await client.enqueue(reply, Message("a"))
        assert await page.hears() == CHANGED


async def test_streams_end_when_the_server_stops(client: Client) -> None:
    page = Page()
    answering = asyncio.create_task(answer(client, page, anybody, Live.SSE))
    assert await page.hears() == CHANGED
    client.watch.end()
    async with asyncio.timeout(1):
        await answering


async def test_app_hears_of_each_job_with_its_newest_state(client: Client) -> None:
    changes_ = client.changes()
    first = asyncio.ensure_future(anext(changes_))
    looking = asyncio.Event()
    with client.watch.listen(lambda _: looking.set()):
        await looking.wait()
    early = await client.enqueue(reply, Message("a"), tenant="acme", owner="user-7")
    async with asyncio.timeout(5):
        change = await first
    assert (change.job_id, change.tenant, change.owner) == (early.job_id, "acme", "user-7")
    ids = {(await client.enqueue(reply, Message("a"))).job_id for _ in range(100)}
    await asyncio.sleep(3 * SECONDS_BETWEEN_LOOKS)
    for job_id in ids:
        await client.cancel(job_id, actor="orla")
    await asyncio.sleep(3 * SECONDS_BETWEEN_LOOKS)
    async with asyncio.timeout(5):
        heard = [await anext(changes_) for _ in ids]
    assert {change.job_id for change in heard} == ids
    assert {change.state for change in heard} == {JobState.CANCELLED}
    await client.close()
    assert [change async for change in changes_] == []


async def test_quiet_stream_shows_life_and_ends_in_time(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(live, "SECONDS_BETWEEN_SIGNS", 0.1)
    monkeypatch.setattr(live, "LONGEST_STREAM_SECONDS", 1.0)
    page = Page()
    async with asyncio.timeout(5):
        await answer(client, page, anybody, Live.SSE)
    heard = [page.heard.get_nowait() for _ in range(page.heard.qsize())]
    signs = [message for message in heard if message.startswith(":")]
    assert len(signs) > 2
    assert [message for message in heard if message not in signs] == [CHANGED]


async def test_stream_is_refused_without_access_and_without_sse(client: Client) -> None:
    refused, switched_off = Page(), Page()
    await answer(client, refused, only_acme, Live.SSE, tenant="globex")
    assert (refused.status, refused.heard.empty()) == (403, True)
    await answer(client, switched_off, anybody, Live.POLL)
    assert switched_off.status == 404
    misspelled: Any = "often"
    with pytest.raises(ConfigurationError, match="sse, poll, off"):
        fairlane_ui(client, guard=anybody, live=misspelled)
