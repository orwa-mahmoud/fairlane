"""What only Amazon SQS does when its messages become jobs."""

import asyncio
import os
from typing import Any

import pytest
from botocore.exceptions import EndpointConnectionError

from fairlane import Bridge, Client, Submitted
from fairlane.bootstrap import backends
from fairlane.bootstrap.brokers import open_queue as open_adapter
from fairlane.brokers import Sqs, SqsQueue
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.errors import BrokerError, MissingDriverError
from fairlane.infrastructure.brokers.sqs import incoming
from support.bridges import carrying, order, replies, stored
from support.brokers.sqs.incoming import opened
from support.brokers.sqs.server import CREDENTIALS, answering
from support.workers import DEADLINE_SECONDS, until


@pytest.fixture
def sqs_url() -> str:
    return os.environ["FAIRLANE_TEST_SQS_URL"]


def test_missing_client_names_its_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backends, "find_spec", lambda _module: None)
    queue = SqsQueue(service=Sqs(region="us-east-1"), url="https://sqs.example/1/q")
    with pytest.raises(MissingDriverError, match=r"fairlane\[sqs\]"):
        open_adapter(queue)


async def test_wrong_queue_names_what_to_check(
    sqs_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name, value in CREDENTIALS.items():
        monkeypatch.setenv(name, value)
    missing = f"missing-{os.urandom(4).hex()}"
    queue = SqsQueue(
        service=Sqs(region="us-east-1", endpoint=sqs_url),
        url=f"{sqs_url.rstrip('/')}/000000000000/{missing}",
    )
    messages = open_adapter(queue)
    try:
        with pytest.raises(BrokerError, match=missing) as raised:
            await messages.receive(1)
        assert "http" not in str(raised.value)
    finally:
        await messages.close()


@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
async def test_visibility_expiry_cannot_create_duplicate_work(
    client: Client, sqs_url: str, fifo: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(incoming, "HIDDEN_SECONDS", 2)
    async with opened(sqs_url, fifo=fifo) as queue:
        await queue.send(order(1))
        first = open_adapter(queue.queue)
        second = open_adapter(queue.queue)
        try:
            held = await first.receive(1)
            assert held
            async with asyncio.timeout(DEADLINE_SECONDS):
                again = await second.receive(1)
            assert again
        finally:
            await first.close()
            await second.close()
        async with carrying(client, Bridge(intakes=[replies(queue.queue)])):

            async def gone() -> bool:
                return await queue.unconfirmed() == 0

            await until(gone)
        assert len(await stored(client)) == 1


async def test_blocked_fifo_group_leaves_the_other_eligible(client: Client, sqs_url: str) -> None:
    async with opened(sqs_url, fifo=True) as queue:
        await queue.send(order(1, key="group-a"))
        await queue.send(order(2, key="group-a"))
        await queue.send(order(3, key="group-b"))
        holder = open_adapter(queue.queue)
        held = await holder.receive(1)
        assert held
        assert held[0].order in {"group-a", "group-b"}
        blocked = held[0].order
        unblocked = {"shop/order-3"} if blocked == "group-a" else {"shop/order-1", "shop/order-2"}
        blocked_left = 2 if blocked == "group-a" else 1
        try:
            async with carrying(client, Bridge(intakes=[replies(queue.queue)])):

                async def other_group_done() -> bool:
                    keys = {job.submission.idempotency_key for job in await stored(client)}
                    left = await queue.unconfirmed()
                    return unblocked <= keys and left == blocked_left

                await until(other_group_done)
                keys = {job.submission.idempotency_key for job in await stored(client)}
                if blocked == "group-a":
                    assert "shop/order-2" not in keys
                await holder.give_back(held)

                async def all_gone() -> bool:
                    return await queue.unconfirmed() == 0

                await until(all_gone)
        finally:
            await holder.close()
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert keys == {"shop/order-1", "shop/order-2", "shop/order-3"}


async def test_messages_come_again_when_sqs_goes_away_between_two_requests(
    sqs_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    requests = 0

    async def away_at_the_second(send: Any, **asked: Any) -> Any:
        nonlocal requests
        requests += 1
        if requests == 2:
            raise EndpointConnectionError(endpoint_url="gone")
        return await send(**asked)

    answering(monkeypatch, "receive_message", away_at_the_second)
    async with opened(sqs_url, fifo=False) as queue:
        for number in range(15):
            await queue.put(order(number).to_json())
        messages = open_adapter(queue.queue)
        try:
            with pytest.raises(BrokerError):
                await messages.receive(20)
            arrived = await messages.receive(20)
            assert len(arrived) == 15
        finally:
            await messages.close()


@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
async def test_stop_while_a_message_is_not_stored_leaves_it_on_the_queue(
    client: Client, sqs_url: str, fifo: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    enqueue = client.store.enqueue

    async def waits(submission: JobSubmission) -> Submitted:
        started.set()
        await release.wait()
        return await enqueue(submission)

    monkeypatch.setattr(client.store, "enqueue", waits)
    async with opened(sqs_url, fifo=fifo) as queue:
        await queue.send(order(1))
        bridge = Bridge(intakes=[replies(queue.queue)])
        task = asyncio.create_task(bridge.run(client))
        try:
            async with asyncio.timeout(DEADLINE_SECONDS):
                await started.wait()
            bridge.stop()
            assert await queue.unconfirmed() == 1
            assert await stored(client) == []
            release.set()
            async with asyncio.timeout(DEADLINE_SECONDS):
                await task
        finally:
            release.set()
            if not task.done():
                bridge.stop()
                await task
