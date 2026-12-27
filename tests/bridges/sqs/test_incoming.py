"""What only Amazon SQS does when its messages become jobs."""

import asyncio
import os

import pytest

from fairlane import ALL, Bridge, Client
from fairlane.bootstrap import backends
from fairlane.bootstrap.brokers import open_queue as open_adapter
from fairlane.brokers import Sqs, SqsQueue
from fairlane.errors import BrokerError, MissingDriverError
from fairlane.infrastructure.brokers.sqs import incoming
from support.bridges import carrying, order, replies, stored
from support.brokers.sqs.incoming import CREDENTIALS, opened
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
    queue = SqsQueue(
        service=Sqs(region="us-east-1", endpoint=sqs_url),
        url=f"{sqs_url.rstrip('/')}/000000000000/missing-{os.urandom(4).hex()}",
    )
    messages = open_adapter(queue)
    try:
        with pytest.raises(BrokerError, match="Check the queue URL"):
            await messages.receive(1)
    finally:
        await messages.close()


@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
async def test_visibility_expiry_cannot_create_duplicate_work(
    client: Client, sqs_url: str, fifo: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(incoming, "VISIBILITY_SECONDS", 2)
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


@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
async def test_stop_while_polling_deletes_no_uncommitted_receipt(
    client: Client, sqs_url: str, fifo: bool
) -> None:
    async with opened(sqs_url, fifo=fifo) as queue:
        async with carrying(client, Bridge(intakes=[replies(queue.queue)])):
            await queue.send(order(1))

            async def first_gone() -> bool:
                return await queue.unconfirmed() == 0

            await until(first_gone)
        await queue.send(order(2))
        assert await queue.unconfirmed() == 1
        keys = [job.submission.idempotency_key for job in await stored(client)]
        assert keys == ["shop/order-1"]
        assert await client.refused_messages(tenant=ALL) == []
