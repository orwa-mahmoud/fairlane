"""What Kafka has to get right beyond the shared intake tests."""

import asyncio
from collections.abc import AsyncIterator, Sequence

import pytest
import pytest_asyncio

from fairlane import Bridge, Client
from fairlane.application.bridges.going import Stopping
from fairlane.application.bridges.receive import Receiver
from fairlane.bootstrap.brokers import open_queue as open_adapter
from fairlane.domain.bridges.brokers import Delivery, IncomingMessages
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import Submitted
from support.bridges import carrying, order, replies, stored
from support.brokers import open_queue
from support.brokers.kafka.incoming import PARTITIONS, _Queue
from support.workers import until


@pytest_asyncio.fixture
async def records(request: pytest.FixtureRequest) -> AsyncIterator[_Queue]:
    async with open_queue(request.config.getoption("--broker")) as queue:
        assert isinstance(queue, _Queue)
        yield queue


class _ProcessEndedError(Exception):
    """Stands for a process that is gone before it could tell Kafka."""


class _DiesBeforeConfirming:
    def __init__(self, messages: IncomingMessages) -> None:
        self.messages = messages

    async def receive(self, room: int) -> Sequence[Delivery]:
        return await self.messages.receive(room)

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        raise _ProcessEndedError

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        raise _ProcessEndedError

    async def close(self) -> None:
        await self.messages.close()


async def test_restart_between_database_commit_and_offset_commit_finds_the_original_job(
    client: Client, records: _Queue
) -> None:
    intake = replies(records.queue)
    dying = _DiesBeforeConfirming(open_adapter(records.queue))
    receiver = Receiver(
        intake,
        dying,
        client.store,
        max_payload_bytes=client.settings.max_payload_bytes,
        stopping=Stopping(),
        wake=client.wake,
    )
    await records.put_to(0, order(1).to_json())
    await records.put_to(1, order(2).to_json())
    with pytest.raises(_ProcessEndedError):
        await receiver.run()
    await dying.close()
    first = {job.submission.idempotency_key: job.id for job in await stored(client)}
    assert set(first) == {"shop/order-1", "shop/order-2"}
    assert await records.unconfirmed() == 2

    async with carrying(client, Bridge(intakes=[intake])):
        await until(lambda: _all_confirmed(records))
    again = {job.submission.idempotency_key: job.id for job in await stored(client)}
    assert again == first


async def test_slow_earlier_record_is_not_skipped_when_a_rebalance_coincides(
    client: Client, records: _Queue, monkeypatch: pytest.MonkeyPatch
) -> None:
    held = asyncio.Event()
    released = asyncio.Event()
    enqueue = client.store.enqueue

    async def slow_first(submission: JobSubmission) -> Submitted:
        if submission.idempotency_key == "shop/order-1":
            held.set()
            await released.wait()
        return await enqueue(submission)

    monkeypatch.setattr(client.store, "enqueue", slow_first)
    await records.put_to(0, order(1).to_json())
    await records.put_to(0, order(2).to_json())
    intake = replies(records.queue)
    async with carrying(client, Bridge(intakes=[intake])):
        await held.wait()

        async def later_stored() -> bool:
            keys = {job.submission.idempotency_key for job in await stored(client)}
            return "shop/order-2" in keys

        await until(later_stored)
        async with carrying(client, Bridge(intakes=[intake])):
            committed = await records.committed(0)
            assert committed in {None, 0}
            released.set()
            await until(lambda: _all_confirmed(records))
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert keys == {"shop/order-1", "shop/order-2"}
    assert await records.committed(0) == 2


async def test_tombstone_does_not_stop_the_partition(client: Client, records: _Queue) -> None:
    await records.producer.send_and_wait(records.topic, None, key=b"gone", partition=0)
    await records.put_to(0, order(1).to_json())
    async with carrying(client, Bridge(intakes=[replies(records.queue)])):
        await until(lambda: _all_confirmed(records))
    (job,) = await stored(client)
    assert job.submission.idempotency_key == "shop/order-1"


async def test_records_of_several_partitions_become_jobs(client: Client, records: _Queue) -> None:
    for number in range(PARTITIONS):
        await records.put_to(number, order(number).to_json())
    async with carrying(client, Bridge(intakes=[replies(records.queue)])):
        await until(lambda: _all_confirmed(records))
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert keys == {f"shop/order-{number}" for number in range(PARTITIONS)}


async def _all_confirmed(queue: _Queue) -> bool:
    return await queue.unconfirmed() == 0
