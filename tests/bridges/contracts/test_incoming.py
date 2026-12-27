"""What every broker has to get right when its messages become jobs."""

import asyncio
from collections.abc import AsyncIterator, Sequence

import pytest
import pytest_asyncio

from fairlane import ALL, Bridge, Client, Intake, JobState, RefusalReason
from fairlane.application.bridges import receive as receiving
from fairlane.application.bridges.going import Stopping
from fairlane.application.bridges.receive import Receiver
from fairlane.bootstrap.brokers import open_queue as open_adapter
from fairlane.domain.bridges.brokers import Delivery, IncomingMessages
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import Submitted
from fairlane.errors import StoreBusyError
from support.bridges import carrying, order, replies, stored
from support.brokers import QueueUnderTest, open_queue
from support.jobs import registry
from support.workers import finished, running, until


@pytest_asyncio.fixture
async def orders(request: pytest.FixtureRequest) -> AsyncIterator[QueueUnderTest]:
    async with open_queue(request.config.getoption("--broker")) as queue:
        yield queue


async def _all_confirmed(queue: QueueUnderTest) -> bool:
    return await queue.unconfirmed() == 0


async def test_message_becomes_one_job_however_often_it_is_sent(
    client: Client, orders: QueueUnderTest
) -> None:
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.send(order(1))
        await orders.send(order(1))
        await until(lambda: _all_confirmed(orders))
    (job,) = await stored(client)
    assert job.submission.kind == "reply"
    assert job.submission.tenant == "acme"
    assert job.submission.payload == '{"text":"hi"}'


class _ProcessEndedError(Exception):
    """Stands for a process that is gone before it could tell the broker."""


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


async def test_message_that_was_stored_but_not_confirmed_finds_its_job_again(
    client: Client, orders: QueueUnderTest
) -> None:
    intake = replies(orders.queue)
    dying = _DiesBeforeConfirming(open_adapter(orders.queue))
    receiver = Receiver(
        intake,
        dying,
        client.store,
        max_payload_bytes=client.settings.max_payload_bytes,
        stopping=Stopping(),
        wake=client.wake,
    )
    await orders.send(order(1))
    with pytest.raises(_ProcessEndedError):
        await receiver.run()
    await dying.close()
    (first,) = await stored(client)
    assert await orders.unconfirmed() == 1

    async with carrying(client, Bridge(intakes=[intake])):
        await until(lambda: _all_confirmed(orders))
    assert [job.id for job in await stored(client)] == [first.id]


async def test_message_that_cannot_be_a_job_is_kept_and_does_not_stop_the_next(
    client: Client, orders: QueueUnderTest
) -> None:
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.put(b"\xff\x00 no envelope")
        await orders.send(order(1, tenant="globex"))
        await orders.send(order(2))
        await orders.send(order(2, text="other"))
        await until(lambda: _all_confirmed(orders))
    assert [job.submission.idempotency_key for job in await stored(client)] == ["shop/order-2"]
    refused = {each.reason: each for each in await client.refused_messages(tenant=ALL)}
    assert set(refused) == {
        RefusalReason.UNREADABLE,
        RefusalReason.TENANT_NOT_ALLOWED,
        RefusalReason.CONFLICT,
    }
    assert refused[RefusalReason.UNREADABLE].body == b"\xff\x00 no envelope"
    # Its sender may not speak for that tenant, so that tenant does not see it either.
    assert refused[RefusalReason.TENANT_NOT_ALLOWED].tenant is None
    assert refused[RefusalReason.CONFLICT].tenant == "acme"


async def test_refused_message_becomes_a_job_once_a_route_takes_it(
    client: Client, orders: QueueUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(receiving, "RETRY_LOOK_SECONDS", 0.01)
    closed = Intake(name="orders", queue=orders.queue, routes=[])
    async with carrying(client, Bridge(intakes=[closed])):
        await orders.send(order(1))
        await until(lambda: _all_confirmed(orders))
    (refused,) = await client.refused_messages()
    assert refused.reason is RefusalReason.NO_ROUTE

    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await client.try_message_again(refused.id)

        async def gone() -> bool:
            return not await client.refused_messages(tenant=ALL)

        await until(gone)
    assert len(await stored(client)) == 1


async def test_messages_of_one_order_stay_in_it_when_the_database_fails(
    client: Client, orders: QueueUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    enqueue = client.store.enqueue
    failures = iter([True, True])

    async def fails_at_first(submission: JobSubmission) -> Submitted:
        if submission.idempotency_key == "shop/order-1" and next(failures, False):
            raise StoreBusyError("The database is restarting.")
        return await enqueue(submission)

    monkeypatch.setattr(client.store, "enqueue", fails_at_first)
    for number in (1, 2, 3):
        await orders.send(order(number, key="chat-7"))
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await until(lambda: _all_confirmed(orders))
    keys = [job.submission.idempotency_key for job in await stored(client)]
    assert keys == ["shop/order-1", "shop/order-2", "shop/order-3"]


async def test_messages_wait_at_the_broker_while_the_queue_is_full(
    client: Client, orders: QueueUnderTest, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(receiving, "FULL_PAUSE_SECONDS", 0.01)
    for number in range(5):
        await orders.send(order(number))
    async with carrying(client, Bridge(intakes=[replies(orders.queue, most_waiting_jobs=2)])):

        async def two_left_the_broker() -> bool:
            return await orders.unconfirmed() == 3

        await until(two_left_the_broker)
        await asyncio.sleep(0.1)  # Time in which it would take more, if it did.
        assert len(await stored(client)) == 2
        async with running(client, registry):
            await until(lambda: _all_confirmed(orders))
    assert len(await stored(client)) == 5


async def test_intake_goes_on_when_the_broker_is_back(
    client: Client, orders: QueueUnderTest
) -> None:
    async with carrying(client, Bridge(intakes=[replies(orders.queue)])):
        await orders.send(order(1))
        await until(lambda: _all_confirmed(orders))
        async with orders.unreachable():
            await orders.send(order(2))
            await asyncio.sleep(0.1)  # Long enough to notice that the broker is gone.
            # Jobs do not depend on the broker.
            async with running(client, registry):
                first = (await stored(client))[0]
                done = await finished(client, first.id)
            assert done.state is JobState.SUCCEEDED
        await until(lambda: _all_confirmed(orders))
    assert len(await stored(client)) == 2


async def test_two_bridges_share_a_queue(client: Client, orders: QueueUnderTest) -> None:
    bridges = [Bridge(intakes=[replies(orders.queue)]) for _ in range(2)]
    async with carrying(client, bridges[0]), carrying(client, bridges[1]):
        for number in range(20):
            await orders.send(order(number))
        await until(lambda: _all_confirmed(orders))
    keys = {job.submission.idempotency_key for job in await stored(client)}
    assert keys == {f"shop/order-{number}" for number in range(20)}
