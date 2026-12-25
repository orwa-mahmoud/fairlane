"""Store an order and its confirmation job together, or neither.

python examples/transaction.py orders.sqlite3
"""

import asyncio
import sqlite3
import sys
from dataclasses import dataclass

from fairlane import Client, JobContext, JobRegistry, Worker
from fairlane.errors import IdempotencyConflictError

jobs = JobRegistry()


@dataclass
class Order:
    number: int
    email: str


@jobs.reads("count-orders")
def count_orders(connection: sqlite3.Connection) -> int:
    count: int = connection.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    return count


@jobs.job("confirm-order", Order)
async def confirm_order(context: JobContext, order: Order) -> str:
    total = await context.read(count_orders)
    return f"Confirmed order {order.number} of {total}"


async def place_order(client: Client, path: str, order: Order, *, accepted: bool) -> str:
    """Write the order and submit its job in one transaction."""
    connection = sqlite3.connect(path)
    try:
        job = await client.enqueue(
            confirm_order,
            order,
            tenant="shop",
            idempotency_key=f"order-{order.number}",
            connection=connection,
        )
        # After the job, because sqlite3 stops the event loop while it waits for another writer.
        connection.execute("INSERT INTO orders VALUES (?, ?)", (order.number, order.email))
        if accepted:
            connection.commit()
            client.wake()  # The job exists from now on, so workers may look.
        else:
            connection.rollback()
        return job.job_id
    finally:
        connection.close()


async def main(path: str = "orders.sqlite3") -> None:
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        with sqlite3.connect(path) as setup:
            setup.execute("CREATE TABLE IF NOT EXISTS orders (number INTEGER, email TEXT)")
        setup.close()

        refused = await place_order(client, path, Order(1, "ada@example.com"), accepted=False)
        print("rolled back:", await client.get(refused, tenant="shop"))
        stored = await place_order(client, path, Order(2, "ada@example.com"), accepted=True)

        try:
            await client.enqueue(
                confirm_order,
                Order(2, "someone.else@example.com"),
                tenant="shop",
                idempotency_key="order-2",
            )
        except IdempotencyConflictError as conflict:
            print("key already used by the first job:", conflict.job_id == stored)

        worker = Worker(client, jobs)
        running = asyncio.create_task(worker.run())
        job = await client.wait(stored, tenant="shop", timeout_seconds=10)
        worker.stop()
        await running
        print(confirm_order.results.decode(job.outcome.result or "null"))


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
