"""Compute jobs, at the top level of a module so that a child process can import them."""

import asyncio
import multiprocessing
import os
import signal
import sqlite3
import stat
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from multiprocessing.process import BaseProcess
from typing import Any, cast
from uuid import UUID

from fairlane import ComputeContext, JobContext, JobRegistry, Lane, Profile, RetryPolicy
from fairlane.errors import ConfigurationError, JobFailedError, UncertainOutcomeError

jobs = JobRegistry()


@dataclass
class Order:
    number: int


@dataclass
class Page:
    text: str


@dataclass
class Place:
    pid: int
    threads: int
    open_files: list[int]
    has_event_loop: bool


@jobs.reads("price")
def price(connection: sqlite3.Connection, number: int) -> dict[str, object]:
    return {"amount": Decimal("9.99"), "at": datetime(2026, 1, 1, tzinfo=UTC), "number": number}


@jobs.job("inspect", Order, profile=Profile.COMPUTE)
def inspect(context: ComputeContext, order: Order) -> Place:
    inodes = []
    for descriptor in range(64):
        try:
            status = os.fstat(descriptor)
        except OSError:
            continue
        if stat.S_ISREG(status.st_mode):
            inodes.append(status.st_ino)
    try:
        asyncio.get_running_loop()
        has_loop = True
    except RuntimeError:
        has_loop = False
    return Place(os.getpid(), threading.active_count(), inodes, has_loop)


@jobs.job("answer", Order, lane=Lane.INTERACTIVE)
async def answer(context: JobContext, order: Order) -> int:
    return order.number


@jobs.job("identify", Order)
async def identify(context: JobContext, order: Order) -> int:
    return order.number


@jobs.job("total", Order, profile=Profile.COMPUTE)
def total(context: ComputeContext, order: Order) -> str:
    quote = context.read(price, order.number)
    return f"{quote['amount']} at {quote['at']} for {quote['number']}"


@jobs.job("keyed", Order, profile=Profile.COMPUTE)
def keyed(context: ComputeContext, order: Order) -> str | None:
    return context.idempotency_key


doubled = jobs.describe("double", Order, profile=Profile.COMPUTE)


@jobs.handles(doubled)
def double(context: ComputeContext, order: Order) -> int:
    return 2 * order.number


class DriverUUID(UUID):
    """An id as a database driver returns it."""


@jobs.reads("customer")
def customer(connection: sqlite3.Connection, order_id: UUID) -> dict[UUID, UUID]:
    return {order_id: DriverUUID(int=order_id.int + 1)}


@jobs.job("customer-of", Order, profile=Profile.COMPUTE)
def customer_of(context: ComputeContext, order: Order) -> UUID:
    order_id = DriverUUID(int=order.number)
    return context.read(customer, order_id)[order_id]


@jobs.job("count", Order, profile=Profile.COMPUTE)
def count(context: ComputeContext, order: Order) -> str:
    for number in range(order.number):
        context.progress(100 * number // order.number, f"Counted {number}")
    quote = context.read(price, order.number)
    context.progress(100)
    return str(quote["amount"])


@jobs.job("spin", Order, profile=Profile.COMPUTE)
def spin(context: ComputeContext, order: Order) -> int:
    """Keep one core busy without ever letting go of the interpreter lock for long."""
    ends_at = time.monotonic() + order.number / 1000
    count = 0
    while time.monotonic() < ends_at:
        count += 1
    return count


@jobs.job("leave", Order, profile=Profile.COMPUTE, max_attempts=1)
def leave(context: ComputeContext, order: Order) -> None:
    """End as a library does that was written for the command line."""
    sys.exit(order.number)


@jobs.job(
    "crash",
    Order,
    profile=Profile.COMPUTE,
    max_attempts=2,
    retry=RetryPolicy(first_delay_seconds=0),
)
def crash(context: ComputeContext, order: Order) -> None:
    if context.attempt == 1:
        os._exit(9)


class PanicError(BaseException):
    """No Exception, as when a library that is written in another language crashes."""


@jobs.job("panic", Order, profile=Profile.COMPUTE, max_attempts=1)
def panic(context: ComputeContext, order: Order) -> None:
    raise PanicError("index out of bounds")


@jobs.job("refuse", Order, profile=Profile.COMPUTE)
def refuse(context: ComputeContext, order: Order) -> None:
    raise JobFailedError("page 3 is damaged", code="PAGE_DAMAGED", retry=False)


def _forked_sleeper(seconds: int) -> BaseProcess:
    """Start a copy of this process that sleeps."""
    fork: Any = multiprocessing.get_context("fork")  # Windows has none, not even its type.
    copy: BaseProcess = fork.Process(target=time.sleep, args=(seconds,))
    copy.start()
    return copy


@jobs.job("outlast_stop", Order, profile=Profile.COMPUTE, max_attempts=1)
def outlast_stop(context: ComputeContext, order: Order) -> list[int | None]:
    """Get the signal that a service manager sends to every process, then stop two of its own."""
    os.kill(os.getpid(), signal.SIGTERM)
    copy = _forked_sleeper(order.number)
    copy.terminate()
    copy.join()
    program = subprocess.Popen(["/bin/sleep", str(order.number)])
    program.terminate()
    return [copy.exitcode, program.wait()]


@jobs.job("copy", Page, profile=Profile.COMPUTE)
def copy(context: ComputeContext, page: Page) -> Page:
    return page


@jobs.job("refuse-at-length", Order, profile=Profile.COMPUTE)
def refuse_at_length(context: ComputeContext, order: Order) -> None:
    """Pass on the whole answer of another service as the reason."""
    raise JobFailedError("\N{GRINNING FACE}" * order.number, retry=False)


class Reason(StrEnum):
    PAGE_DAMAGED = "PAGE_DAMAGED"


@jobs.writes("check")
def check(connection: sqlite3.Connection, number: int) -> None:
    if number == 0:
        raise UncertainOutcomeError("the printer gave no answer")
    raise JobFailedError(f"page {number} is damaged", code=Reason.PAGE_DAMAGED, retry=False)


@jobs.job("refuse-in-write", Order, profile=Profile.COMPUTE)
def refuse_in_write(context: ComputeContext, order: Order) -> None:
    context.write(check, order.number)


@jobs.job("ask-with-its-payload", Order, profile=Profile.COMPUTE)
def ask_with_its_payload(context: ComputeContext, order: Order) -> None:
    context.read(price, cast("Any", order))


@jobs.job("misread", Order, profile=Profile.COMPUTE, max_attempts=1)
def misread(context: ComputeContext, order: Order) -> None:
    """Fail with a text that is much longer as JSON, and too long for one message to the worker."""
    raise ValueError("\N{GRINNING FACE}" * order.number)


@jobs.job("hang", Order, profile=Profile.COMPUTE, max_attempts=1, timeout_seconds=1.5)
def hang(context: ComputeContext, order: Order) -> None:
    threading.Event().wait()


@jobs.job("hang-beside-a-copy", Order, profile=Profile.COMPUTE, max_attempts=1, timeout_seconds=1)
def hang_beside_a_copy(context: ComputeContext, order: Order) -> None:
    """Leave a process behind that has everything open that the child has."""
    _forked_sleeper(order.number)
    threading.Event().wait()


@jobs.job("hoard", Order, profile=Profile.COMPUTE)
def hoard(context: ComputeContext, order: Order) -> int:
    """Touch a lot of memory, then report which process did it."""
    block = bytearray(order.number * 1024 * 1024)
    block[::4096] = b"x" * len(block[::4096])
    return os.getpid()


@jobs.writes("record")
def record(connection: sqlite3.Connection, number: int) -> int:
    connection.execute("CREATE TABLE orders (number INTEGER)")
    connection.execute("INSERT INTO orders VALUES (?)", (number,))
    return number


@jobs.job("record-and-finish", Order, profile=Profile.COMPUTE)
def record_and_finish(context: ComputeContext, order: Order) -> int:
    return context.finish(record, order.number)


@jobs.job("read-side-by-side", Order, profile=Profile.COMPUTE, max_attempts=1)
def read_side_by_side(context: ComputeContext, order: Order) -> bool:
    """Read from several threads, and check that each gets the answer to its own question."""
    numbers = range(order.number)
    with ThreadPoolExecutor(8) as threads:
        quotes = list(threads.map(lambda number: context.read(price, number), numbers))
    return [quote["number"] for quote in quotes] == list(numbers)


class Leftover:
    """What a thread that outlives its job did after that."""

    ends = threading.Event()
    refused = threading.Event()


@jobs.job("leave-a-thread", Order, profile=Profile.COMPUTE)
def leave_a_thread(context: ComputeContext, order: Order) -> int:
    def go_on() -> None:
        while not Leftover.ends.wait(0.001):
            context.progress(text=f"Secret {time.monotonic()}")
            try:
                context.read(price, order.number)
            except ConfigurationError:
                Leftover.refused.set()

    threading.Thread(target=go_on, daemon=True).start()
    return os.getpid()


@jobs.job("work-beside-a-thread", Order, profile=Profile.COMPUTE)
def work_beside_a_thread(context: ComputeContext, order: Order) -> list[int]:
    """Work in the process where the thread of an earlier job still runs."""
    refused = Leftover.refused.wait(order.number)
    quote = context.read(price, order.number)
    Leftover.ends.set()
    return [os.getpid(), int(refused), cast("int", quote["number"])]
