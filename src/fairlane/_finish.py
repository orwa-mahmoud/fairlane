"""Waiting for work that must not be abandoned half way."""

import asyncio


async def finish[T](work: asyncio.Future[T]) -> T:
    """Await ``work`` to its end even when the caller is cancelled, then pass the cancellation on.

    Blocking work on a thread cannot be interrupted. A caller that left early would hand on a
    connection or a process that is still in use.
    """
    try:
        return await asyncio.shield(work)
    except asyncio.CancelledError:
        while not work.done():
            try:
                await asyncio.wait([work])
            except asyncio.CancelledError:
                continue  # Cancelled again. The first cancellation is raised below.
        if not work.cancelled():
            work.exception()  # Mark an error as seen, because the cancellation replaces it.
        raise
