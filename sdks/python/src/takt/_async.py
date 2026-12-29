"""Cancellation-safe deadlines for all supported Python event loops."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import TypeVar

T = TypeVar("T")


async def within(work: Awaitable[T], timeout: float | None) -> T:
    """Join the operation even when cancellation races with its completion.

    On Python 3.10 and 3.11 asyncio.wait_for can consume a cancellation when
    its child finishes in the same loop turn. Keep the waiter and child
    separate so the parent always observes cancellation.
    """
    if timeout is None:
        return await work
    task = asyncio.ensure_future(work)
    try:
        done, _ = await asyncio.wait({task}, timeout=timeout)
        if not done:
            raise asyncio.TimeoutError
    except BaseException:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    return task.result()
