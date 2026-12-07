"""Priority admission control.

Caps the number of in-flight upstream calls per gateway process. When the cap is reached, callers
wait in a priority queue (lower priority number first, FIFO within a priority) for up to a timeout,
then get rejected. A freed slot is handed straight to the next waiter, so a burst of low-priority
traffic cannot starve higher tiers.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
from contextlib import asynccontextmanager


class Overloaded(Exception):
    pass


class PriorityLimiter:
    def __init__(self, limit: int):
        if limit < 1:
            raise ValueError("limit must be >= 1")
        self.limit = limit
        self.inflight = 0
        self._waiters: list[tuple[int, int, asyncio.Future]] = []
        self._seq = itertools.count()

    @property
    def queued(self) -> int:
        return sum(1 for _, _, f in self._waiters if not f.done())

    async def acquire(self, priority: int, timeout: float) -> None:
        if self.inflight < self.limit and self.queued == 0:
            self.inflight += 1
            return
        fut = asyncio.get_running_loop().create_future()
        heapq.heappush(self._waiters, (priority, next(self._seq), fut))
        try:
            await asyncio.wait_for(asyncio.shield(fut), timeout)
        except BaseException as exc:
            if fut.done() and not fut.cancelled():
                # The slot was handed to us just as we gave up: keep it if we only timed out.
                if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
                    return
                self.release()
            else:
                fut.cancel()
            if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
                raise Overloaded() from None
            raise

    def release(self) -> None:
        while self._waiters:
            _, _, fut = heapq.heappop(self._waiters)
            if not fut.done():
                fut.set_result(True)  # transfer the slot; inflight is unchanged
                return
        self.inflight -= 1

    @asynccontextmanager
    async def slot(self, priority: int, timeout: float):
        await self.acquire(priority, timeout)
        try:
            yield
        finally:
            self.release()
