import asyncio

import pytest

from infergate.gateway.priority import Overloaded, PriorityLimiter


async def test_higher_priority_served_first():
    lim = PriorityLimiter(1)
    await lim.acquire(0, 1)
    order = []

    async def waiter(prio, name):
        await lim.acquire(prio, 2)
        order.append(name)
        lim.release()

    tasks = [asyncio.create_task(waiter(2, "free-1")), asyncio.create_task(waiter(2, "free-2"))]
    await asyncio.sleep(0)
    tasks.append(asyncio.create_task(waiter(0, "internal")))
    tasks.append(asyncio.create_task(waiter(1, "pro")))
    await asyncio.sleep(0)
    lim.release()
    await asyncio.gather(*tasks)
    assert order == ["internal", "pro", "free-1", "free-2"]
    assert lim.inflight == 0


async def test_times_out_when_saturated():
    lim = PriorityLimiter(1)
    await lim.acquire(0, 1)
    with pytest.raises(Overloaded):
        await lim.acquire(1, 0.05)
    lim.release()
    assert lim.inflight == 0
    assert lim.queued == 0


async def test_cancelled_waiter_does_not_leak_slot():
    lim = PriorityLimiter(1)
    await lim.acquire(0, 1)
    t = asyncio.create_task(lim.acquire(1, 5))
    await asyncio.sleep(0)
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t
    lim.release()
    assert lim.inflight == 0
    async with lim.slot(0, 1):
        assert lim.inflight == 1
    assert lim.inflight == 0


async def test_slot_context_manager_releases_on_error():
    lim = PriorityLimiter(2)
    with pytest.raises(RuntimeError):
        async with lim.slot(0, 1):
            raise RuntimeError
    assert lim.inflight == 0
