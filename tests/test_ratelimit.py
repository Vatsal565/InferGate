import asyncio

from redis.exceptions import ConnectionError as RedisConnectionError

from infergate.gateway.ratelimit import TokenBucketLimiter


async def test_allows_burst_then_limits(redis):
    lim = TokenBucketLimiter(redis)
    results = [await lim.check("k", rate=1, burst=5) for _ in range(7)]
    assert [r.allowed for r in results] == [True] * 5 + [False] * 2
    assert results[-1].retry_after_s > 0


async def test_refills_over_time(redis):
    lim = TokenBucketLimiter(redis)
    for _ in range(3):
        await lim.check("k", rate=20, burst=3)
    assert not (await lim.check("k", rate=20, burst=3)).allowed
    await asyncio.sleep(0.12)  # 20/s -> ~2 tokens
    assert (await lim.check("k", rate=20, burst=3)).allowed


async def test_buckets_are_per_key(redis):
    lim = TokenBucketLimiter(redis)
    for _ in range(2):
        await lim.check("a", rate=1, burst=2)
    assert not (await lim.check("a", rate=1, burst=2)).allowed
    assert (await lim.check("b", rate=1, burst=2)).allowed


async def test_fails_open_when_redis_down(redis):
    lim = TokenBucketLimiter(redis)

    async def boom(*a, **k):
        raise RedisConnectionError("down")

    lim._script = boom
    assert (await lim.check("k", rate=1, burst=1)).allowed
