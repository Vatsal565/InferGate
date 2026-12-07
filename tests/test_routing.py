from collections import Counter

import pytest

from infergate.gateway.routing import CircuitBreaker, Router, UnknownModel, bucket_of

ROUTES = {"text-gen": {"stable": "s:1", "canary": "c:1"}, "classify": {"stable": "s:1"}}


def test_bucket_is_sticky_and_uniform():
    assert bucket_of("text-gen", "abc") == bucket_of("text-gen", "abc")
    counts = Counter(bucket_of("text-gen", f"key{i}") < 10 for i in range(10_000))
    assert 0.08 < counts[True] / 10_000 < 0.12


async def test_canary_percent_routes_share(redis):
    router = Router(ROUTES, redis, flag_ttl_s=0)
    assert (await router.choose("text-gen", "k")).version == "stable"
    await router.set_canary_percent("text-gen", 30)
    versions = Counter([(await router.choose("text-gen", f"k{i}")).version for i in range(2000)])
    assert 0.25 < versions["canary"] / 2000 < 0.35
    await router.set_canary_percent("text-gen", 100)
    assert (await router.choose("text-gen", "k")).version == "canary"


async def test_model_without_canary_always_stable(redis):
    router = Router(ROUTES, redis)
    assert (await router.choose("classify", "k")).target == "s:1"


async def test_unknown_model(redis):
    router = Router(ROUTES, redis)
    with pytest.raises(UnknownModel):
        await router.choose("nope", "k")
    with pytest.raises(ValueError):
        await router.set_canary_percent("text-gen", 101)


async def test_open_breaker_sends_canary_traffic_to_stable(redis):
    router = Router(ROUTES, redis, flag_ttl_s=0)
    await router.set_canary_percent("text-gen", 100)
    br = router.breaker("c:1")
    for _ in range(br.threshold):
        br.record_failure()
    assert (await router.choose("text-gen", "k")).version == "stable"


def test_breaker_half_open_and_recovery():
    now = [0.0]
    br = CircuitBreaker(threshold=2, cooldown_s=5, clock=lambda: now[0])
    br.record_failure()
    assert br.state == "closed"
    br.record_failure()
    assert br.state == "open" and not br.allow()
    now[0] = 6
    assert br.state == "half_open" and br.allow()
    br.record_failure()  # failed probe re-opens
    assert br.state == "open"
    now[0] = 12
    br.record_success()
    assert br.state == "closed"
