"""Distributed token-bucket rate limiter in a single atomic Redis Lua script.

Every gateway replica shares the same buckets, and the clock comes from Redis (``TIME``) so replicas
with skewed clocks agree. If Redis is unreachable the limiter fails open (and counts it), so a Redis
blip degrades rate limiting rather than taking the API down.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from infergate.gateway import metrics

log = logging.getLogger(__name__)

TOKEN_BUCKET_LUA = """
local key   = KEYS[1]
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost  = tonumber(ARGV[3])
local t     = redis.call('TIME')
local now   = tonumber(t[1]) + tonumber(t[2]) / 1000000
local data  = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])
if tokens == nil then
  tokens = burst
  ts = now
end
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate)
local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = (cost - tokens) / rate
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, math.ceil(burst / rate * 1000) + 1000)
return {allowed, tostring(tokens), tostring(retry_after)}
"""


@dataclass(frozen=True)
class Decision:
    allowed: bool
    remaining: float
    retry_after_s: float


class TokenBucketLimiter:
    def __init__(self, redis: aioredis.Redis):
        self._script = redis.register_script(TOKEN_BUCKET_LUA)

    async def check(self, bucket: str, rate: float, burst: int, cost: int = 1) -> Decision:
        try:
            allowed, remaining, retry = await self._script(keys=[f"rl:{bucket}"], args=[rate, burst, cost])
        except RedisError:
            log.warning("rate limiter unavailable, failing open", exc_info=True)
            metrics.RATELIMIT_FAIL_OPEN.inc()
            return Decision(True, float(burst), 0.0)
        return Decision(bool(int(allowed)), float(remaining), float(retry))
