"""Model routing with canary releases behind Redis feature flags, plus per-target circuit breakers.

``flag:canary:<model>`` holds the percentage (0-100) of callers sent to the canary pool. Assignment
is sticky: a key always lands in the same bucket for a given model, so one user does not flip
between versions mid-session. Flags are cached in-process for a couple of seconds so routing costs
no Redis round trip on the hot path.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from infergate.gateway import metrics

FLAG_PREFIX = "flag:canary:"


def bucket_of(model: str, key_id: str) -> int:
    digest = hashlib.sha1(f"{model}:{key_id}".encode()).hexdigest()
    return int(digest[:8], 16) % 100


class CircuitBreaker:
    """Opens after ``threshold`` consecutive failures; lets one probe through after ``cooldown_s``."""

    def __init__(self, threshold: int = 5, cooldown_s: float = 10.0, clock=time.monotonic):
        self.threshold = threshold
        self.cooldown_s = cooldown_s
        self.clock = clock
        self.failures = 0
        self.opened_at: float | None = None

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        if self.clock() - self.opened_at >= self.cooldown_s:
            return "half_open"
        return "open"

    def allow(self) -> bool:
        return self.state != "open"

    def record_success(self) -> None:
        self.failures = 0
        self.opened_at = None

    def record_failure(self) -> None:
        self.failures += 1
        if self.failures >= self.threshold or self.state == "half_open":
            self.opened_at = self.clock()


@dataclass(frozen=True)
class Route:
    model: str
    target: str
    version: str  # "stable" or "canary"


class UnknownModel(Exception):
    pass


class Router:
    def __init__(
        self, routes: dict, redis: aioredis.Redis | None, flag_ttl_s: float = 2.0, clock=time.monotonic
    ):
        self.routes = routes
        self.redis = redis
        self.flag_ttl_s = flag_ttl_s
        self.clock = clock
        self._flags: dict[str, tuple[float, int]] = {}
        self.breakers: dict[str, CircuitBreaker] = {}

    def models(self) -> list[str]:
        return sorted(self.routes)

    def breaker(self, target: str) -> CircuitBreaker:
        if target not in self.breakers:
            self.breakers[target] = CircuitBreaker()
        return self.breakers[target]

    async def canary_percent(self, model: str) -> int:
        cached = self._flags.get(model)
        now = self.clock()
        if cached and now - cached[0] < self.flag_ttl_s:
            return cached[1]
        pct = cached[1] if cached else 0
        if self.redis is not None:
            try:
                raw = await self.redis.get(FLAG_PREFIX + model)
                pct = max(0, min(100, int(raw))) if raw is not None else 0
            except (RedisError, ValueError):
                pass  # keep the last known value
        self._flags[model] = (now, pct)
        return pct

    async def set_canary_percent(self, model: str, pct: int) -> None:
        if model not in self.routes:
            raise UnknownModel(model)
        if not 0 <= pct <= 100:
            raise ValueError("canary_percent must be 0-100")
        await self.redis.set(FLAG_PREFIX + model, pct)
        self._flags[model] = (self.clock(), pct)

    def stable(self, model: str) -> Route:
        if model not in self.routes:
            raise UnknownModel(model)
        return Route(model, self.routes[model]["stable"], "stable")

    async def choose(self, model: str, key_id: str) -> Route:
        stable = self.stable(model)
        canary_target = self.routes[model].get("canary")
        if not canary_target:
            return stable
        pct = await self.canary_percent(model)
        if pct > 0 and bucket_of(model, key_id) < pct:
            br = self.breaker(canary_target)
            metrics.BREAKER_STATE.labels(target=canary_target).set(
                {"closed": 0, "half_open": 1, "open": 2}[br.state]
            )
            if br.allow():
                return Route(model, canary_target, "canary")
        return stable
