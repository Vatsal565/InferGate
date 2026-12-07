"""API-key authentication.

Keys look like ``ig_<key_id>_<secret>``. Postgres stores only an HMAC-SHA256 of the secret
(peppered with a server-side value), so a database leak does not leak usable keys. Lookups are
cached in Redis, including misses, so a flood of bad keys does not reach Postgres.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import secrets
from dataclasses import dataclass

import asyncpg
import redis.asyncio as aioredis
from redis.exceptions import RedisError

from infergate.config import TIERS

KEY_PREFIX = "ig"


class AuthError(Exception):
    """Missing, malformed, unknown or revoked key. The message is safe to return to clients."""


@dataclass(frozen=True)
class Principal:
    key_id: str
    tenant: str
    tier: str
    scopes: tuple[str, ...]

    def has_scope(self, scope: str) -> bool:
        return scope in self.scopes


def generate_key() -> tuple[str, str, str]:
    """Return (key_id, secret, full_key)."""
    key_id = secrets.token_hex(6)
    secret = secrets.token_urlsafe(24)
    return key_id, secret, f"{KEY_PREFIX}_{key_id}_{secret}"


def parse_key(raw: str) -> tuple[str, str]:
    parts = raw.strip().split("_", 2)
    if len(parts) != 3 or parts[0] != KEY_PREFIX or not parts[1] or not parts[2]:
        raise AuthError("invalid api key")
    if len(parts[1]) != 12 or any(c not in "0123456789abcdef" for c in parts[1]):
        raise AuthError("invalid api key")
    return parts[1], parts[2]


def hash_secret(secret: str, pepper: str) -> str:
    return hmac.new(pepper.encode(), secret.encode(), hashlib.sha256).hexdigest()


def extract_key(authorization: str | None, x_api_key: str | None) -> str:
    if x_api_key:
        return x_api_key
    if authorization and authorization.lower().startswith("bearer "):
        return authorization[7:]
    raise AuthError("missing api key")


class Authenticator:
    def __init__(self, pg: asyncpg.Pool, redis: aioredis.Redis, pepper: str, cache_ttl_s: int = 60):
        self.pg = pg
        self.redis = redis
        self.pepper = pepper
        self.cache_ttl_s = cache_ttl_s

    @staticmethod
    def _cache_key(key_id: str) -> str:
        return f"apikey:{key_id}"

    async def _cache_get(self, key_id: str) -> str | None:
        try:
            return await self.redis.get(self._cache_key(key_id))
        except RedisError:
            return None  # cache unavailable: fall through to Postgres

    async def _cache_set(self, key_id: str, value: dict, ttl: int) -> None:
        try:
            await self.redis.set(self._cache_key(key_id), json.dumps(value), ex=ttl)
        except RedisError:
            pass

    async def _load(self, key_id: str) -> dict | None:
        cached = await self._cache_get(key_id)
        if cached is not None:
            rec = json.loads(cached)
            return None if rec.get("missing") else rec
        row = await self.pg.fetchrow(
            "SELECT id, secret_hash, tenant, tier, scopes, revoked FROM api_keys WHERE id = $1", key_id
        )
        if row is None:
            await self._cache_set(key_id, {"missing": True}, 30)
            return None
        rec = {
            "id": row["id"],
            "secret_hash": row["secret_hash"],
            "tenant": row["tenant"],
            "tier": row["tier"],
            "scopes": list(row["scopes"]),
            "revoked": row["revoked"],
        }
        await self._cache_set(key_id, rec, self.cache_ttl_s)
        return rec

    async def authenticate(self, raw_key: str) -> Principal:
        key_id, secret = parse_key(raw_key)
        rec = await self._load(key_id)
        if rec is None or not hmac.compare_digest(rec["secret_hash"], hash_secret(secret, self.pepper)):
            raise AuthError("invalid api key")
        if rec["revoked"]:
            raise AuthError("api key revoked")
        if rec["tier"] not in TIERS:
            raise AuthError("invalid api key")
        return Principal(
            key_id=rec["id"], tenant=rec["tenant"], tier=rec["tier"], scopes=tuple(rec["scopes"])
        )

    async def create_key(self, tenant: str, tier: str, scopes: list[str]) -> tuple[str, str]:
        if tier not in TIERS:
            raise ValueError(f"unknown tier {tier!r}")
        key_id, secret, full = generate_key()
        await self.pg.execute(
            "INSERT INTO api_keys (id, secret_hash, tenant, tier, scopes) VALUES ($1, $2, $3, $4, $5)",
            key_id,
            hash_secret(secret, self.pepper),
            tenant,
            tier,
            scopes,
        )
        await self.redis.delete(self._cache_key(key_id))
        return key_id, full

    async def revoke(self, key_id: str) -> bool:
        result = await self.pg.execute("UPDATE api_keys SET revoked = true WHERE id = $1", key_id)
        await self.redis.delete(self._cache_key(key_id))
        return result.endswith("1")
