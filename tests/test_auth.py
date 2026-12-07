import pytest

from infergate.gateway.auth import Authenticator, AuthError, extract_key, generate_key, hash_secret, parse_key


class FakePG:
    def __init__(self):
        self.rows = {}
        self.queries = 0

    async def fetchrow(self, q, key_id):
        self.queries += 1
        return self.rows.get(key_id)

    async def execute(self, q, *args):
        if q.startswith("INSERT"):
            key_id, h, tenant, tier, scopes = args
            self.rows[key_id] = {
                "id": key_id,
                "secret_hash": h,
                "tenant": tenant,
                "tier": tier,
                "scopes": scopes,
                "revoked": False,
            }
            return "INSERT 0 1"
        if q.startswith("UPDATE"):
            row = self.rows.get(args[0])
            if row:
                row["revoked"] = True
            return f"UPDATE {1 if row else 0}"


def test_key_roundtrip():
    key_id, secret, full = generate_key()
    assert parse_key(full) == (key_id, secret)


@pytest.mark.parametrize(
    "bad", ["", "ig_", "sk_abcdefabcdef_x", "ig_ABCDEFABCDEF_x", "ig_abc_x", "ig_abcdefabcdef_"]
)
def test_malformed_keys_rejected(bad):
    with pytest.raises(AuthError):
        parse_key(bad)


def test_extract_key():
    assert extract_key("Bearer ig_x", None) == "ig_x"
    assert extract_key(None, "ig_y") == "ig_y"
    with pytest.raises(AuthError):
        extract_key("Basic abc", None)


def test_hash_depends_on_pepper():
    assert hash_secret("s", "a") != hash_secret("s", "b")


async def test_authenticate_cache_and_revoke(redis):
    pg = FakePG()
    auth = Authenticator(pg, redis, "pepper")
    key_id, full = await auth.create_key("acme", "pro", ["infer"])
    p = await auth.authenticate(full)
    assert (p.tenant, p.tier, p.scopes) == ("acme", "pro", ("infer",))
    await auth.authenticate(full)
    assert pg.queries == 1  # second lookup served from Redis
    with pytest.raises(AuthError):
        await auth.authenticate(full[:-1] + ("A" if full[-1] != "A" else "B"))
    assert await auth.revoke(key_id)
    with pytest.raises(AuthError, match="revoked"):
        await auth.authenticate(full)


async def test_unknown_key_is_negatively_cached(redis):
    pg = FakePG()
    auth = Authenticator(pg, redis, "pepper")
    _, _, full = generate_key()
    for _ in range(3):
        with pytest.raises(AuthError):
            await auth.authenticate(full)
    assert pg.queries == 1


async def test_auth_survives_redis_outage(redis):
    from redis.exceptions import ConnectionError as RedisConnectionError

    pg = FakePG()
    auth = Authenticator(pg, redis, "pepper")
    _, full = await auth.create_key("acme", "pro", ["infer"])

    async def down(*a, **k):
        raise RedisConnectionError("down")

    redis.get = down
    redis.set = down
    p = await auth.authenticate(full)  # falls back to Postgres
    assert p.tenant == "acme"
