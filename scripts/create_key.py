"""Create an API key directly in Postgres (bootstrap: the first admin key can't come from the API).

python scripts/create_key.py --tenant acme --tier pro --scopes infer
python scripts/create_key.py --seed      # admin + pro + free dev keys into .keys.json
"""

import argparse
import asyncio
import json
import os
from pathlib import Path

import asyncpg

from infergate.config import Settings
from infergate.gateway.auth import generate_key, hash_secret


async def create(pg, pepper, tenant, tier, scopes):
    key_id, secret, full = generate_key()
    await pg.execute(
        "INSERT INTO api_keys (id, secret_hash, tenant, tier, scopes) VALUES ($1,$2,$3,$4,$5)",
        key_id,
        hash_secret(secret, pepper),
        tenant,
        tier,
        scopes,
    )
    return full


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tenant")
    ap.add_argument("--tier", default="free")
    ap.add_argument("--scopes", default="infer")
    ap.add_argument("--seed", action="store_true")
    args = ap.parse_args()
    s = Settings()
    pg = await asyncpg.connect(s.postgres_dsn)
    try:
        if args.seed:
            keys = {
                "admin": await create(pg, s.key_pepper, "ops", "internal", ["infer", "admin"]),
                "pro": await create(pg, s.key_pepper, "acme", "pro", ["infer"]),
                "pro_other_tenant": await create(pg, s.key_pepper, "globex", "pro", ["infer"]),
                "free": await create(pg, s.key_pepper, "hobbyist", "free", ["infer"]),
            }
            # One internal key per load-test process (so the per-key limit is not what gets measured),
            # and many pro keys so traffic spreads across the sticky canary buckets.
            keys["loadtest_keys"] = [
                await create(pg, s.key_pepper, f"load{i}", "internal", ["infer"]) for i in range(8)
            ]
            keys["rollout_keys"] = [
                await create(pg, s.key_pepper, f"rollout{i % 20}", "pro", ["infer"]) for i in range(200)
            ]
            path = Path(os.environ.get("KEYS_FILE", ".keys.json"))
            path.write_text(json.dumps(keys, indent=2))
            path.chmod(0o600)
            print(f"wrote dev keys to {path}")
        else:
            print(await create(pg, s.key_pepper, args.tenant, args.tier, args.scopes.split(",")))
    finally:
        await pg.close()


if __name__ == "__main__":
    asyncio.run(main())
