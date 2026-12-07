"""Async inference jobs on Redis Streams, one stream per priority lane."""

from __future__ import annotations

import json
import time
import uuid

import redis.asyncio as aioredis

LANES = ("jobs:high", "jobs:low")
DEAD_LETTER = "jobs:dead"
GROUP = "runners"
JOB_TTL_S = 3600


def lane_for(priority: int) -> str:
    return LANES[0] if priority <= 1 else LANES[1]


def job_key(job_id: str) -> str:
    return f"job:{job_id}"


async def ensure_groups(redis: aioredis.Redis) -> None:
    for lane in LANES:
        try:
            await redis.xgroup_create(lane, GROUP, id="0", mkstream=True)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise


async def enqueue(
    redis: aioredis.Redis,
    *,
    tenant: str,
    key_id: str,
    tier: str,
    priority: int,
    model: str,
    input_text: str,
    max_tokens: int,
) -> tuple[str, str]:
    job_id = uuid.uuid4().hex
    lane = lane_for(priority)
    now = time.time()
    pipe = redis.pipeline(transaction=True)
    pipe.hset(
        job_key(job_id),
        mapping={
            "status": "queued",
            "tenant": tenant,
            "model": model,
            "lane": lane,
            "created_at": now,
        },
    )
    pipe.expire(job_key(job_id), JOB_TTL_S)
    pipe.xadd(
        lane,
        {
            "job_id": job_id,
            "tenant": tenant,
            "key_id": key_id,
            "tier": tier,
            "model": model,
            "input": input_text,
            "max_tokens": max_tokens,
            "enqueued_at": now,
        },
        maxlen=100_000,
        approximate=True,
    )
    await pipe.execute()
    return job_id, lane


async def get(redis: aioredis.Redis, job_id: str, tenant: str) -> dict | None:
    data = await redis.hgetall(job_key(job_id))
    if not data or data.get("tenant") != tenant:  # never reveal another tenant's job exists
        return None
    out = {"id": job_id, "status": data["status"], "model": data["model"], "lane": data["lane"]}
    if "result" in data:
        out["result"] = json.loads(data["result"])
    if "error" in data:
        out["error"] = data["error"]
    return out
