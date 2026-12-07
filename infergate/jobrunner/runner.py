"""Consumes async jobs from Redis Streams (high lane before low) and runs them through the workers.

* Consumer group: run several replicas and each job goes to exactly one of them.
* At-least-once: a job is XACKed only after its result is stored. Jobs left pending by a crashed
  runner are reclaimed with XAUTOCLAIM after ``CLAIM_IDLE_MS``.
* Poison jobs: after ``MAX_ATTEMPTS`` they are moved to the ``jobs:dead`` stream.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import socket
import time

import redis.asyncio as aioredis
from prometheus_client import Counter, Histogram, start_http_server

from infergate.config import Settings, kafka_client_kwargs
from infergate.gateway import jobs
from infergate.gateway.inference import CallContext, InferenceService, UpstreamError
from infergate.gateway.priority import PriorityLimiter
from infergate.gateway.routing import Router
from infergate.gateway.usage import UsagePublisher
from infergate.gateway.worker_client import WorkerPool

log = logging.getLogger("jobrunner")

MAX_ATTEMPTS = 3
CLAIM_IDLE_MS = 30_000
JOBS_DONE = Counter("jobrunner_jobs_total", "Jobs finished", ["lane", "outcome"])
JOB_WAIT = Histogram(
    "jobrunner_queue_seconds",
    "Enqueue to start",
    ["lane"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60),
)


class Runner:
    def __init__(self, redis: aioredis.Redis, svc: InferenceService, consumer: str, concurrency: int):
        self.redis = redis
        self.svc = svc
        self.consumer = consumer
        self.sem = asyncio.Semaphore(concurrency)
        self.tasks: set[asyncio.Task] = set()

    async def handle(self, lane: str, msg_id: str, fields: dict) -> None:
        job_id = fields["job_id"]
        key = jobs.job_key(job_id)
        JOB_WAIT.labels(lane=lane).observe(
            max(0.0, time.time() - float(fields.get("enqueued_at", time.time())))
        )
        await self.redis.hset(key, "status", "running")
        ctx = CallContext(fields["tenant"], fields["key_id"], fields["tier"], "job", job_id)
        try:
            result = await self.svc.infer(ctx, fields["model"], fields["input"], int(fields["max_tokens"]))
            await self.redis.hset(key, mapping={"status": "succeeded", "result": json.dumps(result)})
            outcome = "succeeded"
        except UpstreamError as exc:
            if exc.status < 500:
                await self.redis.hset(key, mapping={"status": "failed", "error": exc.message})
                outcome = "failed"
            else:
                attempts = await self.redis.hincrby(key, "attempts", 1)
                if attempts < MAX_ATTEMPTS:
                    await self.redis.hset(key, "status", "queued")
                    return  # not acked: reclaimed and retried after CLAIM_IDLE_MS
                await self.redis.hset(key, mapping={"status": "failed", "error": exc.message})
                await self.redis.xadd(jobs.DEAD_LETTER, fields, maxlen=10_000, approximate=True)
                outcome = "dead_lettered"
        await self.redis.xack(lane, jobs.GROUP, msg_id)
        await self.redis.xdel(lane, msg_id)
        JOBS_DONE.labels(lane=lane, outcome=outcome).inc()

    def spawn(self, lane: str, msg_id: str, fields: dict) -> None:
        async def run():
            try:
                await self.handle(lane, msg_id, fields)
            except Exception:
                log.exception("job %s crashed; it will be reclaimed", fields.get("job_id"))
            finally:
                self.sem.release()

        task = asyncio.create_task(run())
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def reclaim(self) -> None:
        for lane in jobs.LANES:
            _, claimed, _ = await self.redis.xautoclaim(
                lane, jobs.GROUP, self.consumer, CLAIM_IDLE_MS, "0-0", count=50
            )
            for msg_id, fields in claimed:
                if fields:
                    await self.sem.acquire()
                    self.spawn(lane, msg_id, fields)

    async def run(self, stop: asyncio.Event) -> None:
        for i in range(30):  # wait for Redis at startup instead of crash-looping
            try:
                await jobs.ensure_groups(self.redis)
                break
            except (aioredis.ConnectionError, OSError):
                log.warning("redis not ready, retrying (%d/30)", i + 1)
                await asyncio.sleep(1)
        last_reclaim = 0.0
        while not stop.is_set():
            if time.monotonic() - last_reclaim > 10:
                await self.reclaim()
                last_reclaim = time.monotonic()
            free = self.sem._value  # read capacity so we never take more than we can run
            if free == 0:
                await asyncio.sleep(0.01)
                continue
            # High lane first: only read the low lane when the high lane has nothing new.
            resp = await self.redis.xreadgroup(jobs.GROUP, self.consumer, {jobs.LANES[0]: ">"}, count=free)
            if not resp:
                resp = await self.redis.xreadgroup(
                    jobs.GROUP,
                    self.consumer,
                    {jobs.LANES[0]: ">", jobs.LANES[1]: ">"},
                    count=free,
                    block=1000,
                )
            for lane, messages in resp or []:
                for msg_id, fields in messages:
                    await self.sem.acquire()
                    self.spawn(lane, msg_id, fields)
        if self.tasks:
            await asyncio.wait(self.tasks, timeout=15)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings()
    redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    usage = UsagePublisher(settings.kafka_bootstrap, settings.usage_topic, kafka_client_kwargs(settings))
    usage.start()
    pool = WorkerPool()
    svc = InferenceService(
        Router(settings.routes, redis, settings.flag_cache_ttl_s),
        pool,
        PriorityLimiter(settings.max_inflight),
        usage,
        60.0,
        settings.upstream_timeout_s,
    )
    start_http_server(int(os.environ.get("JOBRUNNER_METRICS_PORT", "9101")))
    runner = Runner(
        redis, svc, f"{socket.gethostname()}-{os.getpid()}", int(os.environ.get("JOB_CONCURRENCY", "32"))
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    log.info("job runner %s started", runner.consumer)
    await runner.run(stop)
    await usage.stop()
    await pool.close()
    await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
