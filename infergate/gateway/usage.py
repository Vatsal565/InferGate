"""Fire-and-forget usage events to Kafka.

The request path never waits on Kafka: events go into the producer's batch (20 ms linger) and a
broker outage drops events (counted) instead of adding latency or failing requests.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaProducer

from infergate.gateway import metrics

log = logging.getLogger(__name__)


class UsagePublisher:
    def __init__(self, bootstrap: str, topic: str, client_kwargs: dict | None = None):
        self.bootstrap = bootstrap
        self.client_kwargs = client_kwargs or {}
        self.topic = topic
        self._producer: AIOKafkaProducer | None = None
        self._task: asyncio.Task | None = None

    @property
    def ready(self) -> bool:
        return self._producer is not None

    def start(self) -> None:
        if self.bootstrap:
            self._task = asyncio.create_task(self._connect())

    async def _connect(self) -> None:
        delay = 1.0
        while True:
            producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap,
                linger_ms=20,
                acks=1,
                compression_type=os.environ.get("KAFKA_COMPRESSION", "gzip") or None,
                value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode(),
                key_serializer=lambda k: k.encode(),
                **self.client_kwargs,
            )
            try:
                await producer.start()
                self._producer = producer
                log.info("usage publisher connected to %s", self.bootstrap)
                return
            except Exception:
                await producer.stop()
                log.warning("kafka not reachable, retrying in %.0fs", delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)

    def publish(self, event: dict) -> None:
        if self._producer is None:
            metrics.USAGE_DROPPED.inc()
            return
        try:
            fut = asyncio.ensure_future(self._producer.send(self.topic, event, key=event["tenant"]))
            fut.add_done_callback(_on_sent)
        except Exception:
            metrics.USAGE_DROPPED.inc()

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
        if self._producer:
            await self._producer.stop()


def _on_sent(fut: asyncio.Future) -> None:
    if fut.cancelled() or fut.exception() is not None:
        metrics.USAGE_DROPPED.inc()
    else:
        metrics.USAGE_SENT.inc()
