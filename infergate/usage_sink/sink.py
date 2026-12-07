"""Kafka -> ClickHouse usage sink.

Batches up to ``BATCH_MAX`` events or ``BATCH_MS`` milliseconds, inserts them in one ClickHouse
insert, then commits the Kafka offsets. A crash between insert and commit re-delivers the batch;
``usage_events`` is a ReplacingMergeTree keyed by ``event_id``, so the duplicates collapse.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
from datetime import UTC, datetime

import clickhouse_connect
from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, Histogram, start_http_server

from infergate.config import Settings, kafka_client_kwargs

log = logging.getLogger("usage-sink")

BATCH_MAX = int(os.environ.get("SINK_BATCH_MAX", "2000"))
BATCH_MS = int(os.environ.get("SINK_BATCH_MS", "1000"))
COLUMNS = [
    "event_id",
    "ts",
    "tenant",
    "key_id",
    "tier",
    "route",
    "model",
    "version",
    "status",
    "latency_ms",
    "queue_ms",
    "input_tokens",
    "output_tokens",
]
ROWS = Counter("usage_sink_rows_total", "Rows inserted into ClickHouse")
BAD = Counter("usage_sink_bad_events_total", "Events that could not be parsed")
INSERT_SECONDS = Histogram("usage_sink_insert_seconds", "ClickHouse insert latency")


def to_row(event: dict) -> list:
    return [
        str(event["event_id"]),
        datetime.fromtimestamp(float(event["ts"]), tz=UTC),
        str(event["tenant"]),
        str(event.get("key_id", "")),
        str(event.get("tier", "")),
        str(event.get("route", "")),
        str(event["model"]),
        str(event.get("version", "")),
        int(event["status"]),
        float(event["latency_ms"]),
        float(event.get("queue_ms", 0)),
        int(event.get("input_tokens", 0)),
        int(event.get("output_tokens", 0)),
    ]


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings()
    start_http_server(int(os.environ.get("SINK_METRICS_PORT", "9102")))
    ch = await clickhouse_connect.get_async_client(dsn=settings.clickhouse_url)
    consumer = AIOKafkaConsumer(
        settings.usage_topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id="usage-sink",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=BATCH_MAX,
        **kafka_client_kwargs(settings),
    )
    for attempt in range(30):
        try:
            await consumer.start()
            break
        except Exception:
            log.warning("kafka not ready (attempt %d)", attempt + 1)
            await asyncio.sleep(2)
    else:
        raise SystemExit("kafka unreachable")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    log.info("usage sink consuming %s", settings.usage_topic)
    try:
        while not stop.is_set():
            batches = await consumer.getmany(timeout_ms=BATCH_MS, max_records=BATCH_MAX)
            rows = []
            for records in batches.values():
                for rec in records:
                    try:
                        rows.append(to_row(json.loads(rec.value)))
                    except (ValueError, KeyError, TypeError):
                        BAD.inc()
            if rows:
                with INSERT_SECONDS.time():
                    await ch.insert("usage_events", rows, column_names=COLUMNS)
                ROWS.inc(len(rows))
            if batches:
                await consumer.commit()
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(main())
