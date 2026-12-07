CREATE TABLE IF NOT EXISTS usage_events
(
    event_id      String,
    ts            DateTime64(3, 'UTC'),
    tenant        LowCardinality(String),
    key_id        String,
    tier          LowCardinality(String),
    route         LowCardinality(String),
    model         LowCardinality(String),
    version       LowCardinality(String),
    status        UInt16,
    latency_ms    Float64,
    queue_ms      Float64,
    input_tokens  UInt32,
    output_tokens UInt32
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant, model, ts, event_id)
TTL toDateTime(ts) + INTERVAL 90 DAY;
