"""Prometheus metrics. No label carries a tenant, key id or request content."""

from prometheus_client import Counter, Gauge, Histogram

LAT_BUCKETS = (0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30)

REQUESTS = Counter(
    "gateway_requests_total", "Requests by route, model and status", ["route", "model", "status"]
)
LATENCY = Histogram(
    "gateway_request_seconds", "End-to-end request latency", ["route", "model"], buckets=LAT_BUCKETS
)
UPSTREAM = Histogram(
    "gateway_upstream_seconds",
    "gRPC call latency by model version",
    ["model", "version"],
    buckets=LAT_BUCKETS,
)
UPSTREAM_RESULTS = Counter(
    "gateway_upstream_total", "gRPC call outcomes by model version", ["model", "version", "outcome"]
)
CANARY_FALLBACKS = Counter("gateway_canary_fallback_total", "Canary failures retried on stable", ["model"])
RATE_LIMITED = Counter("gateway_rate_limited_total", "Requests rejected by the rate limiter", ["tier"])
RATELIMIT_FAIL_OPEN = Counter(
    "gateway_ratelimit_fail_open_total", "Requests let through because Redis was down"
)
OVERLOADED = Counter("gateway_overloaded_total", "Requests rejected by admission control", ["tier"])
QUEUE_WAIT = Histogram(
    "gateway_queue_wait_seconds", "Time spent waiting for an upstream slot", ["tier"], buckets=LAT_BUCKETS
)
INFLIGHT = Gauge("gateway_inflight", "Upstream calls in flight")
QUEUED = Gauge("gateway_queued", "Requests waiting for an upstream slot")
WS_CONNECTIONS = Gauge("gateway_ws_connections", "Open WebSocket connections")
BREAKER_STATE = Gauge("gateway_breaker_state", "0 closed, 1 half-open, 2 open", ["target"])
USAGE_DROPPED = Counter("gateway_usage_events_dropped_total", "Usage events not delivered to Kafka")
USAGE_SENT = Counter("gateway_usage_events_total", "Usage events handed to Kafka")
JOBS_ENQUEUED = Counter("gateway_jobs_enqueued_total", "Async jobs enqueued", ["lane"])
