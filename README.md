# InferGate

A low-latency, multi-model **inference API gateway**: the layer between API customers and ML model servers.
It authenticates and rate-limits callers, prioritises them by tier, routes each request to a model worker
over **gRPC**, streams tokens back over **WebSockets**, rolls new model versions out as **canaries** behind
feature flags, and records every request for usage analytics.

```
             HTTP / WebSocket                                 gRPC (HTTP/2, deadlines)
 client ───────────────────────►  FastAPI gateway  ─────────────────────────────►  model workers
          API key  (Bearer / X-API-Key)   │  │  │                                 stable v1 ┐ split by
                                          │  │  │                                 canary v2 ┘ Redis flag
           auth cache, token buckets,     │  │  └──► Kafka usage.events ──► sink ──► ClickHouse ──► /v1/usage
           canary flags, job streams ─► Redis│
                          API keys ─► Postgres
                                             └──► Prometheus metrics, OpenTelemetry traces (Jaeger)
       async jobs:  POST /v1/jobs ──► Redis Streams (high | low lane) ──► job runner ──► workers
```

## What it does

| Area | Implementation |
|---|---|
| **APIs** | `POST /v1/infer` (JSON), `WS /v1/stream` (token streaming, many requests per connection), `POST/GET /v1/jobs` (async), `GET /v1/usage`, admin routes for keys and flags |
| **Protocols** | HTTP/1.1, WebSockets, gRPC to workers (unary and server streaming, pooled HTTP/2 channels, keepalive, per-call deadlines, standard gRPC health service) |
| **Auth** | API keys `ig_<id>_<secret>`. Postgres stores only an HMAC-SHA256 of the secret with a server-side pepper; lookups are cached in Redis, including misses, so bad-key floods don't reach Postgres. Revocation takes effect immediately. Scopes (`infer`, `admin`). If Redis fails, auth falls back to Postgres |
| **Rate limiting** | Token bucket in one atomic Redis Lua script, shared by every gateway replica, clock from Redis `TIME`. Per-tier rate/burst, `429` + `Retry-After`, `X-RateLimit-*` headers. Fails open (and alerts) if Redis is down |
| **Prioritisation** | Admission control caps in-flight upstream calls per gateway; when saturated, waiters queue by tier (internal > pro > free), FIFO within a tier, and freed slots go straight to the next waiter. Overflow gets `503` + `Retry-After` |
| **Async jobs** | Redis Streams, one stream per priority lane, consumer groups, at-least-once (ack after the result is stored), `XAUTOCLAIM` for jobs a crashed runner left behind, dead-letter stream after 3 attempts. Tenant-isolated lookups |
| **Usage analytics** | Each request emits an event to Kafka without blocking the request (20 ms linger; a broker outage drops and counts events instead of adding latency). A sink batches into ClickHouse (`ReplacingMergeTree` keyed by event id, so redelivery is idempotent); `/v1/usage` returns per-model requests, errors, p50/p95/p99 and tokens for the caller's tenant |
| **Canary rollouts** | `flag:canary:<model>` in Redis sets the canary share; sticky per key (hash bucketing). A failing canary call is retried on stable, so users don't see the canary's errors; a per-target circuit breaker stops sending to a broken canary. `scripts/canary_controller.py` steps 5 → 25 → 50 → 100 % and rolls back automatically when Prometheus shows the canary's error rate or p95 latency worse than stable |
| **Fault tolerance** | Deadlines on every gRPC call, retry-on-stable for canary failures, breakers, fail-open limiter, graceful worker drain, zero-downtime gateway rollouts (preStop drain sends `Connection: close` so keep-alive clients move to other pods first) |
| **Observability** | Prometheus metrics (request/upstream latency by version, status, rate-limited, overloaded, queue wait, in-flight, breaker state, WebSockets, usage pipeline, jobs), 6 alert rules, provisioned Grafana dashboard, OpenTelemetry traces across gateway → gRPC → worker (10 % parent-based sampling) |
| **Deployment** | One image, four entrypoints. Docker Compose for the full stack; Kubernetes manifests with HPA, PDB, gRPC probes, headless Services for client-side gRPC load balancing, non-root read-only containers; overlays for **kind** and **Azure AKS**; Bicep for AKS, ACR, Azure Cache for Redis, PostgreSQL Flexible Server and Event Hubs (Kafka endpoint, SASL_SSL supported); GitHub Actions for CI and AKS deploys |

Models: the worker serves `text-gen` (streaming) and `classify`. The default `stub` backend is deterministic with
configurable per-token latency, for load and rollout testing without GPUs; the `openai` backend calls any
OpenAI-compatible server (vLLM, Ollama, Groq, ...) through the OpenAI SDK and streams real tokens.

## Measured results

On an Apple M4 laptop (Docker Desktop, 10 CPUs), stub model with zero model latency, so the numbers measure
the gateway path: auth, Redis rate limit, admission, gRPC, Kafka usage event, metrics, tracing. Load is
generated from inside the Docker network by `scripts/loadtest.py`, across several client processes (one Python
client process tops out near 800 req/s and would otherwise be what gets measured).

| Test | Result |
|---|---|
| HTTP `/v1/infer`, **one** gateway process, 60 connections, 20 s | **~1,450 req/s**, p50 31 ms, p95 95 ms, p99 215 ms, **0 errors** |
| WebSocket streaming, 200 concurrent connections, 20 s | **~1,510 streams/s**, time-to-first-token p50 33 ms / p95 77 ms, **0 errors** |
| Tracing at 100 % vs 10 % sampling | 1,130 → 1,450 req/s (+28 %) |
| Healthy canary under load | promoted 5 → 25 → 50 → 100 % in 60 s, 0 errors |
| Bad canary (30 % of calls fail) under load | **rolled back at 5 % within 10 s**; 44,157 client requests, **0 client errors** (≈150 canary failures retried on stable) |
| Two rolling restarts of the gateway on kind under load | 178,995 requests, **0 connection errors** (3 resets before the drain hook was added) |
| End-to-end smoke test | 22/22 on Docker Compose, 20/20 on kind (2 gateway replicas: the rate limit holds across replicas) |
| Unit tests | 36 |


## Project layout

```
infergate/gateway/    FastAPI app, auth, rate limiter, priority admission, routing + canary, gRPC client, usage, jobs
infergate/worker/     gRPC model worker (stub and OpenAI-compatible backends)
infergate/jobrunner/  Redis Streams consumer for async jobs
infergate/usage_sink/ Kafka -> ClickHouse batch writer
proto/                gRPC service definition
db/                   Postgres and ClickHouse schemas
docker/               Dockerfile, Compose stack, Prometheus rules, Grafana dashboard
deploy/k8s/           Kustomize base + kind and AKS overlays
infra/azure/          Bicep for AKS, ACR, Redis, Postgres, Event Hubs
scripts/              key creation, smoke test, load test, canary controller
tests/                unit tests
```

## Run it

```bash
make install          # Python 3.11 venv
make up               # full stack (first build pulls images)
make seed             # dev API keys -> .keys.json (gitignored)
make smoke            # end-to-end checks
make load             # HTTP load      make load-ws    # 200 WebSocket streams
make canary           # progressive rollout under load
make bad-canary canary  # canary failing 30 % of calls: watch it roll back
make test             # unit tests, no services needed
```

| Service | Address |
|---|---|
| Gateway | http://127.0.0.1:8080 (`/docs`, `/metrics`, `/readyz`) |
| Grafana | http://127.0.0.1:13000 (dashboard "InferGate") |
| Prometheus | http://127.0.0.1:19090 (alerts at `/alerts`) |
| Jaeger | http://127.0.0.1:16686 |

```bash
KEY=$(python -c "import json;print(json.load(open('.keys.json'))['pro'])")
curl -s localhost:8080/v1/infer -H "Authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"model":"text-gen","input":"hello world","max_tokens":16}'
```

Kubernetes: `make kind-up`, then create keys with
`kubectl -n infergate exec deploy/gateway -- python scripts/create_key.py --tenant me --tier pro`;
the gateway is on http://127.0.0.1:18080.

Azure: `az deployment group create -g <rg> -f infra/azure/main.bicep -p pgAdminPassword=...`, then the
`deploy-aks` workflow. For Event Hubs set `KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_USERNAME=$ConnectionString`,
`KAFKA_SASL_PASSWORD=<connection string>`.
