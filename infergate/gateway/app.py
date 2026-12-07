"""FastAPI gateway: HTTP + WebSocket front door for the model workers."""

from __future__ import annotations

import asyncio
import logging
import math
from contextlib import asynccontextmanager
from typing import Annotated

import asyncpg
import clickhouse_connect
import redis.asyncio as aioredis
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field
from redis.exceptions import RedisError

from infergate import telemetry
from infergate.config import TIERS, Settings, kafka_client_kwargs
from infergate.gateway import jobs, metrics
from infergate.gateway.auth import Authenticator, AuthError, Principal, extract_key
from infergate.gateway.inference import CallContext, InferenceService, UpstreamError
from infergate.gateway.priority import Overloaded, PriorityLimiter
from infergate.gateway.ratelimit import TokenBucketLimiter
from infergate.gateway.routing import Router, UnknownModel
from infergate.gateway.usage import UsagePublisher
from infergate.gateway.worker_client import WorkerPool

log = logging.getLogger("gateway")
settings = Settings()


class InferBody(BaseModel):
    model: str = Field(min_length=1, max_length=64)
    input: str = Field(min_length=1, max_length=settings.max_input_chars)
    max_tokens: int = Field(default=64, ge=1, le=4096)


class FlagBody(BaseModel):
    canary_percent: int = Field(ge=0, le=100)


class KeyBody(BaseModel):
    tenant: str = Field(min_length=1, max_length=64, pattern=r"^[a-zA-Z0-9_.-]+$")
    tier: str = Field(default="free")
    scopes: list[str] = Field(default_factory=lambda: ["infer"])


async def _connect_postgres(attempts: int = 30) -> asyncpg.Pool:
    """Wait for Postgres at startup (it may come up after the gateway) instead of crash-looping."""
    for i in range(attempts):
        try:
            return await asyncpg.create_pool(settings.postgres_dsn, min_size=1, max_size=10)
        except (OSError, asyncpg.PostgresError):
            if i == attempts - 1:
                raise
            log.warning("postgres not ready, retrying (%d/%d)", i + 1, attempts)
            await asyncio.sleep(1)
    raise RuntimeError("unreachable")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if telemetry.setup_tracing("gateway"):
        telemetry.instrument_grpc_client()
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        FastAPIInstrumentor.instrument_app(app, excluded_urls="metrics,healthz,readyz")
    # Bounded pool that waits for a free connection instead of raising under bursts.
    redis = aioredis.Redis(
        connection_pool=aioredis.BlockingConnectionPool.from_url(
            settings.redis_url,
            max_connections=settings.redis_max_connections,
            timeout=1.0,
            decode_responses=True,
            socket_timeout=1.0,
            socket_connect_timeout=1.0,
            health_check_interval=15,
        )
    )
    pg = await _connect_postgres()
    usage = UsagePublisher(settings.kafka_bootstrap, settings.usage_topic, kafka_client_kwargs(settings))
    usage.start()
    pool = WorkerPool()
    router = Router(settings.routes, redis, settings.flag_cache_ttl_s)
    app.state.redis = redis
    app.state.pg = pg
    app.state.auth = Authenticator(pg, redis, settings.key_pepper, settings.key_cache_ttl_s)
    app.state.limiter = TokenBucketLimiter(redis)
    app.state.router = router
    app.state.pool = pool
    app.state.usage = usage
    app.state.svc = InferenceService(
        router,
        pool,
        PriorityLimiter(settings.max_inflight),
        usage,
        settings.queue_timeout_s,
        settings.upstream_timeout_s,
    )
    app.state.clickhouse = None
    if settings.clickhouse_url:
        try:
            app.state.clickhouse = await clickhouse_connect.get_async_client(dsn=settings.clickhouse_url)
        except Exception:
            log.warning("clickhouse not reachable; /v1/usage disabled", exc_info=True)
    try:
        await jobs.ensure_groups(redis)
    except Exception:
        log.warning("could not create job stream groups (redis down?)", exc_info=True)
    yield
    await usage.stop()
    await pool.close()
    await pg.close()
    await redis.aclose()


app = FastAPI(title="InferGate", version="0.1.0", lifespan=lifespan)


class DrainMiddleware:
    """While draining, answer every request with ``Connection: close``.

    Kubernetes runs the preStop hook (``/internal/drain``) before SIGTERM. During the drain window
    clients finish their in-flight request on this pod, then reconnect, and kube-proxy sends the new
    connection to a pod that is not terminating. Without this, a client can reuse a keep-alive
    connection at the moment uvicorn closes it during shutdown and get a connection reset.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not _drain["on"]:
            return await self.app(scope, receive, send)

        async def send_close(message):
            if message["type"] == "http.response.start":
                message["headers"] = [*message.get("headers", []), (b"connection", b"close")]
            await send(message)

        return await self.app(scope, receive, send_close)


_drain = {"on": False}
app.add_middleware(DrainMiddleware)


@app.exception_handler(UpstreamError)
async def _upstream_error(_: Request, exc: UpstreamError):
    return JSONResponse({"error": exc.message}, status_code=exc.status)


@app.exception_handler(RedisError)
async def _redis_error(_: Request, exc: RedisError):
    log.warning("redis error: %s", type(exc).__name__)
    return JSONResponse({"error": "temporarily unavailable"}, status_code=503, headers={"Retry-After": "1"})


@app.exception_handler(Overloaded)
async def _overloaded(_: Request, exc: Overloaded):
    return JSONResponse(
        {"error": "server busy, retry shortly"}, status_code=503, headers={"Retry-After": "1"}
    )


@app.exception_handler(UnknownModel)
async def _unknown_model(_: Request, exc: UnknownModel):
    return JSONResponse({"error": f"unknown model {exc.args[0]!r}"}, status_code=404)


# ----------------------------------------------------------------------------------------- auth deps


async def _authenticate(app_state, raw: str) -> Principal:
    try:
        return await app_state.auth.authenticate(raw)
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from None


async def _rate_limit(app_state, principal: Principal, response: Response | None = None) -> None:
    tier = TIERS[principal.tier]
    decision = await app_state.limiter.check(principal.key_id, tier.rate, tier.burst)
    if response is not None:
        response.headers["X-RateLimit-Limit"] = str(tier.burst)
        response.headers["X-RateLimit-Remaining"] = str(int(decision.remaining))
    if not decision.allowed:
        metrics.RATE_LIMITED.labels(tier=principal.tier).inc()
        raise HTTPException(
            status_code=429,
            detail="rate limit exceeded",
            headers={"Retry-After": str(max(1, math.ceil(decision.retry_after_s)))},
        )


async def principal_dep(
    request: Request,
    response: Response,
    authorization: Annotated[str | None, Header()] = None,
    x_api_key: Annotated[str | None, Header()] = None,
) -> Principal:
    try:
        raw = extract_key(authorization, x_api_key)
    except AuthError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from None
    principal = await _authenticate(request.app.state, raw)
    await _rate_limit(request.app.state, principal, response)
    return principal


def require_scope(scope: str):
    async def dep(principal: Annotated[Principal, Depends(principal_dep)]) -> Principal:
        if not principal.has_scope(scope):
            raise HTTPException(status_code=403, detail=f"missing scope {scope!r}")
        return principal

    return dep


Infer = Annotated[Principal, Depends(require_scope("infer"))]
Admin = Annotated[Principal, Depends(require_scope("admin"))]

# ------------------------------------------------------------------------------------------- health


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.get("/internal/drain", include_in_schema=False)
async def internal_drain(request: Request):
    """preStop hook target. Only accepted from inside the pod (the hook runs ``curl localhost``)."""
    if request.client is None or request.client.host not in ("127.0.0.1", "::1"):
        raise HTTPException(status_code=404)
    _drain["on"] = True
    await asyncio.sleep(settings.drain_seconds)
    return {"drained": True}


@app.get("/readyz")
async def readyz(request: Request):
    state = request.app.state
    checks = {}
    try:
        checks["redis"] = await state.redis.ping()
    except Exception:
        checks["redis"] = False
    try:
        checks["postgres"] = await state.pg.fetchval("SELECT 1") == 1
    except Exception:
        checks["postgres"] = False
    workers = {}
    for target in {r["stable"] for r in settings.routes.values()}:
        try:
            info = await state.pool.info(target)
            workers[target] = info.version
        except Exception:
            workers[target] = None
    checks["stable_workers"] = all(workers.values())
    ready = all(checks.values()) and not _drain["on"]
    return JSONResponse(
        {"ready": ready, "checks": checks, "workers": workers, "usage_pipeline": state.usage.ready},
        status_code=200 if ready else 503,
    )


@app.get("/metrics")
async def prometheus_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# ---------------------------------------------------------------------------------------- inference


@app.get("/v1/models")
async def list_models(request: Request, principal: Infer):
    router: Router = request.app.state.router
    return {"models": [{"id": m, "canary_percent": await router.canary_percent(m)} for m in router.models()]}


@app.post("/v1/infer")
async def infer(
    body: InferBody, request: Request, principal: Infer, x_request_id: Annotated[str | None, Header()] = None
):
    ctx = CallContext(principal.tenant, principal.key_id, principal.tier, "http", (x_request_id or "")[:64])
    return await request.app.state.svc.infer(ctx, body.model, body.input, body.max_tokens)


@app.websocket("/v1/stream")
async def stream(ws: WebSocket):
    """Token streaming. Auth by header, or by a first message ``{"api_key": "..."}`` (browsers).

    Then send ``{"model": "text-gen", "input": "...", "max_tokens": 64}`` any number of times; each
    request streams ``token`` events and ends with ``done`` (or ``error``).
    """
    await ws.accept()
    metrics.WS_CONNECTIONS.inc()
    state = ws.app.state
    try:
        raw = ws.headers.get("x-api-key") or (
            ws.headers.get("authorization", "")[7:]
            if ws.headers.get("authorization", "").lower().startswith("bearer ")
            else None
        )
        if not raw:
            first = await asyncio.wait_for(ws.receive_json(), timeout=5)
            raw = first.get("api_key") if isinstance(first, dict) else None
        try:
            principal = await state.auth.authenticate(raw or "")
        except AuthError as exc:
            await ws.send_json({"type": "error", "status": 401, "error": str(exc)})
            await ws.close(code=4401)
            return
        except (RedisError, asyncpg.PostgresError, OSError):
            await ws.send_json({"type": "error", "status": 503, "error": "auth backend unavailable"})
            await ws.close(code=1013)  # try again later
            return
        if not principal.has_scope("infer"):
            await ws.send_json({"type": "error", "status": 403, "error": "missing scope 'infer'"})
            await ws.close(code=4403)
            return
        await ws.send_json({"type": "ready", "tenant": principal.tenant})
        while True:
            msg = await ws.receive_json()
            try:
                body = InferBody.model_validate(msg)
                await _rate_limit(state, principal)
            except HTTPException as exc:
                await ws.send_json({"type": "error", "status": exc.status_code, "error": exc.detail})
                continue
            except Exception:
                await ws.send_json({"type": "error", "status": 400, "error": "invalid request"})
                continue
            ctx = CallContext(principal.tenant, principal.key_id, principal.tier, "ws")
            try:
                async for event in state.svc.stream(ctx, body.model, body.input, body.max_tokens):
                    await ws.send_json(event)
            except UpstreamError as exc:
                await ws.send_json({"type": "error", "status": exc.status, "error": exc.message})
            except Overloaded:
                await ws.send_json({"type": "error", "status": 503, "error": "server busy, retry shortly"})
            except UnknownModel:
                await ws.send_json({"type": "error", "status": 404, "error": f"unknown model {body.model!r}"})
    except (TimeoutError, WebSocketDisconnect):
        pass
    finally:
        metrics.WS_CONNECTIONS.dec()


# ------------------------------------------------------------------------------------------- jobs


@app.post("/v1/jobs", status_code=202)
async def create_job(body: InferBody, request: Request, principal: Infer):
    state = request.app.state
    state.router.stable(body.model)  # 404 for unknown models before queueing
    job_id, lane = await jobs.enqueue(
        state.redis,
        tenant=principal.tenant,
        key_id=principal.key_id,
        tier=principal.tier,
        priority=TIERS[principal.tier].priority,
        model=body.model,
        input_text=body.input,
        max_tokens=body.max_tokens,
    )
    metrics.JOBS_ENQUEUED.labels(lane=lane).inc()
    return {"id": job_id, "status": "queued", "lane": lane}


@app.get("/v1/jobs/{job_id}")
async def get_job(job_id: str, request: Request, principal: Infer):
    job = await jobs.get(request.app.state.redis, job_id[:64], principal.tenant)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job


# ------------------------------------------------------------------------------------------ usage


@app.get("/v1/usage")
async def usage(request: Request, principal: Infer, hours: int = 24):
    ch = request.app.state.clickhouse
    if ch is None:
        raise HTTPException(status_code=503, detail="usage analytics unavailable")
    hours = max(1, min(hours, 24 * 31))
    result = await ch.query(
        """
        SELECT model,
               count()                                AS requests,
               countIf(status >= 400)                 AS errors,
               round(quantile(0.5)(latency_ms), 2)    AS p50_ms,
               round(quantile(0.95)(latency_ms), 2)   AS p95_ms,
               round(quantile(0.99)(latency_ms), 2)   AS p99_ms,
               sum(input_tokens)                      AS input_tokens,
               sum(output_tokens)                     AS output_tokens
        FROM usage_events FINAL
        WHERE tenant = {tenant:String} AND ts >= now() - toIntervalHour({hours:UInt32})
        GROUP BY model ORDER BY requests DESC
        """,
        parameters={"tenant": principal.tenant, "hours": hours},
    )
    return {
        "tenant": principal.tenant,
        "hours": hours,
        "models": [dict(zip(result.column_names, row, strict=True)) for row in result.result_rows],
    }


# ------------------------------------------------------------------------------------------ admin


@app.get("/admin/flags")
async def get_flags(request: Request, principal: Admin):
    router: Router = request.app.state.router
    return {m: {"canary_percent": await router.canary_percent(m)} for m in router.models()}


@app.put("/admin/flags/{model}")
async def set_flag(model: str, body: FlagBody, request: Request, principal: Admin):
    await request.app.state.router.set_canary_percent(model, body.canary_percent)
    log.info("canary for %s set to %d%% by %s", model, body.canary_percent, principal.key_id)
    return {"model": model, "canary_percent": body.canary_percent}


@app.post("/admin/keys", status_code=201)
async def create_key(body: KeyBody, request: Request, principal: Admin):
    if body.tier not in TIERS:
        raise HTTPException(status_code=400, detail=f"tier must be one of {sorted(TIERS)}")
    bad = set(body.scopes) - {"infer", "admin"}
    if bad:
        raise HTTPException(status_code=400, detail=f"unknown scopes {sorted(bad)}")
    key_id, full = await request.app.state.auth.create_key(body.tenant, body.tier, body.scopes)
    return {"key_id": key_id, "api_key": full, "note": "shown once; store it now"}


@app.delete("/admin/keys/{key_id}")
async def revoke_key(key_id: str, request: Request, principal: Admin):
    if not await request.app.state.auth.revoke(key_id[:32]):
        raise HTTPException(status_code=404, detail="key not found")
    return {"key_id": key_id, "revoked": True}
