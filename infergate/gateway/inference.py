"""The inference path shared by HTTP, WebSocket and the async job runner.

route (canary flag + breaker) -> admission (priority slot) -> gRPC call with deadline -> on a canary
failure, retry once on stable -> metrics + usage event.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import AsyncIterator
from contextlib import aclosing
from dataclasses import dataclass

import grpc

from infergate.config import TIERS
from infergate.gateway import metrics
from infergate.gateway.priority import PriorityLimiter
from infergate.gateway.routing import Route, Router
from infergate.gateway.usage import UsagePublisher
from infergate.gateway.worker_client import RETRYABLE, WorkerPool
from infergate.proto import inference_pb2 as pb


class UpstreamError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


GRPC_TO_HTTP = {
    grpc.StatusCode.INVALID_ARGUMENT: (400, "invalid request"),
    grpc.StatusCode.DEADLINE_EXCEEDED: (504, "model timed out"),
    grpc.StatusCode.RESOURCE_EXHAUSTED: (503, "model overloaded"),
}


def to_upstream_error(exc: grpc.aio.AioRpcError) -> UpstreamError:
    status, message = GRPC_TO_HTTP.get(exc.code(), (503, "model unavailable"))
    if exc.code() == grpc.StatusCode.INVALID_ARGUMENT:
        message = exc.details() or message
    return UpstreamError(status, message)


@dataclass
class CallContext:
    tenant: str
    key_id: str
    tier: str
    route: str  # "http", "ws" or "job"
    request_id: str = ""

    def __post_init__(self) -> None:
        self.request_id = self.request_id or uuid.uuid4().hex

    @property
    def priority(self) -> int:
        return TIERS[self.tier].priority


class InferenceService:
    def __init__(
        self,
        router: Router,
        pool: WorkerPool,
        limiter: PriorityLimiter,
        usage: UsagePublisher,
        queue_timeout_s: float,
        upstream_timeout_s: float,
    ):
        self.router = router
        self.pool = pool
        self.limiter = limiter
        self.usage = usage
        self.queue_timeout_s = queue_timeout_s
        self.upstream_timeout_s = upstream_timeout_s

    def _record(
        self,
        ctx: CallContext,
        model: str,
        route: Route | None,
        status: int,
        started: float,
        queue_s: float,
        in_tok: int = 0,
        out_tok: int = 0,
    ) -> None:
        elapsed = time.perf_counter() - started
        metrics.REQUESTS.labels(route=ctx.route, model=model, status=str(status)).inc()
        metrics.LATENCY.labels(route=ctx.route, model=model).observe(elapsed)
        self.usage.publish(
            {
                "event_id": ctx.request_id,
                "ts": time.time(),
                "tenant": ctx.tenant,
                "key_id": ctx.key_id,
                "tier": ctx.tier,
                "route": ctx.route,
                "model": model,
                "version": route.version if route else "",
                "status": status,
                "latency_ms": round(elapsed * 1000, 3),
                "queue_ms": round(queue_s * 1000, 3),
                "input_tokens": in_tok,
                "output_tokens": out_tok,
            }
        )

    async def _admit(self, ctx: CallContext) -> float:
        t0 = time.perf_counter()
        await self.limiter.acquire(ctx.priority, self.queue_timeout_s)
        waited = time.perf_counter() - t0
        metrics.QUEUE_WAIT.labels(tier=ctx.tier).observe(waited)
        metrics.INFLIGHT.set(self.limiter.inflight)
        metrics.QUEUED.set(self.limiter.queued)
        return waited

    def _release(self) -> None:
        self.limiter.release()
        metrics.INFLIGHT.set(self.limiter.inflight)
        metrics.QUEUED.set(self.limiter.queued)

    def _observe(self, route: Route, seconds: float, outcome: str) -> None:
        metrics.UPSTREAM.labels(model=route.model, version=route.version).observe(seconds)
        metrics.UPSTREAM_RESULTS.labels(model=route.model, version=route.version, outcome=outcome).inc()
        br = self.router.breaker(route.target)
        if outcome == "ok":
            br.record_success()
        elif outcome != "bad_request":
            br.record_failure()

    async def infer(self, ctx: CallContext, model: str, text: str, max_tokens: int) -> dict:
        started = time.perf_counter()
        route = await self.router.choose(model, ctx.key_id)
        req = pb.InferRequest(model=model, input=text, max_tokens=max_tokens, request_id=ctx.request_id)
        queue_s = 0.0
        try:
            queue_s = await self._admit(ctx)
        except BaseException:
            self._record(ctx, model, route, 503, started, queue_s)
            raise
        try:
            resp, route = await self._call(route, req)
        except UpstreamError as exc:
            self._record(ctx, model, route, exc.status, started, queue_s)
            raise
        finally:
            self._release()
        self._record(ctx, model, route, 200, started, queue_s, resp.input_tokens, resp.output_tokens)
        return {
            "id": ctx.request_id,
            "model": model,
            "output": resp.output,
            "usage": {"input_tokens": resp.input_tokens, "output_tokens": resp.output_tokens},
            "worker_version": resp.worker_version,
            "served_by": route.version,
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
        }

    async def _call(self, route: Route, req: pb.InferRequest) -> tuple[pb.InferResponse, Route]:
        t0 = time.perf_counter()
        try:
            resp = await self.pool.infer(route.target, req, self.upstream_timeout_s)
            self._observe(route, time.perf_counter() - t0, "ok")
            return resp, route
        except grpc.aio.AioRpcError as exc:
            bad = exc.code() == grpc.StatusCode.INVALID_ARGUMENT
            self._observe(route, time.perf_counter() - t0, "bad_request" if bad else exc.code().name.lower())
            if route.version == "canary" and exc.code() in RETRYABLE:
                metrics.CANARY_FALLBACKS.labels(model=route.model).inc()
                stable = self.router.stable(route.model)
                return await self._call(stable, req)
            raise to_upstream_error(exc) from None

    async def stream(self, ctx: CallContext, model: str, text: str, max_tokens: int) -> AsyncIterator[dict]:
        """Yield {"type": "token", ...} events then one {"type": "done", ...}.

        A canary that fails before its first token falls back to stable; after the first token the
        error ends the stream (the client already has partial output).
        """
        started = time.perf_counter()
        route = await self.router.choose(model, ctx.key_id)
        req = pb.InferRequest(model=model, input=text, max_tokens=max_tokens, request_id=ctx.request_id)
        queue_s = 0.0
        try:
            queue_s = await self._admit(ctx)
        except BaseException:
            self._record(ctx, model, route, 503, started, queue_s)
            raise
        status, in_tok, out_tok = 499, 0, 0  # 499: client went away
        try:
            attempt_routes = [route] + ([self.router.stable(model)] if route.version == "canary" else [])
            for i, r in enumerate(attempt_routes):
                route = r
                t0 = time.perf_counter()
                sent = 0
                try:
                    async with aclosing(
                        self.pool.infer_stream(r.target, req, self.upstream_timeout_s)
                    ) as chunks:
                        async for chunk in chunks:
                            if chunk.done:
                                in_tok, out_tok = chunk.input_tokens, chunk.output_tokens
                                self._observe(r, time.perf_counter() - t0, "ok")
                                status = 200
                                yield {
                                    "type": "done",
                                    "id": ctx.request_id,
                                    "served_by": r.version,
                                    "worker_version": chunk.worker_version,
                                    "usage": {"input_tokens": in_tok, "output_tokens": out_tok},
                                    "latency_ms": round((time.perf_counter() - started) * 1000, 2),
                                }
                                return
                            sent += 1
                            yield {"type": "token", "token": chunk.token}
                    raise UpstreamError(502, "stream ended early")
                except grpc.aio.AioRpcError as exc:
                    bad = exc.code() == grpc.StatusCode.INVALID_ARGUMENT
                    self._observe(
                        r, time.perf_counter() - t0, "bad_request" if bad else exc.code().name.lower()
                    )
                    last = i == len(attempt_routes) - 1
                    if sent == 0 and not last and exc.code() in RETRYABLE:
                        metrics.CANARY_FALLBACKS.labels(model=model).inc()
                        continue
                    err = to_upstream_error(exc)
                    status = err.status
                    raise err from None
        finally:
            self._release()
            self._record(ctx, model, route, status, started, queue_s, in_tok, out_tok)
