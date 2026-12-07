"""gRPC model worker.

``WORKER_VERSION`` names the build (stable or canary). ``FAIL_RATE`` and ``EXTRA_LATENCY_MS`` inject
faults, so a bad canary can be simulated and the rollout controller's rollback exercised.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import signal
import time

import grpc
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from prometheus_client import Counter, Histogram, start_http_server

from infergate import telemetry
from infergate.proto import inference_pb2 as pb
from infergate.proto import inference_pb2_grpc as pb_grpc
from infergate.worker.backends import StubBackend, count_tokens, load_backend

log = logging.getLogger("worker")

MODELS = ("text-gen", "classify")
WORKER_CALLS = Counter("worker_calls_total", "Worker calls", ["model", "outcome"])
WORKER_SECONDS = Histogram("worker_compute_seconds", "Worker compute time", ["model"])


class Servicer(pb_grpc.ModelWorkerServicer):
    def __init__(self, backend: StubBackend, version: str, fail_rate: float, extra_latency_ms: float):
        self.backend = backend
        self.version = version
        self.fail_rate = fail_rate
        self.extra_latency_s = extra_latency_ms / 1000

    async def _preflight(self, request: pb.InferRequest, context: grpc.aio.ServicerContext) -> None:
        if request.model not in MODELS:
            WORKER_CALLS.labels(model="unknown", outcome="bad_request").inc()
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"unknown model {request.model!r}")
        if self.extra_latency_s:
            await asyncio.sleep(self.extra_latency_s)
        if self.fail_rate and random.random() < self.fail_rate:
            WORKER_CALLS.labels(model=request.model, outcome="injected_failure").inc()
            await context.abort(grpc.StatusCode.INTERNAL, "injected failure")

    async def Infer(self, request, context):
        await self._preflight(request, context)
        start = time.perf_counter()
        if request.model == "classify":
            output = await self.backend.classify(request.input)
        else:
            parts = [tok async for tok in self.backend.generate(request.input, request.max_tokens or 64)]
            output = "".join(parts).strip()
        elapsed = time.perf_counter() - start
        WORKER_SECONDS.labels(model=request.model).observe(elapsed)
        WORKER_CALLS.labels(model=request.model, outcome="ok").inc()
        return pb.InferResponse(
            output=output,
            input_tokens=count_tokens(request.input),
            output_tokens=count_tokens(output),
            worker_version=self.version,
            compute_ms=elapsed * 1000,
        )

    async def InferStream(self, request, context):
        await self._preflight(request, context)
        if request.model != "text-gen":
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "streaming is only supported for text-gen")
        start = time.perf_counter()
        n = 0
        async for tok in self.backend.generate(request.input, request.max_tokens or 64):
            n += 1
            yield pb.InferChunk(token=tok, worker_version=self.version)
        WORKER_SECONDS.labels(model=request.model).observe(time.perf_counter() - start)
        WORKER_CALLS.labels(model=request.model, outcome="ok").inc()
        yield pb.InferChunk(
            done=True, input_tokens=count_tokens(request.input), output_tokens=n, worker_version=self.version
        )

    async def Info(self, request, context):
        return pb.InfoResponse(version=self.version, models=list(MODELS), backend=self.backend.name)


async def serve() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    version = os.environ.get("WORKER_VERSION", "v1")
    port = int(os.environ.get("WORKER_PORT", "50051"))
    interceptors = []
    if telemetry.setup_tracing(f"worker-{version}"):
        interceptors = telemetry.grpc_server_interceptors()
    server = grpc.aio.server(
        interceptors=interceptors,
        options=[
            ("grpc.keepalive_permit_without_calls", 1),
            ("grpc.http2.min_ping_interval_without_data_ms", 10_000),
        ],
    )
    servicer = Servicer(
        load_backend(),
        version,
        float(os.environ.get("FAIL_RATE", "0")),
        float(os.environ.get("EXTRA_LATENCY_MS", "0")),
    )
    pb_grpc.add_ModelWorkerServicer_to_server(servicer, server)
    health_servicer = health.aio.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
    server.add_insecure_port(f"[::]:{port}")
    start_http_server(int(os.environ.get("WORKER_METRICS_PORT", "9100")))
    await server.start()
    await health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
    log.info("worker %s (%s backend) listening on :%d", version, servicer.backend.name, port)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    # Graceful drain: fail health checks first so load balancers stop sending, then finish in-flight calls.
    await health_servicer.enter_graceful_shutdown()
    await server.stop(grace=10)


if __name__ == "__main__":
    asyncio.run(serve())
