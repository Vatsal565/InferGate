import grpc
import pytest

from infergate.gateway.inference import CallContext, InferenceService, UpstreamError
from infergate.gateway.priority import PriorityLimiter
from infergate.gateway.routing import Router
from infergate.proto import inference_pb2 as pb

ROUTES = {"text-gen": {"stable": "stable:1", "canary": "canary:1"}}


class RpcError(grpc.aio.AioRpcError):
    def __init__(self, code, details=""):
        super().__init__(code, grpc.aio.Metadata(), grpc.aio.Metadata(), details)


class FakePool:
    def __init__(self, fail=None):
        self.fail = fail or {}
        self.calls = []

    async def infer(self, target, req, timeout):
        self.calls.append(target)
        if target in self.fail:
            raise RpcError(self.fail[target], "nope")
        return pb.InferResponse(output="ok", input_tokens=1, output_tokens=1, worker_version=target)

    async def infer_stream(self, target, req, timeout):
        self.calls.append(target)
        if target in self.fail:
            raise RpcError(self.fail[target])
        yield pb.InferChunk(token="a ")
        yield pb.InferChunk(done=True, input_tokens=1, output_tokens=1, worker_version=target)


class FakeUsage:
    def __init__(self):
        self.events = []

    def publish(self, e):
        self.events.append(e)


async def make(redis, pool, canary=0):
    router = Router(ROUTES, redis, flag_ttl_s=0)
    await router.set_canary_percent("text-gen", canary)
    usage = FakeUsage()
    return InferenceService(router, pool, PriorityLimiter(4), usage, 1, 1), usage


CTX = CallContext("acme", "k1", "pro", "http")


async def test_stable_success_records_usage(redis):
    svc, usage = await make(redis, FakePool())
    out = await svc.infer(CTX, "text-gen", "hi", 8)
    assert out["served_by"] == "stable" and out["output"] == "ok"
    assert usage.events[0]["status"] == 200 and usage.events[0]["tenant"] == "acme"
    assert svc.limiter.inflight == 0


async def test_canary_failure_falls_back_to_stable(redis):
    pool = FakePool(fail={"canary:1": grpc.StatusCode.INTERNAL})
    svc, usage = await make(redis, pool, canary=100)
    out = await svc.infer(CTX, "text-gen", "hi", 8)
    assert pool.calls == ["canary:1", "stable:1"]
    assert out["served_by"] == "stable"


async def test_stable_failure_maps_to_http(redis):
    svc, usage = await make(redis, FakePool(fail={"stable:1": grpc.StatusCode.DEADLINE_EXCEEDED}))
    with pytest.raises(UpstreamError) as ei:
        await svc.infer(CTX, "text-gen", "hi", 8)
    assert ei.value.status == 504
    assert usage.events[0]["status"] == 504
    assert svc.limiter.inflight == 0


async def test_bad_request_is_not_retried(redis):
    pool = FakePool(fail={"canary:1": grpc.StatusCode.INVALID_ARGUMENT})
    svc, _ = await make(redis, pool, canary=100)
    with pytest.raises(UpstreamError) as ei:
        await svc.infer(CTX, "text-gen", "hi", 8)
    assert ei.value.status == 400 and pool.calls == ["canary:1"]


async def test_stream_falls_back_before_first_token(redis):
    pool = FakePool(fail={"canary:1": grpc.StatusCode.UNAVAILABLE})
    svc, usage = await make(redis, pool, canary=100)
    events = [e async for e in svc.stream(CTX, "text-gen", "hi", 8)]
    assert [e["type"] for e in events] == ["token", "done"]
    assert events[-1]["served_by"] == "stable"
    assert usage.events[-1]["status"] == 200
    assert svc.limiter.inflight == 0
