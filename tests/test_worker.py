import grpc
import pytest

from infergate.proto import inference_pb2 as pb
from infergate.proto import inference_pb2_grpc as pb_grpc
from infergate.usage_sink.sink import to_row
from infergate.worker.backends import StubBackend
from infergate.worker.server import Servicer


@pytest.fixture
async def stub():
    server = grpc.aio.server()
    pb_grpc.add_ModelWorkerServicer_to_server(Servicer(StubBackend(), "test-v1", 0.0, 0.0), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
    yield pb_grpc.ModelWorkerStub(channel)
    await channel.close()
    await server.stop(0)


async def test_unary_generate_and_classify(stub):
    r = await stub.Infer(pb.InferRequest(model="text-gen", input="a b c", max_tokens=10))
    assert r.output == "Echo: c b a" and r.worker_version == "test-v1" and r.output_tokens == 4
    r = await stub.Infer(pb.InferRequest(model="classify", input="this is great and fast"))
    assert r.output.startswith("positive")


async def test_stream_respects_max_tokens(stub):
    chunks = [
        c async for c in stub.InferStream(pb.InferRequest(model="text-gen", input="a b c d e", max_tokens=3))
    ]
    assert [c.token for c in chunks if not c.done] == ["Echo: ", "e ", "d "]
    assert chunks[-1].done and chunks[-1].output_tokens == 3


async def test_unknown_model_is_invalid_argument(stub):
    with pytest.raises(grpc.aio.AioRpcError) as ei:
        await stub.Infer(pb.InferRequest(model="nope", input="x"))
    assert ei.value.code() == grpc.StatusCode.INVALID_ARGUMENT


def test_sink_row_shape():
    row = to_row({"event_id": "e", "ts": 0, "tenant": "t", "model": "m", "status": 200, "latency_ms": 1.5})
    assert len(row) == 13 and row[8] == 200


async def test_drain_middleware_adds_connection_close():
    from infergate.gateway import app as gw

    seen = []

    async def inner(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})

    async def send(msg):
        seen.append(msg)

    mw = gw.DrainMiddleware(inner)
    await mw({"type": "http"}, None, send)
    gw._drain["on"] = True
    try:
        await mw({"type": "http"}, None, send)
    finally:
        gw._drain["on"] = False
    assert (b"connection", b"close") not in seen[0]["headers"]
    assert (b"connection", b"close") in seen[1]["headers"]
