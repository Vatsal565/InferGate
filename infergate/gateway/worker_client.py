"""Pooled gRPC channels to model workers (one long-lived HTTP/2 channel per target)."""

from __future__ import annotations

from collections.abc import AsyncIterator

import grpc

from infergate.proto import inference_pb2 as pb
from infergate.proto import inference_pb2_grpc as pb_grpc

CHANNEL_OPTIONS = [
    ("grpc.keepalive_time_ms", 20_000),
    ("grpc.keepalive_timeout_ms", 5_000),
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.http2.max_pings_without_data", 0),
    ("grpc.max_receive_message_length", 8 * 1024 * 1024),
]

# Errors worth retrying on another target: the request never ran, or the worker broke.
RETRYABLE = {
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.INTERNAL,
    grpc.StatusCode.UNKNOWN,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
}


class WorkerPool:
    def __init__(self) -> None:
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._stubs: dict[str, pb_grpc.ModelWorkerStub] = {}

    def stub(self, target: str) -> pb_grpc.ModelWorkerStub:
        if target not in self._stubs:
            channel = grpc.aio.insecure_channel(target, options=CHANNEL_OPTIONS)
            self._channels[target] = channel
            self._stubs[target] = pb_grpc.ModelWorkerStub(channel)
        return self._stubs[target]

    async def infer(self, target: str, req: pb.InferRequest, timeout: float) -> pb.InferResponse:
        return await self.stub(target).Infer(req, timeout=timeout)

    async def infer_stream(
        self, target: str, req: pb.InferRequest, timeout: float
    ) -> AsyncIterator[pb.InferChunk]:
        call = self.stub(target).InferStream(req, timeout=timeout)
        try:
            async for chunk in call:
                yield chunk
        finally:
            call.cancel()  # stops the worker generating tokens nobody will read

    async def info(self, target: str, timeout: float = 1.0) -> pb.InfoResponse:
        return await self.stub(target).Info(pb.InfoRequest(), timeout=timeout)

    async def close(self) -> None:
        for channel in self._channels.values():
            await channel.close()
