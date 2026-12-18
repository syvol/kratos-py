"""End-to-end tests for kratos.transport.grpc.Server (Unary, Streams, Error, Metadata, Health, Reflection)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import grpc
import grpc.aio
import pytest
from grpc_health.v1 import health_pb2, health_pb2_grpc
from grpc_reflection.v1alpha import reflection_pb2, reflection_pb2_grpc

from kratos import errors, metadata, middleware, transport
from kratos.transport import grpc as kgrpc


def _make_kratos_grpc_servicer(pb2: Any, pb2_grpc: Any, err_helpers: Any) -> Any:
    class _Servicer(pb2_grpc.TestServiceServicer):
        async def GetItem(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
            if request.id == "404":
                # Directly raise KratosError without manual context.abort_with_status!
                raise err_helpers.error_user_not_found("item %s missing", request.id).with_metadata(
                    {"via": "kratos-grpc-server"}
                )
            md = metadata.from_server_context()
            user = md.get("x-md-global-user") if md is not None else ""
            tr = transport.from_server_context()
            if tr is not None:
                tr.reply_header.set("x-grpc-op", tr.operation)
            return pb2.GetItemReply(item=pb2.Item(id=request.id, name=f"grpc:{user}"))

        async def StreamEvents(
            self,
            request: Any,
            context: grpc.aio.ServicerContext,
        ) -> AsyncIterator[Any]:
            md = metadata.from_server_context()
            user = md.get("x-md-global-user") if md is not None else ""
            if request.topic == "err":
                raise err_helpers.error_invalid_token("bad stream token")
            for i in range(1, request.count + 1):
                yield pb2.EventReply(seq=i, payload=f"{user}:{request.topic}:{i}")

        async def CollectMetrics(
            self,
            request_iterator: AsyncIterator[Any],
            context: grpc.aio.ServicerContext,
        ) -> Any:
            count = 0
            total = 0.0
            source = ""
            async for req in request_iterator:
                count += 1
                total += req.point.value
                source = req.source
            return pb2.CollectMetricsReply(received=count, total=total, source=source)

        async def Chat(
            self,
            request_iterator: AsyncIterator[Any],
            context: grpc.aio.ServicerContext,
        ) -> AsyncIterator[Any]:
            async for req in request_iterator:
                if req.text == "err":
                    raise err_helpers.error_invalid_token("bad chat")
                yield pb2.ChatMessage(room=req.room, text=f"echo:{req.text}")

    return _Servicer()


async def test_grpc_server_full_e2e_health_and_reflection(
    generated_protos: dict[str, Any],
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_grpc = generated_protos["pb2_grpc"]
    err_helpers = generated_protos["err_helpers"]

    srv = kgrpc.Server(
        address="127.0.0.1:0",
        timeout=2.0,
        middlewares=[
            middleware.recovery.server(),
            middleware.metadata.server(),
            middleware.logging.server(),
        ],
        stream_middlewares=[
            middleware.recovery.server(),
            middleware.metadata.server(),
        ],
    )
    # Pass kratos.transport.grpc.Server directly to grpcio-tools register function!
    pb2_grpc.add_TestServiceServicer_to_server(_make_kratos_grpc_servicer(pb2, pb2_grpc, err_helpers), srv)

    ep = srv.endpoint()
    assert ep.startswith("grpc://127.0.0.1:")

    serve_task = asyncio.create_task(srv.start())
    await srv.wait_started()
    try:
        async with kgrpc.ClientChannel(
            ep,
            middlewares=[middleware.metadata.client()],
            stream_middlewares=[middleware.metadata.client()],
        ) as ch:
            stub = pb2_grpc.TestServiceStub(ch)

            # 1. Unary + Chinese metadata decoded by server middleware
            with metadata.append_to_client_context("x-md-global-user", "赵六"):
                rep = await stub.GetItem(pb2.GetItemRequest(id="5"))
            assert rep.item.id == "5"
            assert rep.item.name == "grpc:赵六"

            # 2. Directly raised KratosError on server -> decoded cleanly on client
            with pytest.raises(errors.Error) as exc_404:
                await stub.GetItem(pb2.GetItemRequest(id="404"))
            assert err_helpers.is_user_not_found(exc_404.value)
            assert exc_404.value.metadata == {"via": "kratos-grpc-server"}

            # 3. Server-streaming with active metadata contextvars across yields + error
            with metadata.append_to_client_context("x-md-global-user", "韩梅梅"):
                evs = [e async for e in stub.StreamEvents(pb2.StreamEventsRequest(topic="news", count=2))]
            assert [(e.seq, e.payload) for e in evs] == [(1, "韩梅梅:news:1"), (2, "韩梅梅:news:2")]

            with pytest.raises(errors.Error) as exc_se:
                _ = [e async for e in stub.StreamEvents(pb2.StreamEventsRequest(topic="err", count=1))]
            assert err_helpers.is_invalid_token(exc_se.value)

            # 4. Client-streaming
            async def gen() -> AsyncIterator[Any]:
                yield pb2.CollectMetricsRequest(source="g1", point=pb2.MetricPoint(name="a", value=3.0))
                yield pb2.CollectMetricsRequest(source="g1", point=pb2.MetricPoint(name="b", value=4.0))

            m_rep = await stub.CollectMetrics(gen())
            assert m_rep.received == 2 and m_rep.total == 7.0 and m_rep.source == "g1"

            # 5. Bidi-streaming
            chat = stub.Chat()
            await chat.write(pb2.ChatMessage(room="r", text="hi"))
            msg = await chat.read()
            assert msg.text == "echo:hi"
            await chat.done_writing()
            assert await chat.read() is grpc.aio.EOF

            # 6. Built-in gRPC Health check returns SERVING
            health_stub = health_pb2_grpc.HealthStub(ch)
            h_rep = await health_stub.Check(health_pb2.HealthCheckRequest(service=""))
            assert h_rep.status == health_pb2.HealthCheckResponse.SERVING

            # 7. Built-in gRPC Reflection advertises testservice.v1.TestService
            refl_stub = reflection_pb2_grpc.ServerReflectionStub(ch)
            refl_call = refl_stub.ServerReflectionInfo()
            await refl_call.write(reflection_pb2.ServerReflectionRequest(list_services=""))
            await refl_call.done_writing()
            refl_resp = await refl_call.read()
            names = [s.name for s in refl_resp.list_services_response.service]
            assert "testservice.v1.TestService" in names
    finally:
        await srv.stop()
        await serve_task
