"""Integration tests for kratos.transport.grpc.ClientChannel against real grpc.aio servers."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import grpc
import grpc.aio
import pytest
from grpc_status import rpc_status

from kratos import errors, metadata, middleware, registry
from kratos.middleware.metadata import decode_value
from kratos.selector import filter as node_filter
from kratos.transport import grpc as kgrpc


def _make_servicer(pb2: Any, pb2_grpc: Any, err_helpers: Any, node_label: str) -> Any:
    class _Servicer(pb2_grpc.TestServiceServicer):
        async def GetItem(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
            if request.id == "404":
                kerr = err_helpers.error_user_not_found("item %s missing", request.id).with_metadata(
                    {"node": node_label}
                )
                await context.abort_with_status(rpc_status.to_status(kerr.to_grpc_status()))

            inv_md = dict(context.invocation_metadata() or ())
            raw_user = inv_md.get("x-md-global-user", "")
            user = decode_value(raw_user) if isinstance(raw_user, str) else ""
            await context.send_initial_metadata([("x-server-node", node_label)])
            return pb2.GetItemReply(
                item=pb2.Item(id=request.id, name=f"{node_label}:{user}")
            )

        async def StreamEvents(
            self,
            request: Any,
            context: grpc.aio.ServicerContext,
        ) -> AsyncIterator[Any]:
            for i in range(1, request.count + 1):
                yield pb2.EventReply(seq=i, payload=f"{node_label}:{request.topic}:{i}")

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
                yield pb2.ChatMessage(room=req.room, text=f"{node_label}:{req.text}")

    return _Servicer()


async def test_grpc_client_all_streaming_modes_error_metadata_and_discovery(
    generated_protos: dict[str, Any],
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_grpc = generated_protos["pb2_grpc"]
    err_helpers = generated_protos["err_helpers"]

    srv1 = grpc.aio.server()
    pb2_grpc.add_TestServiceServicer_to_server(_make_servicer(pb2, pb2_grpc, err_helpers, "node1"), srv1)
    port1 = srv1.add_insecure_port("127.0.0.1:0")
    await srv1.start()

    srv2 = grpc.aio.server()
    pb2_grpc.add_TestServiceServicer_to_server(_make_servicer(pb2, pb2_grpc, err_helpers, "node2"), srv2)
    port2 = srv2.add_insecure_port("127.0.0.1:0")
    await srv2.start()

    disc = registry.MemoryDiscovery(
        {
            "testservice": [
                registry.ServiceInstance(
                    id="1",
                    name="testservice",
                    version="v1",
                    endpoints=[f"grpc://127.0.0.1:{port1}"],
                ),
                registry.ServiceInstance(
                    id="2",
                    name="testservice",
                    version="v2",
                    endpoints=[f"grpc://127.0.0.1:{port2}"],
                ),
            ]
        }
    )

    try:
        channel = await kgrpc.new_client(
            "discovery:///testservice",
            discovery=disc,
            block=True,
            middlewares=[middleware.metadata.client()],
            stream_middlewares=[middleware.metadata.client()],
        )
        try:
            # Standard unmodified grpcio-tools stub works directly!
            stub = pb2_grpc.TestServiceStub(channel)

            # 1. Unary + Chinese metadata + WRR load balancing across 2 real gRPC servers
            seen_nodes: set[str] = set()
            with metadata.append_to_client_context("x-md-global-user", "李雷"):
                for _ in range(4):
                    rep = await stub.GetItem(pb2.GetItemRequest(id="10"))
                    node_name, user_name = rep.item.name.split(":", 1)
                    seen_nodes.add(node_name)
                    assert user_name == "李雷"
            assert seen_nodes == {"node1", "node2"}

            # 2. Structured google.rpc.ErrorInfo -> KratosError -> generated is_user_not_found()
            with pytest.raises(errors.Error) as exc_info:
                await stub.GetItem(pb2.GetItemRequest(id="404"))
            assert err_helpers.is_user_not_found(exc_info.value)
            assert exc_info.value.code == 404
            assert exc_info.value.metadata["node"] in {"node1", "node2"}

            # 3. Server-streaming (UnaryStream)
            events = [ev async for ev in stub.StreamEvents(pb2.StreamEventsRequest(topic="ai", count=3))]
            assert [e.seq for e in events] == [1, 2, 3]
            assert all(":ai:" in e.payload for e in events)

            # 4. Client-streaming (StreamUnary) via async iterator
            async def req_gen() -> AsyncIterator[Any]:
                yield pb2.CollectMetricsRequest(source="s1", point=pb2.MetricPoint(name="a", value=1.5))
                yield pb2.CollectMetricsRequest(source="s1", point=pb2.MetricPoint(name="b", value=2.5))

            metrics_rep = await stub.CollectMetrics(req_gen())
            assert metrics_rep.received == 2
            assert metrics_rep.total == 4.0
            assert metrics_rep.source == "s1"

            # 5. Bidirectional-streaming (StreamStream) via write()/read()/done_writing()
            bidi = stub.Chat()
            await bidi.write(pb2.ChatMessage(room="r1", text="ping"))
            r1 = await bidi.read()
            assert r1.room == "r1" and r1.text.endswith(":ping")
            await bidi.done_writing()
            assert await bidi.read() is grpc.aio.EOF
        finally:
            await channel.close()

        # 6. Version NodeFilter pins all calls to v2 (node2)
        async with kgrpc.ClientChannel(
            "discovery:///testservice",
            discovery=disc,
            block=True,
            node_filters=[node_filter.version("v2")],
        ) as v2_ch:
            v2_stub = pb2_grpc.TestServiceStub(v2_ch)
            for _ in range(3):
                rep = await v2_stub.GetItem(pb2.GetItemRequest(id="1"))
                assert rep.item.name.startswith("node2:")

        # 7. Direct endpoint connection without discovery
        async with kgrpc.ClientChannel(f"127.0.0.1:{port1}") as direct_ch:
            direct_stub = pb2_grpc.TestServiceStub(direct_ch)
            rep = await direct_stub.GetItem(pb2.GetItemRequest(id="99"))
            assert rep.item.name.startswith("node1:")
    finally:
        await srv1.stop(0)
        await srv2.stop(0)
