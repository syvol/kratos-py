"""End-to-end tests for kratos.App coordinating HTTP Server, gRPC Server, Registrar, and hooks."""

from __future__ import annotations

import asyncio
from typing import Any

import grpc.aio

import kratos
from kratos import metadata, middleware, registry
from kratos.transport import grpc as kgrpc
from kratos.transport import http


async def test_app_full_lifecycle_dual_servers_and_discovery(
    generated_protos: dict[str, Any],
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_grpc = generated_protos["pb2_grpc"]
    pb2_http = generated_protos["pb2_http"]

    class _UnifiedService(pb2_grpc.TestServiceServicer):
        async def get_item(self, req: Any) -> Any:
            app_info = kratos.from_app_context()
            md = metadata.from_server_context()
            user = md.get("x-md-global-user") if md is not None else ""
            return pb2.GetItemReply(
                item=pb2.Item(
                    id=req.id,
                    name=f"{app_info.name if app_info else ''}:{user}",
                )
            )

        async def GetItem(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
            return await self.get_item(request)

    svc_impl = _UnifiedService()

    http_srv = http.Server(
        address="127.0.0.1:0",
        middlewares=[middleware.metadata.server()],
    )
    pb2_http.register_test_service_http_server(http_srv, svc_impl)

    grpc_srv = kgrpc.Server(
        address="127.0.0.1:0",
        middlewares=[middleware.metadata.server()],
    )
    pb2_grpc.add_TestServiceServicer_to_server(svc_impl, grpc_srv)

    disc = registry.MemoryDiscovery()
    events: list[str] = []

    def _on_before_start() -> None:
        info = kratos.from_app_context()
        assert info is not None and info.name == "demo-service"
        events.append("before_start")

    async def _on_after_start() -> None:
        events.append("after_start")

    async def _on_before_stop() -> None:
        events.append("before_stop")

    def _on_after_stop() -> None:
        events.append("after_stop")

    app = kratos.App(
        id="inst-1",
        name="demo-service",
        version="v1.2.3",
        metadata={"region": "cn-east"},
        servers=[http_srv, grpc_srv],
        registrar=disc,
        signals=(),
        before_start=[_on_before_start],
        after_start=[_on_after_start],
        before_stop=[_on_before_stop],
        after_stop=[_on_after_stop],
    )

    run_task = asyncio.create_task(app.run())
    await app.wait_started()

    try:
        assert events == ["before_start", "after_start"]
        instances = await disc.get_service("demo-service")
        assert len(instances) == 1
        assert instances[0].id == "inst-1"
        assert instances[0].version == "v1.2.3"
        assert len(instances[0].endpoints) == 2
        assert any(ep.startswith("http://127.0.0.1:") for ep in instances[0].endpoints)
        assert any(ep.startswith("grpc://127.0.0.1:") for ep in instances[0].endpoints)

        # Call HTTP server via discovery:///demo-service
        async with http.Client(
            "discovery:///demo-service",
            discovery=disc,
            block=True,
            middlewares=[middleware.metadata.client()],
        ) as http_cli:
            http_stub = pb2_http.TestServiceHTTPClient(http_cli)
            with metadata.append_to_client_context("x-md-global-user", "小明"):
                h_rep = await http_stub.get_item(pb2.GetItemRequest(id="h1"))
            assert h_rep.item.id == "h1"
            assert h_rep.item.name == ":小明" or h_rep.item.name.endswith(":小明")

        # Call gRPC server via discovery:///demo-service
        async with kgrpc.ClientChannel(
            "discovery:///demo-service",
            discovery=disc,
            block=True,
            middlewares=[middleware.metadata.client()],
        ) as grpc_ch:
            grpc_stub = pb2_grpc.TestServiceStub(grpc_ch)
            with metadata.append_to_client_context("x-md-global-user", "小红"):
                g_rep = await grpc_stub.GetItem(pb2.GetItemRequest(id="g1"))
            assert g_rep.item.id == "g1"
            assert g_rep.item.name.endswith(":小红")
    finally:
        await app.stop()
        await run_task

    assert events == ["before_start", "after_start", "before_stop", "after_stop"]
    # Deregistered cleanly on stop
    assert await disc.get_service("demo-service") == []
