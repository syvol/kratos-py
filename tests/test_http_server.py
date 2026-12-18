"""End-to-end tests for kratos.transport.http.Server (ASGI & real TCP + SSE + WebSocket)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from google.api import httpbody_pb2
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from kratos import errors, metadata, middleware, transport
from kratos.contrib.otel import tracing as otel_tracing
from kratos.transport import http


def _make_http_service(pb2: Any, err_helpers: Any, *, use_asyncgen_sse: bool = False) -> Any:
    class _Service:
        async def get_item(self, req: Any) -> Any:
            if req.id == "404":
                raise err_helpers.error_user_not_found("item %s missing", req.id).with_metadata(
                    {"id": req.id}
                )
            if req.id == "crash":
                raise RuntimeError("unexpected boom")

            md = metadata.from_server_context()
            user = md.get("x-md-global-user") if md is not None else ""
            tr = transport.from_server_context()
            if tr is not None:
                tr.reply_header.set("x-handled-op", tr.operation)
            tag_str = ",".join(req.tags)
            return pb2.GetItemReply(
                item=pb2.Item(
                    id=req.id,
                    name=f"{user}|{req.filter.category}|{tag_str}",
                    kind=req.kind,
                )
            )

        async def create_item(self, req: Any) -> Any:
            return pb2.CreateItemReply(item=req.item)

        async def update_item_body_field(self, req: Any) -> Any:
            suffix = ":forced" if req.force else ""
            return pb2.UpdateItemReply(
                item=pb2.Item(
                    id=req.id,
                    name=req.item.name + suffix,
                    kind=req.item.kind,
                )
            )

        async def download_blob(self, req: Any) -> Any:
            return httpbody_pb2.HttpBody(
                content_type="image/png",
                data=f"blob:{req.id}".encode("utf-8"),
            )

        async def upload_blob(self, req: Any) -> Any:
            return pb2.UploadBlobReply(
                size=len(req.body.data),
                content_type=req.body.content_type,
            )

        async def collect_metrics(self, stream: http.WebSocketServerStream[Any, Any]) -> Any:
            count = 0
            total = 0.0
            source = ""
            dry = False
            async for req in stream:
                count += 1
                total += req.point.value
                source = req.source
                dry = req.dry_run
            return pb2.CollectMetricsReply(
                received=count,
                total=total,
                source=f"{source}:dry={dry}",
            )

        async def chat(self, stream: http.WebSocketServerStream[Any, Any]) -> None:
            async for msg in stream:
                if msg.text == "boom":
                    raise err_helpers.error_invalid_token("bad chat token")
                await stream.send(pb2.ChatMessage(room=msg.room, text=f"echo:{msg.text}"))

    if use_asyncgen_sse:

        async def stream_events(self: Any, req: Any) -> AsyncIterator[Any]:
            if req.topic == "fail-before-start":
                raise err_helpers.error_invalid_token("denied before sse")
            for i in range(1, req.count + 1):
                yield pb2.EventReply(seq=i, payload=f"gen:{req.topic}:{i}")
            if req.topic == "fail-mid-stream":
                raise err_helpers.error_invalid_token("expired mid sse")

        _Service.stream_events = stream_events  # type: ignore[attr-defined]
    else:

        async def stream_events(self: Any, req: Any, stream: http.SSEServerStream[Any]) -> None:
            if req.topic == "fail-before-start":
                raise err_helpers.error_invalid_token("denied before sse")
            for i in range(1, req.count + 1):
                await stream.send(pb2.EventReply(seq=i, payload=f"srv:{req.topic}:{i}"))
            if req.topic == "fail-mid-stream":
                raise err_helpers.error_invalid_token("expired mid sse")

        _Service.stream_events = stream_events  # type: ignore[attr-defined]

    return _Service()


async def test_http_server_asgi_unary_bindings_middlewares_and_otel(
    generated_protos: dict[str, Any],
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_http = generated_protos["pb2_http"]
    err_helpers = generated_protos["err_helpers"]

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("http-e2e")
    propagator = TraceContextTextMapPropagator()

    op_mw_hits: list[str] = []

    def op_mw(h: middleware.Handler) -> middleware.Handler:
        async def _inner(req: Any) -> Any:
            tr = transport.from_server_context()
            assert tr is not None
            op_mw_hits.append(tr.operation)
            return await h(req)

        return _inner

    srv = http.Server(
        middlewares=[
            middleware.recovery.server(),
            otel_tracing.server(tracer=tracer, propagator=propagator),
            middleware.metadata.server(),
            middleware.logging.server(),
        ]
    )
    srv.use("/testservice.v1.TestService/*", op_mw)
    pb2_http.register_test_service_http_server(srv, _make_http_service(pb2, err_helpers))

    # Zero-socket ASGI transport connecting kratos http.Client directly to kratos http.Server!
    async with http.Client(
        "http://testserver",
        httpx_transport=httpx.ASGITransport(app=srv),
        middlewares=[
            otel_tracing.client(tracer=tracer, propagator=propagator),
            middleware.metadata.client(),
        ],
    ) as client:
        svc = pb2_http.TestServiceHTTPClient(client)

        # 1. GET with path vars, query params, Chinese metadata, reply_header, and OTel trace linkage
        reply_hdr = transport.Header()
        with metadata.append_to_client_context("x-md-global-user", "王五"):
            rep = await svc.get_item(
                pb2.GetItemRequest(
                    id="12",
                    filter=pb2.ItemFilter(category="books"),
                    tags=["a", "b"],
                    kind=pb2.ITEM_KIND_BOOK,
                ),
                http.HeaderOut(reply_hdr),
            )
        assert rep.item.id == "12"
        assert rep.item.name == "王五|books|a,b"
        assert rep.item.kind == pb2.ITEM_KIND_BOOK
        assert reply_hdr.get("x-handled-op") == "/testservice.v1.TestService/GetItem"
        assert op_mw_hits == ["/testservice.v1.TestService/GetItem"]

        # Verify client + server OTel spans share the same trace_id!
        spans = exporter.get_finished_spans()
        assert len(spans) == 2
        assert spans[0].context.trace_id == spans[1].context.trace_id

        # 2. additional_bindings route (/v1/legacy/items/{id})
        legacy_rep = await client.invoke("GET", "/v1/legacy/items/88?tags=old", None, pb2.GetItemReply)
        assert legacy_rep.item.id == "88"
        assert legacy_rep.item.name == "||old"

        # 3. POST body="*"
        created = await svc.create_item(
            pb2.CreateItemRequest(item=pb2.Item(id="3", name="hello", kind=pb2.ITEM_KIND_MUSIC))
        )
        assert created.item.name == "hello"

        # 4. PATCH body="item" + response_body="item" + query param force=true
        patched = await svc.update_item_body_field(
            pb2.UpdateItemRequest(
                id="7",
                force=True,
                item=pb2.Item(id="7", name="v2", kind=pb2.ITEM_KIND_BOOK),
            )
        )
        assert patched.item.id == "7"
        assert patched.item.name == "v2:forced"
        assert patched.item.kind == pb2.ITEM_KIND_BOOK

        # 5. google.api.HttpBody download & upload
        blob = await svc.download_blob(pb2.DownloadBlobRequest(id="img9"))
        assert blob.content_type == "image/png"
        assert blob.data == b"blob:img9"

        up = await svc.upload_blob(
            pb2.UploadBlobRequest(
                id="img9",
                body=httpbody_pb2.HttpBody(content_type="application/pdf", data=b"%PDF-1.7"),
            )
        )
        assert up.size == 8
        assert up.content_type == "application/pdf"

        # 6. Business error round-trip
        with pytest.raises(errors.Error) as exc_404:
            await svc.get_item(pb2.GetItemRequest(id="404"))
        assert err_helpers.is_user_not_found(exc_404.value)
        assert exc_404.value.metadata == {"id": "404"}

        # 7. Recovery middleware converts unexpected RuntimeError into 500 RECOVERY
        with pytest.raises(errors.Error) as exc_500:
            await svc.get_item(pb2.GetItemRequest(id="crash"))
        assert exc_500.value.code == 500
        assert exc_500.value.reason == "RECOVERY"

        # 8. 404 Not Found & 405 Method Not Allowed
        with pytest.raises(errors.Error) as exc_nf:
            await client.invoke("GET", "/v1/does-not-exist", None, pb2.GetItemReply)
        assert exc_nf.value.code == 404

        with pytest.raises(errors.Error) as exc_405:
            await client.invoke("DELETE", "/v1/items/1", None, pb2.GetItemReply)
        assert exc_405.value.code == 405


async def test_http_server_ratelimit_middleware(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]
    pb2_http = generated_protos["pb2_http"]
    err_helpers = generated_protos["err_helpers"]

    srv = http.Server(
        middlewares=[
            middleware.ratelimit.server(
                limiter=middleware.ratelimit.TokenBucketLimiter(rate=0.001, capacity=2)
            )
        ]
    )
    pb2_http.register_test_service_http_server(srv, _make_http_service(pb2, err_helpers))

    async with http.Client("http://testserver", httpx_transport=httpx.ASGITransport(app=srv)) as client:
        svc = pb2_http.TestServiceHTTPClient(client)
        await svc.get_item(pb2.GetItemRequest(id="1"))
        await svc.get_item(pb2.GetItemRequest(id="2"))
        with pytest.raises(errors.Error) as exc_429:
            await svc.get_item(pb2.GetItemRequest(id="3"))
        assert exc_429.value.code == 429
        assert exc_429.value.reason == "RATELIMIT"


@pytest.mark.parametrize("use_asyncgen_sse", [False, True])
async def test_http_server_real_tcp_sse_and_websocket(
    generated_protos: dict[str, Any],
    use_asyncgen_sse: bool,
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_http = generated_protos["pb2_http"]
    err_helpers = generated_protos["err_helpers"]

    srv = http.Server(
        address="127.0.0.1:0",
        timeout=1.0,
        middlewares=[middleware.metadata.server()],
    )
    pb2_http.register_test_service_http_server(
        srv,
        _make_http_service(pb2, err_helpers, use_asyncgen_sse=use_asyncgen_sse),
    )

    ep = srv.endpoint()
    assert ep.startswith("http://127.0.0.1:")

    serve_task = asyncio.create_task(srv.start())
    await srv.wait_started()
    try:
        async with http.Client(ep, timeout=3.0) as client:
            svc = pb2_http.TestServiceHTTPClient(client)

            # 1. SSE server-streaming normal
            stream = await svc.stream_events(pb2.StreamEventsRequest(topic="llm", count=3))
            events = [ev async for ev in stream]
            prefix = "gen" if use_asyncgen_sse else "srv"
            assert [(e.seq, e.payload) for e in events] == [
                (1, f"{prefix}:llm:1"),
                (2, f"{prefix}:llm:2"),
                (3, f"{prefix}:llm:3"),
            ]

            # 2. SSE error BEFORE first send -> normal non-200 HTTP error
            with pytest.raises(errors.Error) as exc_before:
                await svc.stream_events(pb2.StreamEventsRequest(topic="fail-before-start", count=1))
            assert err_helpers.is_invalid_token(exc_before.value)

            # 3. SSE error MID-STREAM -> received as SSE event: error -> KratosError
            mid_stream = await svc.stream_events(pb2.StreamEventsRequest(topic="fail-mid-stream", count=1))
            first = await mid_stream.recv()
            assert first is not None and first.seq == 1
            with pytest.raises(errors.Error) as exc_mid:
                await mid_stream.recv()
            assert err_helpers.is_invalid_token(exc_mid.value)

            # 4. WebSocket client-streaming with named body="point" + query & path vars
            m_stream = await svc.collect_metrics()
            await m_stream.send(
                pb2.CollectMetricsRequest(
                    source="edge-9",
                    dry_run=True,
                    point=pb2.MetricPoint(name="cpu", value=10.5),
                )
            )
            await m_stream.send(
                pb2.CollectMetricsRequest(
                    source="edge-9",
                    dry_run=True,
                    point=pb2.MetricPoint(name="mem", value=4.5),
                )
            )
            m_rep = await m_stream.close_and_recv()
            assert m_rep.received == 2
            assert m_rep.total == 15.0
            assert m_rep.source == "edge-9:dry=True"

            # 5. WebSocket bidi-streaming normal & structured error
            async with await svc.chat() as chat:
                await chat.send(pb2.ChatMessage(room="dev", text="hello"))
                r1 = await chat.recv()
                assert r1 is not None and r1.room == "dev" and r1.text == "echo:hello"
                await chat.close_send()
                assert await chat.recv() is None

            async with await svc.chat() as err_chat:
                await err_chat.send(pb2.ChatMessage(room="dev", text="boom"))
                with pytest.raises(errors.Error) as exc_ws:
                    await err_chat.recv()
                assert err_helpers.is_invalid_token(exc_ws.value)
    finally:
        await srv.stop()
        await serve_task
