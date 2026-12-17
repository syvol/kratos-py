"""Tests for kratos.transport.http.Client (Unary, HttpBody, Error, Discovery, SSE, WebSocket)."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
import websockets.asyncio.server as ws_server
from google.api import httpbody_pb2

from kratos import errors, metadata, middleware, registry, transport
from kratos.selector import filter as node_filter
from kratos.transport import http


async def test_http_generated_client_unary_body_httpbody_and_errors(
    generated_protos: dict[str, Any],
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_http = generated_protos["pb2_http"]
    err_helpers = generated_protos["err_helpers"]

    seen_requests: list[httpx.Request] = []

    def mock_handler(req: httpx.Request) -> httpx.Response:
        seen_requests.append(req)
        path = req.url.path

        if req.method == "GET" and path == "/v1/items/404":
            return httpx.Response(
                404,
                headers={"content-type": "application/json"},
                json={
                    "code": 404,
                    "reason": "USER_NOT_FOUND",
                    "message": "item 404 missing",
                    "metadata": {"id": "404"},
                },
            )

        if req.method == "GET" and path == "/v1/items/1":
            return httpx.Response(
                200,
                headers={"content-type": "application/protojson", "x-reply-tag": "ok"},
                json={"item": {"id": "1", "name": "kratos-book", "kind": "ITEM_KIND_BOOK"}},
            )

        if req.method == "POST" and path == "/v1/items":
            payload = json.loads(req.content.decode("utf-8"))
            return httpx.Response(
                200,
                headers={"content-type": "application/protojson"},
                json={"item": payload["item"]},
            )

        if req.method == "PATCH" and path == "/v1/items/7":
            # response_body: "item" returns ONLY the Item JSON object directly
            assert req.url.params.get("force") == "true"
            payload = json.loads(req.content.decode("utf-8"))
            assert payload["name"] == "patched"
            return httpx.Response(
                200,
                headers={"content-type": "application/protojson"},
                json={"id": "7", "name": "patched", "kind": "ITEM_KIND_MUSIC"},
            )

        if req.method == "GET" and path == "/v1/blobs/b1":
            return httpx.Response(
                200,
                headers={"content-type": "image/png"},
                content=b"\x89PNG\r\n\x1a\n",
            )

        if req.method == "POST" and path == "/v1/blobs/b2":
            ct = req.headers.get("content-type", "")
            return httpx.Response(
                200,
                headers={"content-type": "application/protojson"},
                json={"size": len(req.content), "contentType": ct},
            )

        return httpx.Response(404, json={"code": 404, "reason": "NOT_FOUND", "message": "unknown"})

    async with http.Client(
        "http://127.0.0.1:8000",
        httpx_transport=httpx.MockTransport(mock_handler),
        middlewares=[middleware.metadata.client()],
    ) as client:
        svc = pb2_http.TestServiceHTTPClient(client)

        # 1. GET with metadata propagation + HeaderOut capture
        reply_hdr = transport.Header()
        with metadata.append_to_client_context("x-md-global-user", "小明"):
            rep = await svc.get_item(
                pb2.GetItemRequest(id="1", tags=["t1", "t2"]),
                http.HeaderOut(reply_hdr),
            )
        assert rep.item.id == "1"
        assert rep.item.name == "kratos-book"
        assert rep.item.kind == pb2.ITEM_KIND_BOOK
        assert reply_hdr.get("x-reply-tag") == "ok"
        assert seen_requests[0].headers["x-md-global-user"] == "%E5%B0%8F%E6%98%8E"

        # 2. PascalCase alias works identically
        rep2 = await svc.GetItem(pb2.GetItemRequest(id="1"))
        assert rep2.item.id == "1"

        # 3. POST body="*"
        created = await svc.create_item(
            pb2.CreateItemRequest(item=pb2.Item(id="3", name="created", kind=pb2.ITEM_KIND_BOOK))
        )
        assert created.item.name == "created"

        # 4. PATCH body="item" + response_body="item"
        patched = await svc.update_item_body_field(
            pb2.UpdateItemRequest(id="7", force=True, item=pb2.Item(id="7", name="patched"))
        )
        assert patched.item.id == "7"
        assert patched.item.name == "patched"
        assert patched.item.kind == pb2.ITEM_KIND_MUSIC

        # 5. google.api.HttpBody download & upload
        blob = await svc.download_blob(pb2.DownloadBlobRequest(id="b1"))
        assert isinstance(blob, httpbody_pb2.HttpBody)
        assert blob.content_type == "image/png"
        assert blob.data == b"\x89PNG\r\n\x1a\n"

        up = await svc.upload_blob(
            pb2.UploadBlobRequest(
                id="b2",
                body=httpbody_pb2.HttpBody(content_type="text/plain", data=b"hello-blob"),
            )
        )
        assert up.size == 10
        assert up.content_type == "text/plain"

        # 6. Error decoding + generated error helper predicate
        with pytest.raises(errors.Error) as exc_info:
            await svc.get_item(pb2.GetItemRequest(id="404"))
        assert err_helpers.is_user_not_found(exc_info.value)
        assert exc_info.value.metadata == {"id": "404"}


async def test_http_client_discovery_and_wrr(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]
    pb2_http = generated_protos["pb2_http"]

    hosts_hit: list[str] = []

    def mock_handler(req: httpx.Request) -> httpx.Response:
        hosts_hit.append(req.url.netloc.decode("ascii"))
        return httpx.Response(
            200,
            headers={"content-type": "application/protojson"},
            json={"item": {"id": "1", "name": req.url.netloc.decode("ascii")}},
        )

    disc = registry.MemoryDiscovery(
        {
            "testservice": [
                registry.ServiceInstance(
                    id="n1",
                    name="testservice",
                    version="v1",
                    endpoints=["http://10.0.0.1:8000"],
                ),
                registry.ServiceInstance(
                    id="n2",
                    name="testservice",
                    version="v2",
                    endpoints=["http://10.0.0.2:8000"],
                ),
            ]
        }
    )

    client = await http.new_client(
        "discovery:///testservice",
        discovery=disc,
        block=True,
        httpx_transport=httpx.MockTransport(mock_handler),
    )
    try:
        svc = pb2_http.TestServiceHTTPClient(client)
        await svc.get_item(pb2.GetItemRequest(id="1"))
        await svc.get_item(pb2.GetItemRequest(id="1"))
        assert set(hosts_hit) == {"10.0.0.1:8000", "10.0.0.2:8000"}

        # Per-call NodeFilter pins traffic to v2
        rep = await svc.get_item(
            pb2.GetItemRequest(id="1"),
            http.WithCallNodeFilters(node_filter.version("v2")),
        )
        assert rep.item.name == "10.0.0.2:8000"
    finally:
        await client.close()


async def test_http_client_sse_streaming_and_error(generated_protos: dict[str, Any]) -> None:
    pb2 = generated_protos["pb2"]
    pb2_http = generated_protos["pb2_http"]
    err_helpers = generated_protos["err_helpers"]

    class _ChunkedStream(httpx.AsyncByteStream):
        def __init__(self, chunks: list[bytes]) -> None:
            self._chunks = chunks

        async def __aiter__(self):
            for chunk in self._chunks:
                yield chunk

    def mock_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/events/news":
            assert req.headers["accept"] == "text/event-stream"
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=_ChunkedStream(
                    [
                        b'event: message\ndata: {"seq":1,"payload":"hello"}\n\n',
                        b'data: {"seq":2,"payload":"world"}\n\n',
                    ]
                ),
            )
        if req.url.path == "/v1/events/fail":
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=_ChunkedStream(
                    [
                        b'event: message\ndata: {"seq":1,"payload":"first"}\n\n',
                        b'event: error\ndata: {"code":401,"reason":"INVALID_TOKEN","message":"expired"}\n\n',
                    ]
                ),
            )
        return httpx.Response(404)

    async with http.Client(
        "http://127.0.0.1:8000",
        httpx_transport=httpx.MockTransport(mock_handler),
    ) as client:
        svc = pb2_http.TestServiceHTTPClient(client)

        stream = await svc.stream_events(pb2.StreamEventsRequest(topic="news", count=2))
        items = [ev async for ev in stream]
        assert [(e.seq, e.payload) for e in items] == [(1, "hello"), (2, "world")]

        err_stream = await svc.stream_events(pb2.StreamEventsRequest(topic="fail"))
        first = await err_stream.recv()
        assert first is not None and first.seq == 1
        with pytest.raises(errors.Error) as exc_info:
            await err_stream.recv()
        assert err_helpers.is_invalid_token(exc_info.value)


async def test_http_client_websocket_client_and_bidi_streaming(
    generated_protos: dict[str, Any],
) -> None:
    pb2 = generated_protos["pb2"]
    pb2_http = generated_protos["pb2_http"]

    async def ws_handler(websocket: Any) -> None:
        raw_path = websocket.request.path
        parts = urlsplit(raw_path)
        qs = parse_qs(parts.query)

        if parts.path.startswith("/v1/metrics/"):
            source = parts.path.split("/")[-1]
            # body="point" -> dryRun should be in query, point must be omitted from query
            assert qs.get("dryRun") == ["true"]
            assert "point" not in qs and "point.name" not in qs
            count = 0
            total = 0.0
            async for msg in websocket:
                if msg == http.WEBSOCKET_CONTROL_END:
                    break
                data = json.loads(msg)
                count += 1
                total += float(data["value"])
            reply = json.dumps({"received": count, "total": total, "source": source})
            await websocket.send(reply)
            await websocket.send(http.WEBSOCKET_CONTROL_END)
            return

        if parts.path.startswith("/v1/chat/"):
            room = parts.path.split("/")[-1]
            async for msg in websocket:
                if msg == http.WEBSOCKET_CONTROL_END:
                    await websocket.send(http.WEBSOCKET_CONTROL_END)
                    break
                data = json.loads(msg)
                if data.get("text") == "boom":
                    await websocket.send(http.WEBSOCKET_CONTROL_ERROR + "chat failed")
                    break
                await websocket.send(json.dumps({"room": room, "text": f"echo:{data['text']}"}))

    async with ws_server.serve(ws_handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with http.Client(f"http://127.0.0.1:{port}") as client:
            svc = pb2_http.TestServiceHTTPClient(client)

            # 1. Client-streaming with named body="point" (lazy open on first send)
            m_stream = await svc.collect_metrics()
            await m_stream.send(
                pb2.CollectMetricsRequest(
                    source="edge-1",
                    dry_run=True,
                    point=pb2.MetricPoint(name="cpu", value=12.5),
                )
            )
            await m_stream.send(
                pb2.CollectMetricsRequest(
                    source="edge-1",
                    dry_run=True,
                    point=pb2.MetricPoint(name="mem", value=7.5),
                )
            )
            reply = await m_stream.close_and_recv()
            assert reply.received == 2
            assert reply.total == 20.0
            assert reply.source == "edge-1"

            # 2. Bidirectional streaming over WebSocket
            async with await svc.chat() as chat:
                await chat.send(pb2.ChatMessage(room="lobby", text="hi"))
                r1 = await chat.recv()
                assert r1 is not None and r1.room == "lobby" and r1.text == "echo:hi"

                await chat.send(pb2.ChatMessage(room="lobby", text="bye"))
                r2 = await chat.recv()
                assert r2 is not None and r2.text == "echo:bye"

                await chat.close_send()
                assert await chat.recv() is None

            # 3. WebSocket \x1eerror: control frame raises Kratos Error
            async with await svc.chat() as err_chat:
                await err_chat.send(pb2.ChatMessage(room="lobby", text="boom"))
                with pytest.raises(errors.Error) as exc_info:
                    await err_chat.recv()
                assert "chat failed" in exc_info.value.message
